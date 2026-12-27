package engine

import (
	"context"
	"errors"
	"math/rand/v2"
	"net"
	"net/http"
	"time"

	"github.com/geektr-cloud/go-cloudflare-fastest-transport/pool"
)

// transportEntry caches the per-IP transport so connections to a good edge are
// reused across requests.
type transportEntry struct {
	transport *http.Transport
}

// Transport is an http.RoundTripper that sends each request through one of the
// best-scoring IPs in a pool.
//
// Selection is random within Top-N: equally-good IPs share the load, and a
// fleet of processes does not converge on the same edge. A failed request
// penalises the IP rather than removing it — the pool decides what to do with a
// lowered score.
type Transport struct {
	e    *Engine
	pool *pool.Pool

	// roundTrip is a test seam; production uses the cached per-IP transport.
	roundTrip func(pool.ScoredIP, *http.Request) (*http.Response, error)
}

// LatencyTransport selects from the low-latency pool.
func (e *Engine) LatencyTransport() *Transport {
	return &Transport{e: e, pool: e.latency}
}

// SpeedTransport selects from the high-speed pool.
func (e *Engine) SpeedTransport() *Transport {
	return &Transport{e: e, pool: e.speed}
}

var _ http.RoundTripper = (*Transport)(nil)

var errEmptyTransportPool = errors.New("engine: empty transport pool")

// RoundTrip implements http.RoundTripper.
func (t *Transport) RoundTrip(req *http.Request) (*http.Response, error) {
	entry, err := t.selectIPForContext(req.Context())
	if errors.Is(err, errEmptyTransportPool) {
		// Nothing measured yet, or every ordinary candidate is quarantined.
		// Routing by DNS is slower than routing through a chosen edge, but it
		// works, and the alternative is turning a measurement gap into an outage.
		return t.e.plainTransport().RoundTrip(req)
	}
	if err != nil {
		return nil, err
	}

	observeSelection(req.Context(), Edge{PoolID: entry.PoolID, IP: entry.IP})

	var resp *http.Response
	if t.roundTrip != nil {
		resp, err = t.roundTrip(entry, req)
	} else {
		resp, err = t.e.transportFor(entry.IP).RoundTrip(req)
	}
	if err != nil {
		if req.Context().Err() == nil {
			t.penalize(entry)
		}
		return nil, err
	}
	if resp != nil && resp.Body != nil {
		contentLength := resp.ContentLength
		if !allowsResponseBody(req.Method, resp.StatusCode) {
			// These responses can describe a representation's length while having
			// no message body, so an immediate EOF is complete rather than early.
			contentLength = -1
		}
		resp.Body = &observedBody{
			body:          resp.Body,
			ctx:           req.Context(),
			contentLength: contentLength,
			onFailure: func() {
				t.bodyFailed(entry)
			},
		}
	}
	return resp, nil
}

// selectIP keeps the package's diagnostic selection helper unchanged.
func (t *Transport) selectIP() (pool.ScoredIP, bool) {
	entry, err := t.selectIPForContext(context.Background())
	return entry, err == nil
}

// selectIPForContext picks within Top-N after applying retry exclusions and
// quarantine. It never widens the candidate set to make a selection possible.
func (t *Transport) selectIPForContext(ctx context.Context) (pool.ScoredIP, error) {
	top := t.pool.TopN(t.e.cfg.TopN)
	if len(top) == 0 {
		return pool.ScoredIP{}, errEmptyTransportPool
	}

	excluded := excludedEdges(ctx)
	eligible := make([]pool.ScoredIP, 0, len(top))
	for _, entry := range top {
		edge := Edge{PoolID: entry.PoolID, IP: entry.IP}
		if _, skip := excluded[edge]; skip {
			continue
		}
		if t.e.health.quarantined(keyFor(entry)) {
			continue
		}
		eligible = append(eligible, entry)
	}
	if len(eligible) == 0 {
		if len(excluded) > 0 {
			return pool.ScoredIP{}, ErrNoAvailableEdge
		}
		return pool.ScoredIP{}, errEmptyTransportPool
	}
	if len(eligible) == 1 {
		return eligible[0], nil
	}
	return eligible[rand.IntN(len(eligible))], nil
}

// penalize lowers an IP's score for a failed request.
//
// Skipped while the network gate is closed: a request that failed because this
// host lost connectivity is an observation about the host, not about the edge.
// Without this, an outage would quietly demote every healthy IP.
func (t *Transport) penalize(entry pool.ScoredIP) {
	if !t.e.networkUp() {
		return
	}
	t.pool.Penalize(entry.PoolID, entry.IP, t.e.cfg.Penalty)
}

// bodyFailed applies the ordinary score penalty and records the separate
// sliding-window observation that can lead to quarantine.
func (t *Transport) bodyFailed(entry pool.ScoredIP) {
	t.e.bodyFailed(keyFor(entry), t.pool)
}

// bodyFailed records one health observation and penalizes each supplied pool.
// The caller selects the pools so an observed transport body affects only its
// own pool, while an external Edge report affects every pool holding it.
func (e *Engine) bodyFailed(key healthKey, pools ...*pool.Pool) {
	if !e.networkUp() {
		return
	}
	e.health.recordFailure(key, e.edgeHeld)
	for _, p := range pools {
		p.Penalize(key.poolID, key.ip, e.cfg.Penalty)
	}
}

// plainTransport is the fallback used while no pool has a member: ordinary DNS
// routing, with the same timeouts as a pinned transport.
func (e *Engine) plainTransport() *http.Transport {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.plain == nil {
		e.plain = &http.Transport{
			Proxy:                 http.ProxyFromEnvironment,
			MaxIdleConns:          32,
			MaxIdleConnsPerHost:   16,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ResponseHeaderTimeout: 30 * time.Second,
		}
	}
	return e.plain
}

// transportFor returns the cached transport for ip, creating it on first use.
//
// Every connection is forced to ip while the request's own hostname is kept, so
// TLS SNI and the Host header still describe the real upstream: the edge sees
// ordinary traffic for that site, only arriving at a chosen address.
func (e *Engine) transportFor(ip string) *http.Transport {
	e.mu.Lock()
	defer e.mu.Unlock()

	if entry, ok := e.transports[ip]; ok {
		return entry.transport
	}

	dialTimeout := e.cfg.DialTimeout
	tr := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			_, port, err := net.SplitHostPort(addr)
			if err != nil {
				port = "443"
			}
			dialer := &net.Dialer{Timeout: dialTimeout}
			return dialer.DialContext(ctx, network, net.JoinHostPort(ip, port))
		},
		MaxIdleConns:          32,
		MaxIdleConnsPerHost:   16,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
	}

	e.transports[ip] = &transportEntry{transport: tr}
	return tr
}

// pruneTransports drops cached transports for IPs no longer held by either
// pool, so a pool that churns does not leak connections for evicted IPs.
func (e *Engine) pruneTransports() {
	held := make(map[string]struct{})
	for _, entry := range e.latency.All() {
		held[entry.IP] = struct{}{}
	}
	for _, entry := range e.speed.All() {
		held[entry.IP] = struct{}{}
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	for ip, entry := range e.transports {
		if _, ok := held[ip]; !ok {
			entry.transport.CloseIdleConnections()
			delete(e.transports, ip)
		}
	}
}

// TransportPoolSize reports how many IPs a transport can select from.
func (t *Transport) TransportPoolSize() int { return t.pool.Len() }
