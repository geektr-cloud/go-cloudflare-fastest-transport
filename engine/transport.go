package engine

import (
	"context"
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

// RoundTrip implements http.RoundTripper.
func (t *Transport) RoundTrip(req *http.Request) (*http.Response, error) {
	entry, ok := t.selectIP()
	if !ok {
		// Nothing measured yet, or nothing on this path is reachable. Routing by
		// DNS is slower than routing through a chosen edge, but it works, and the
		// alternative is the relay returning 502 for every request until a pool
		// fills — turning a measurement gap into an outage. A domestic path can
		// legitimately have no candidate above the floor for a while.
		return t.e.plainTransport().RoundTrip(req)
	}

	resp, err := t.e.transportFor(entry.IP).RoundTrip(req)
	if err != nil {
		t.penalize(entry)
		return nil, err
	}
	return resp, nil
}

// selectIP picks one of the top-scoring IPs at random.
func (t *Transport) selectIP() (pool.ScoredIP, bool) {
	top := t.pool.TopN(t.e.cfg.TopN)
	if len(top) == 0 {
		return pool.ScoredIP{}, false
	}
	if len(top) == 1 {
		return top[0], true
	}
	return top[rand.IntN(len(top))], true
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
