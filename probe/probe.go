// Package probe measures one candidate IP.
//
// A probe answers "how does this IP behave for this workload" by forcing an
// HTTP request through a specific address: the dial target is replaced while
// the URL's host is kept for SNI and the Host header, so the request still
// looks like traffic to the real site from the edge's point of view.
//
// Two shapes of measurement, because two different things decide what "fast"
// means:
//
//   - Latency is time to the first byte of a small response. It dominates a
//     manifest fetch, where the transfer itself is negligible.
//   - Speed is sustained bytes per second over a longer read. It dominates a
//     layer download.
//
// Each probe yields a measurement or nothing. There is no third outcome: a
// failed probe says nothing about the IP (see docs/adr/0002-network-gate.md),
// and the caller decides whether the failure happened behind a closed network
// gate and must therefore be discarded.
package probe

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"time"
)

// Defaults match generic Cloudflare optimisation. A consumer that proxies a
// specific zone should replace both with endpoints on that zone: edge routing
// differs per zone, so measuring one zone's path and serving another's is how a
// pool ends up ranked on the wrong signal.
const (
	DefaultLatencyURL = "https://cloudflare.com/cdn-cgi/trace"
	DefaultSpeedURL   = "https://speed.cloudflare.com/__down?bytes=10000000"
)

// maxLatencyBody bounds how much of a latency response is read. Only the first
// byte is timed; the rest is drained so the connection can be reused if the
// caller keeps it.
const maxLatencyBody = 64 << 10

// rejectsZone reports status codes that mean "this edge will not serve this
// zone" rather than "this edge is slow".
//
// Cloudflare has blocks that answer 403 for a customer zone: 198.41.128.0/17
// and 108.162.192.0/18 do it from three independent vantage points, while the
// same request to a working block answers 200. Counting that as a measurement
// is worse than counting it as a failure — the address gets a good score and
// then rejects real requests, which is exactly how a relay ends up answering
// 403 to its own clients (ADR-0017).
//
// Only 4xx is rejected. A 5xx says the zone's origin failed, not that the edge
// refused it, and disqualifying every edge during an origin outage would empty
// the pools at the moment they are needed.
func rejectsZone(status int) bool {
	return status >= 400 && status < 500
}

// Config points at what to measure.
type Config struct {
	// LatencyURL is fetched to time the round trip to first byte.
	LatencyURL string

	// SpeedURL is fetched to measure sustained throughput.
	SpeedURL string
}

// Prober measures candidate IPs.
type Prober struct {
	latencyURL *url.URL
	speedURL   *url.URL
}

// New validates the endpoints.
func New(cfg Config) (*Prober, error) {
	if cfg.LatencyURL == "" {
		cfg.LatencyURL = DefaultLatencyURL
	}
	if cfg.SpeedURL == "" {
		cfg.SpeedURL = DefaultSpeedURL
	}

	latencyURL, err := url.Parse(cfg.LatencyURL)
	if err != nil {
		return nil, fmt.Errorf("parse latency url: %w", err)
	}
	speedURL, err := url.Parse(cfg.SpeedURL)
	if err != nil {
		return nil, fmt.Errorf("parse speed url: %w", err)
	}
	for name, u := range map[string]*url.URL{"latency": latencyURL, "speed": speedURL} {
		if u.Scheme != "http" && u.Scheme != "https" {
			return nil, fmt.Errorf("%s url must be http(s), got %q", name, u.Scheme)
		}
		if u.Hostname() == "" {
			return nil, fmt.Errorf("%s url has no host", name)
		}
	}

	return &Prober{latencyURL: latencyURL, speedURL: speedURL}, nil
}

// Latency returns the time from request start to the first response byte.
//
// That measurement deliberately includes the TCP handshake, the TLS handshake
// and the server's think time, because a real client pays all three before it
// can act on a response. A fast edge with a slow origin is not a fast edge.
func (p *Prober) Latency(ctx context.Context, ip string, timeout time.Duration) (time.Duration, bool) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	client, req, err := p.request(ctx, p.latencyURL, ip, timeout)
	if err != nil {
		return 0, false
	}
	defer client.CloseIdleConnections()

	start := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		return 0, false
	}
	defer resp.Body.Close()

	if rejectsZone(resp.StatusCode) {
		return 0, false
	}

	// Time to headers is the conservative definition: it is always available,
	// and it is what a client waits for before it can start reading.
	elapsed := time.Since(start)

	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxLatencyBody))
	return elapsed, true
}

// Speed returns sustained bytes per second, measured over dur.
//
// The request is issued once and the body is read until the deadline; whatever
// arrived is divided by the elapsed time. Counting bytes rather than trusting
// Content-Length keeps the number honest when a transfer stalls part way: a
// stalled connection reports the throughput it actually achieved.
func (p *Prober) Speed(ctx context.Context, ip string, dur time.Duration) (float64, bool) {
	ctx, cancel := context.WithTimeout(ctx, dur)
	defer cancel()

	// The overall timeout is the measurement window, so the client must not
	// impose a shorter per-request one.
	client, req, err := p.request(ctx, p.speedURL, ip, 0)
	if err != nil {
		return 0, false
	}
	defer client.CloseIdleConnections()

	start := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		return 0, false
	}
	defer resp.Body.Close()

	if rejectsZone(resp.StatusCode) {
		return 0, false
	}

	buf := make([]byte, 32<<10)
	var read int64
	for {
		n, err := resp.Body.Read(buf)
		read += int64(n)
		if err != nil {
			break
		}
		if ctx.Err() != nil {
			break
		}
	}

	elapsed := time.Since(start).Seconds()
	if elapsed <= 0 {
		return 0, false
	}

	// No bytes arrived: that is a failure to report, not a throughput of zero,
	// so the caller does not record it as a real (and terrible) score.
	if read == 0 {
		return 0, false
	}
	return float64(read) / elapsed, true
}

// request builds a client whose every connection is forced to ip.
//
// The URL keeps its hostname so TLS SNI and the Host header are what the edge
// expects; only the socket address is replaced.
func (p *Prober) request(ctx context.Context, target *url.URL, ip string, timeout time.Duration) (*http.Client, *http.Request, error) {
	port := target.Port()
	if port == "" {
		port = "443"
		if target.Scheme == "http" {
			port = "80"
		}
	}
	dialAddr := net.JoinHostPort(ip, port)

	transport := &http.Transport{
		// A probe measures a cold connection: pooling would hide the handshake
		// cost that a new client would pay.
		DisableKeepAlives:  true,
		DisableCompression: true, // byte counts must be what the wire carried
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			dialer := &net.Dialer{}
			return dialer.DialContext(ctx, network, dialAddr)
		},
		TLSClientConfig: &tls.Config{ServerName: target.Hostname()},
	}

	client := &http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			// A redirect is a result, not a reason to follow: the next hop may
			// leave the edge we are measuring.
			return http.ErrUseLastResponse
		},
	}
	if timeout > 0 {
		client.Timeout = timeout
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		client.CloseIdleConnections()
		return nil, nil, err
	}
	req.Header.Set("User-Agent", MdbProbeUserAgent)

	return client, req, nil
}

// MdbProbeUserAgent identifies probe traffic so it is not mistaken for a user.
const MdbProbeUserAgent = "cloudflare-fastest-transport/probe"
