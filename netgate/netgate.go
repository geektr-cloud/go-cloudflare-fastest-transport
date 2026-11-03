// Package netgate answers one question: is this host's network usable at all?
//
// Every latency and speed score this module produces is an opinion about a
// Cloudflare IP *as reached from here*. When "here" has no working network,
// that opinion is about the outage instead: every probe fails equally, and a
// patrol run during a local outage would evict the entire pool.
//
// So the gate holds one verdict, refreshed on an interval, and callers skip
// probing while it is closed. It gates measurement only — never traffic. A
// route to a nearby resolver and a route to a Cloudflare anycast prefix are
// different paths, and blocking request handling on a third party's
// reachability would turn a measurement convenience into an availability
// dependency. See docs/adr/0002-network-gate.md.
package netgate

import (
	"context"
	"net"
	"sync/atomic"
	"time"
)

// DefaultTarget is the reachability canary.
//
// Any host that reliably accepts a TCP connection will do; what matters is that
// it is close to the public internet, not that it is Cloudflare. Port choice
// only needs a listener: TCP connect is used rather than ICMP because ICMP is
// routinely rate-limited or dropped, which would make the gate report an outage
// during perfectly good connectivity.
const DefaultTarget = "223.5.5.5:443"

const (
	defaultInterval = 10 * time.Second
	defaultTimeout  = 3 * time.Second
)

// Config bounds a Gate.
type Config struct {
	// Target is the host:port dialled to decide reachability.
	Target string

	// Interval is how long to wait between checks.
	Interval time.Duration

	// Timeout bounds a single check.
	Timeout time.Duration

	// Dial is used to perform a check; nil means a plain net.Dialer.
	Dial func(ctx context.Context, network, addr string) (net.Conn, error)
}

func (c Config) withDefaults() Config {
	if c.Target == "" {
		c.Target = DefaultTarget
	}
	if c.Interval <= 0 {
		c.Interval = defaultInterval
	}
	if c.Timeout <= 0 {
		c.Timeout = defaultTimeout
	}
	if c.Dial == nil {
		c.Dial = (&net.Dialer{}).DialContext
	}
	return c
}

// Gate holds the current reachability verdict.
//
// The zero value is not usable; construct with New. A fresh Gate is closed: the
// gate reports a working network only after it has observed one.
type Gate struct {
	cfg  Config
	open atomic.Bool
}

// New returns a closed Gate.
func New(cfg Config) *Gate {
	return &Gate{cfg: cfg.withDefaults()}
}

// Open reports whether the last check succeeded.
//
// Callers must consult this *before* starting a probe and again *before*
// recording its result: a probe that began while the network was up may finish
// after it went down, and its result would then describe the outage.
func (g *Gate) Open() bool { return g.open.Load() }

// Probe performs one reachability check, updates the verdict, and reports it.
//
// A single failure closes the gate. Closing costs a delayed measurement, while
// staying open through an outage costs the pool its contents — the asymmetry
// decides it.
func (g *Gate) Probe(ctx context.Context) bool {
	ctx, cancel := context.WithTimeout(ctx, g.cfg.Timeout)
	defer cancel()

	conn, err := g.cfg.Dial(ctx, "tcp", g.cfg.Target)
	if err != nil {
		g.open.Store(false)
		return false
	}
	// Only the handshake matters; nothing is exchanged.
	_ = conn.Close()

	g.open.Store(true)
	return true
}

// WaitOpen polls until the gate is open or ctx ends, reporting whether it
// opened. Initialization uses it to avoid measuring through a network that is
// not up yet.
func (g *Gate) WaitOpen(ctx context.Context, poll time.Duration) bool {
	if poll <= 0 {
		poll = 100 * time.Millisecond
	}

	ticker := time.NewTicker(poll)
	defer ticker.Stop()

	for {
		if g.Open() {
			return true
		}
		select {
		case <-ctx.Done():
			return g.Open()
		case <-ticker.C:
		}
	}
}

// Run checks reachability every Interval until ctx ends, probing once
// immediately so the gate reflects reality at startup rather than staying
// closed for a full interval.
func (g *Gate) Run(ctx context.Context) {
	g.Probe(ctx)

	ticker := time.NewTicker(g.cfg.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			g.Probe(ctx)
		}
	}
}

// Target reports the address being checked. Useful in logs and diagnostics.
func (g *Gate) Target() string { return g.cfg.Target }
