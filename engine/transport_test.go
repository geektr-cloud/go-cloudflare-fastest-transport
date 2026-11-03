package engine

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/geektr-cloud/go-cloudflare-fastest-transport/netgate"
	"github.com/geektr-cloud/go-cloudflare-fastest-transport/pool"
)

// failingDial always fails, so a gate built on it stays closed.
func failingDial() func(ctx context.Context, network, addr string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		return nil, errors.New("down")
	}
}

// workingDial always succeeds, so a gate built on it opens.
func workingDial() func(ctx context.Context, network, addr string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, s := net.Pipe()
		go s.Close()
		return c, nil
	}
}

func newRequest(t *testing.T) *http.Request {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, "http://example.com/x", nil)
	if err != nil {
		t.Fatal(err)
	}
	return req
}

func scored(id pool.PoolID, ip string, score float64) pool.ScoredIP {
	return pool.ScoredIP{PoolID: id, IP: ip, Score: score}
}

// Transport must dial the chosen IP while keeping the request's hostname.
func TestTransportDialsSelectedIP(t *testing.T) {
	var gotHost string
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHost = r.Host
		w.Write([]byte("ok"))
	}))
	defer up.Close()

	u, _ := url.Parse(up.URL)
	_, port, _ := net.SplitHostPort(u.Host)

	f := newFake()
	e, _ := New(Config{}, f, nil)
	e.latency.Push(scored(1, "127.0.0.1", 900))

	req, err := http.NewRequest(http.MethodGet, "http://edge.example.com:"+port+"/x", nil)
	if err != nil {
		t.Fatal(err)
	}

	resp, err := e.LatencyTransport().RoundTrip(req)
	if err != nil {
		t.Fatalf("RoundTrip: %v", err)
	}
	defer resp.Body.Close()

	if gotHost != "edge.example.com:"+port {
		t.Fatalf("Host header = %q; the request must look like the real site", gotHost)
	}
}

// A failed request lowers the score; the IP stays in the pool.
func TestTransportPenalizesOnFailure(t *testing.T) {
	f := newFake()
	e, _ := New(Config{}, f, nil)
	e.latency.Push(scored(1, "127.0.0.1", 800))

	// Nothing listens on port 1.
	req, _ := http.NewRequest(http.MethodGet, "http://edge.example.com:1/x", nil)
	if _, err := e.LatencyTransport().RoundTrip(req); err == nil {
		t.Fatal("expected the request to fail")
	}

	entry, ok := e.latency.Get(1, "127.0.0.1")
	if !ok {
		t.Fatal("a penalty removed the entry; it should only lower the score")
	}
	if entry.Score != 400 {
		t.Fatalf("score = %v, want 800 × 0.5", entry.Score)
	}
}

// A penalty taken during a local outage is an observation about the host, not
// the edge, so it is discarded (ADR-0002).
func TestTransportDoesNotPenalizeBehindClosedGate(t *testing.T) {
	f := newFake()
	closed := netgate.New(netgate.Config{Dial: failingDial()})
	closed.Probe(context.Background())

	e, _ := New(Config{}, f, closed)
	e.latency.Push(scored(1, "127.0.0.1", 800))

	req, _ := http.NewRequest(http.MethodGet, "http://edge.example.com:1/x", nil)
	if _, err := e.LatencyTransport().RoundTrip(req); err == nil {
		t.Fatal("expected the request to fail")
	}

	entry, _ := e.latency.Get(1, "127.0.0.1")
	if entry.Score != 800 {
		t.Fatalf("score = %v; an outage must not demote a healthy IP", entry.Score)
	}
}

// Repeated failures take an IP out of selection without ever "banning" it: its
// score simply falls past the floor.
func TestRepeatedFailuresReachTheFloor(t *testing.T) {
	f := newFake()
	e, _ := New(Config{
		Penalty: 0.5,
		Latency: pool.Config{Capacity: 4, MinimumScore: 300, MaxPerPool: 4},
	}, f, nil)
	e.latency.Push(scored(1, "127.0.0.1", 300))

	for i := 0; i < 5 && e.latency.Len() > 0; i++ {
		req, _ := http.NewRequest(http.MethodGet, "http://edge.example.com:1/x", nil)
		if _, err := e.LatencyTransport().RoundTrip(req); err == nil {
			t.Fatal("expected failure")
		}
	}

	if e.latency.Len() != 0 {
		t.Fatalf("IP survived above the floor: %+v", e.latency.All())
	}
}

// Selection never reaches outside Top-N.
func TestTransportSelectsFromTopNOnly(t *testing.T) {
	f := newFake()
	e, _ := New(Config{TopN: 2}, f, nil)

	e.latency.Push(scored(1, "10.0.0.1", 900))
	e.latency.Push(scored(1, "10.0.0.2", 800))
	e.latency.Push(scored(1, "10.0.0.3", 100)) // outside Top-2

	tr := e.LatencyTransport()
	for i := 0; i < 200; i++ {
		entry, ok := tr.selectIP()
		if !ok {
			t.Fatal("selectIP found nothing")
		}
		if entry.IP == "10.0.0.3" {
			t.Fatal("selected an IP outside Top-N")
		}
	}
}

// Randomness inside Top-N spreads load instead of always picking the best.
func TestTransportSpreadsAcrossTopN(t *testing.T) {
	f := newFake()
	e, _ := New(Config{TopN: 2}, f, nil)

	e.latency.Push(scored(1, "10.0.0.1", 900))
	e.latency.Push(scored(1, "10.0.0.2", 899))

	tr := e.LatencyTransport()
	seen := map[string]bool{}
	for i := 0; i < 200; i++ {
		entry, _ := tr.selectIP()
		seen[entry.IP] = true
	}

	if len(seen) != 2 {
		t.Fatalf("selected %d distinct IPs out of a Top-2 pool: %v", len(seen), seen)
	}
}

func TestPruneTransportsDropsEvictedIPs(t *testing.T) {
	f := newFake()
	e, _ := New(Config{}, f, nil)

	e.transportFor("10.0.0.1")
	e.transportFor("10.0.0.2")
	e.latency.Push(scored(1, "10.0.0.1", 900))

	e.pruneTransports()

	if _, ok := e.transports["10.0.0.2"]; ok {
		t.Fatal("transport for an evicted IP was not pruned")
	}
	if _, ok := e.transports["10.0.0.1"]; !ok {
		t.Fatal("transport for a held IP was pruned")
	}
}

func TestConcurrentSelectionAndPatrol(t *testing.T) {
	f := newFake()
	f.setAll(20*time.Millisecond, 1<<20)

	e, _ := New(Config{SeedCount: 4, SpeedSeedCount: 2}, f, nil)
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatal(err)
	}

	var stop atomic.Bool
	done := make(chan struct{})

	go func() {
		defer close(done)
		for !stop.Load() {
			e.patrolLatency(context.Background())
		}
	}()

	tr := e.LatencyTransport()
	for i := 0; i < 500; i++ {
		if entry, ok := tr.selectIP(); ok && entry.IP == "" {
			t.Fatal("empty IP selected")
		}
	}

	stop.Store(true)
	<-done
}
