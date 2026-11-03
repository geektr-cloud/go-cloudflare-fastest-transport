package netgate

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

// fakeDial returns a dialer that fails while the pointer says so.
func fakeDial(fail *atomic.Bool) func(ctx context.Context, network, addr string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		if fail.Load() {
			return nil, errors.New("network unreachable")
		}
		client, server := net.Pipe()
		// The gate only closes the connection it gets back.
		go func() { _, _ = server.Write(nil); server.Close() }()
		return client, nil
	}
}

func TestFreshGateIsClosed(t *testing.T) {
	g := New(Config{})
	if g.Open() {
		t.Fatal("a gate that has never probed must report closed")
	}
}

func TestProbeOpensOnSuccess(t *testing.T) {
	var fail atomic.Bool
	g := New(Config{Dial: fakeDial(&fail)})

	if !g.Probe(context.Background()) {
		t.Fatal("probe failed against a working dialer")
	}
	if !g.Open() {
		t.Fatal("verdict not updated")
	}
}

func TestProbeClosesOnFailure(t *testing.T) {
	var fail atomic.Bool
	g := New(Config{Dial: fakeDial(&fail)})

	g.Probe(context.Background())
	if !g.Open() {
		t.Fatal("precondition: gate should be open")
	}

	fail.Store(true)
	if g.Probe(context.Background()) {
		t.Fatal("probe succeeded against a failing dialer")
	}
	if g.Open() {
		t.Fatal("verdict not updated")
	}
}

// One failure is enough to close: keeping the gate open through an outage would
// cost the pool its contents, while closing it only delays a measurement.
func TestSingleFailureCloses(t *testing.T) {
	var calls atomic.Int32
	dial := func(ctx context.Context, network, addr string) (net.Conn, error) {
		if calls.Add(1) == 1 {
			c, s := net.Pipe()
			go func() { s.Close() }()
			return c, nil
		}
		return nil, errors.New("down")
	}

	g := New(Config{Dial: dial})
	g.Probe(context.Background())
	if !g.Open() {
		t.Fatal("precondition")
	}
	g.Probe(context.Background())
	if g.Open() {
		t.Fatal("a single failed check must close the gate")
	}
}

func TestProbeHonoursTimeout(t *testing.T) {
	blocked := make(chan struct{})
	defer close(blocked)

	dial := func(ctx context.Context, network, addr string) (net.Conn, error) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-blocked:
			return nil, errors.New("released")
		}
	}

	g := New(Config{Dial: dial, Timeout: 20 * time.Millisecond})

	start := time.Now()
	if g.Probe(context.Background()) {
		t.Fatal("a dial that never completes must not open the gate")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("probe took %v, timeout was 20ms", elapsed)
	}
}

func TestProbeRespectsParentCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	dial := func(ctx context.Context, network, addr string) (net.Conn, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}

	g := New(Config{Dial: dial, Timeout: time.Hour})
	if g.Probe(ctx) {
		t.Fatal("cancelled probe must not open the gate")
	}
}

func TestRunProbesImmediately(t *testing.T) {
	var fail atomic.Bool
	g := New(Config{Dial: fakeDial(&fail), Interval: time.Hour})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go g.Run(ctx)

	deadline := time.Now().Add(time.Second)
	for !g.Open() {
		if time.Now().After(deadline) {
			t.Fatal("Run did not probe before waiting for the first interval")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestRunStopsOnCancel(t *testing.T) {
	var probes atomic.Int32
	dial := func(ctx context.Context, network, addr string) (net.Conn, error) {
		probes.Add(1)
		c, s := net.Pipe()
		go func() { s.Close() }()
		return c, nil
	}

	g := New(Config{Dial: dial, Interval: 5 * time.Millisecond})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { g.Run(ctx); close(done) }()

	time.Sleep(50 * time.Millisecond)
	cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Run did not return after cancellation")
	}

	if probes.Load() < 2 {
		t.Fatalf("expected repeated probing, got %d", probes.Load())
	}

	// No further probes after Run returned.
	after := probes.Load()
	time.Sleep(30 * time.Millisecond)
	if probes.Load() != after {
		t.Fatal("probing continued after Run returned")
	}
}

func TestWaitOpen(t *testing.T) {
	var fail atomic.Bool
	fail.Store(true)
	g := New(Config{Dial: fakeDial(&fail)})

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if g.WaitOpen(ctx, 5*time.Millisecond) {
		t.Fatal("WaitOpen reported an open gate while it was closed")
	}

	// Once the network comes back and a check confirms it, WaitOpen returns.
	fail.Store(false)
	g.Probe(context.Background())

	if !g.WaitOpen(context.Background(), time.Millisecond) {
		t.Fatal("WaitOpen did not see the open gate")
	}
}

func TestDefaults(t *testing.T) {
	g := New(Config{})
	if g.Target() != DefaultTarget {
		t.Fatalf("target = %q", g.Target())
	}
}
