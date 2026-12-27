package engine

import (
	"context"
	"testing"
	"time"

	"github.com/geektr-cloud/go-cloudflare-fastest-transport/netgate"
	"github.com/geektr-cloud/go-cloudflare-fastest-transport/pool"
)

func holdAll(healthKey) bool { return true }

func TestQuarantineFailureWindowSlides(t *testing.T) {
	tests := []struct {
		name       string
		offsets    []time.Duration
		quarantine bool
	}{
		{name: "second inside window", offsets: []time.Duration{0, DefaultFailureWindow - time.Nanosecond}, quarantine: true},
		{name: "second at window boundary", offsets: []time.Duration{0, DefaultFailureWindow}, quarantine: false},
		{name: "old failure leaves sliding window", offsets: []time.Duration{0, 4 * time.Minute, 6 * time.Minute}, quarantine: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			clock := newFakeClock()
			e, err := New(Config{Now: clock.Now}, newFake(), nil)
			if err != nil {
				t.Fatal(err)
			}
			key := healthKey{poolID: 7, ip: "192.0.2.1"}
			start := clock.Now()
			for _, offset := range test.offsets {
				// Set an absolute offset from the first failure without sleeping.
				target := start.Add(offset)
				clock.mu.Lock()
				clock.now = target
				clock.mu.Unlock()
				e.health.recordFailure(key, holdAll)
			}
			if got := e.health.quarantined(key); got != test.quarantine {
				t.Fatalf("quarantined = %v, want %v", got, test.quarantine)
			}
		})
	}
}

func quarantineEdgeForTest(e *Engine, key healthKey) {
	e.health.recordFailure(key, e.edgeHeld)
	e.health.recordFailure(key, e.edgeHeld)
}

type probeRecoveryPath struct {
	name       string
	targetPool func(*Engine) *pool.Pool
	measure    func(*Engine, healthKey, float64) bool
}

func probeRecoveryPaths() []probeRecoveryPath {
	return []probeRecoveryPath{
		{
			name:       "latency",
			targetPool: func(e *Engine) *pool.Pool { return e.latency },
			measure: func(e *Engine, key healthKey, score float64) bool {
				return e.recordLatency(measurement{poolID: key.poolID, ip: key.ip, score: score})
			},
		},
		{
			name:       "speed",
			targetPool: func(e *Engine) *pool.Pool { return e.speed },
			measure: func(e *Engine, key healthKey, score float64) bool {
				e.prober.(*fakeProber).setAll(0, score)
				return e.measureSpeedUngated(context.Background(), key.poolID, key.ip)
			},
		},
	}
}

func newProbeRecoveryEngine(t *testing.T, capacity int, minimumScore float64) (*Engine, *fakeClock) {
	t.Helper()
	clock := newFakeClock()
	e, err := New(Config{
		Now:     clock.Now,
		Latency: pool.Config{Capacity: capacity, MinimumScore: minimumScore},
		Speed:   pool.Config{Capacity: capacity, MinimumScore: minimumScore},
	}, newFake(), nil)
	if err != nil {
		t.Fatal(err)
	}
	return e, clock
}

func TestQuarantineBelowMinimumProbeDoesNotRecover(t *testing.T) {
	for _, path := range probeRecoveryPaths() {
		t.Run(path.name, func(t *testing.T) {
			e, clock := newProbeRecoveryEngine(t, 2, 500)
			key := healthKey{poolID: 7, ip: "192.0.2.1"}
			path.targetPool(e).Push(scored(key.poolID, key.ip, 900))
			quarantineEdgeForTest(e, key)
			clock.Advance(DefaultQuarantine)

			if held := path.measure(e, key, 100); held {
				t.Fatal("below-minimum probe was accepted by the pool")
			}
			if !e.IsQuarantined(Edge{PoolID: key.poolID, IP: key.ip}) {
				t.Fatal("below-minimum probe released quarantine")
			}
		})
	}
}

func TestQuarantineProbeRejectedByFullPoolDoesNotRecover(t *testing.T) {
	for _, path := range probeRecoveryPaths() {
		t.Run(path.name, func(t *testing.T) {
			e, clock := newProbeRecoveryEngine(t, 1, 500)
			key := healthKey{poolID: 7, ip: "192.0.2.1"}
			path.targetPool(e).Push(scored(8, "192.0.2.2", 1000))
			e.health.recordFailure(key, holdAll)
			e.health.recordFailure(key, holdAll)
			clock.Advance(DefaultQuarantine)

			if held := path.measure(e, key, 900); held {
				t.Fatal("probe displaced a better incumbent in a full pool")
			}
			if _, ok := path.targetPool(e).Get(key.poolID, key.ip); ok {
				t.Fatal("rejected probe entered the pool")
			}
			if !e.IsQuarantined(Edge{PoolID: key.poolID, IP: key.ip}) {
				t.Fatal("probe rejected by a full pool released quarantine")
			}
		})
	}
}

func TestQuarantineSharedKeyRejectedProbeDoesNotRecover(t *testing.T) {
	for _, path := range probeRecoveryPaths() {
		t.Run(path.name, func(t *testing.T) {
			e, clock := newProbeRecoveryEngine(t, 2, 500)
			key := healthKey{poolID: 7, ip: "192.0.2.1"}
			e.latency.Push(scored(key.poolID, key.ip, 900))
			e.speed.Push(scored(key.poolID, key.ip, 900))
			quarantineEdgeForTest(e, key)
			clock.Advance(DefaultQuarantine)

			if held := path.measure(e, key, 100); held {
				t.Fatal("below-minimum probe was accepted by one pool")
			}
			otherPool := e.latency
			if path.name == "latency" {
				otherPool = e.speed
			}
			if _, ok := otherPool.Get(key.poolID, key.ip); !ok {
				t.Fatal("test setup lost the other pool's member")
			}
			if !e.IsQuarantined(Edge{PoolID: key.poolID, IP: key.ip}) {
				t.Fatal("rejected probe released the other pool's shared quarantine")
			}
		})
	}
}

func TestQuarantineAcceptedProbeWithOpenGateRecovers(t *testing.T) {
	for _, path := range probeRecoveryPaths() {
		t.Run(path.name, func(t *testing.T) {
			e, clock := newProbeRecoveryEngine(t, 2, 500)
			key := healthKey{poolID: 7, ip: "192.0.2.1"}
			path.targetPool(e).Push(scored(key.poolID, key.ip, 900))
			quarantineEdgeForTest(e, key)
			clock.Advance(DefaultQuarantine)

			if held := path.measure(e, key, 1000); !held {
				t.Fatal("accepted probe was rejected by the pool")
			}
			if e.IsQuarantined(Edge{PoolID: key.poolID, IP: key.ip}) {
				t.Fatal("accepted probe with an open gate did not release quarantine")
			}
		})
	}
}

func TestQuarantineSkipsSelectionAndDoesNotExpireWithoutProbe(t *testing.T) {
	clock := newFakeClock()
	e, err := New(Config{Now: clock.Now, TopN: 2}, newFake(), nil)
	if err != nil {
		t.Fatal(err)
	}
	e.latency.Push(scored(7, "192.0.2.1", 900))
	e.latency.Push(scored(8, "192.0.2.2", 800))
	key := healthKey{poolID: 7, ip: "192.0.2.1"}
	quarantineEdgeForTest(e, key)

	clock.Advance(DefaultQuarantine + time.Minute)
	if !e.IsQuarantined(Edge{PoolID: key.poolID, IP: key.ip}) {
		t.Fatal("quarantine expired without a probe and recovered automatically")
	}
	for range 100 {
		entry, selectErr := e.LatencyTransport().selectIPForContext(context.Background())
		if selectErr != nil {
			t.Fatal(selectErr)
		}
		if entry.IP == key.ip {
			t.Fatal("selection returned a quarantined edge")
		}
	}
	states := e.QuarantinedEdges()
	if len(states) != 1 || !states[0].QuarantineUntil.Before(clock.Now()) {
		t.Fatalf("expired state awaiting probe = %+v", states)
	}
}

func TestQuarantinePatrolBeforeAndAfterExpiry(t *testing.T) {
	clock := newFakeClock()
	f := newFake()
	f.setAll(20*time.Millisecond, 1<<20)
	e, err := New(Config{Now: clock.Now}, f, nil)
	if err != nil {
		t.Fatal(err)
	}
	e.latency.Push(scored(7, "192.0.2.1", 900))
	key := healthKey{poolID: 7, ip: "192.0.2.1"}
	quarantineEdgeForTest(e, key)
	f.mu.Lock()
	f.latency[key.ip] = 5 * time.Millisecond
	f.mu.Unlock()

	clock.Advance(time.Minute)
	before := f.latencyCall.Load()
	e.patrolLatency(context.Background())
	if f.latencyCall.Load() != before+1 {
		t.Fatal("patrol did not measure the quarantined pool member")
	}
	entry, _ := e.latency.Get(key.poolID, key.ip)
	if entry.Score == 900 {
		t.Fatal("successful pre-expiry probe did not update the score")
	}
	if !e.IsQuarantined(Edge{PoolID: key.poolID, IP: key.ip}) {
		t.Fatal("successful pre-expiry probe released quarantine early")
	}

	clock.Advance(DefaultQuarantine)
	e.patrolLatency(context.Background())
	if e.IsQuarantined(Edge{PoolID: key.poolID, IP: key.ip}) {
		t.Fatal("successful post-expiry patrol did not release quarantine")
	}
}

func TestQuarantineClosedGateProbeDoesNotRecover(t *testing.T) {
	clock := newFakeClock()
	gate := netgate.New(netgate.Config{Dial: workingDial()})
	gate.Probe(context.Background())
	e, err := New(Config{Now: clock.Now}, newFake(), gate)
	if err != nil {
		t.Fatal(err)
	}
	e.latency.Push(scored(7, "192.0.2.1", 900))
	key := healthKey{poolID: 7, ip: "192.0.2.1"}
	quarantineEdgeForTest(e, key)
	clock.Advance(DefaultQuarantine)

	closed := netgate.New(netgate.Config{Dial: failingDial()})
	closed.Probe(context.Background())
	e.gate = closed
	if e.recordLatency(measurement{poolID: key.poolID, ip: key.ip, score: 1000}) {
		t.Fatal("closed-gate measurement was recorded")
	}
	if !e.IsQuarantined(Edge{PoolID: key.poolID, IP: key.ip}) {
		t.Fatal("closed-gate measurement released quarantine")
	}
}

func TestQuarantineStateIsBoundedAndExpiredStateIsCleaned(t *testing.T) {
	clock := newFakeClock()
	e, err := New(Config{Now: clock.Now}, newFake(), nil)
	if err != nil {
		t.Fatal(err)
	}
	e.health.maximum = 4
	holdNone := func(healthKey) bool { return false }
	for i := range 4 {
		e.health.recordFailure(healthKey{poolID: pool.PoolID(i + 1), ip: "192.0.2.1"}, holdAll)
	}
	e.health.recordFailure(healthKey{poolID: 99, ip: "192.0.2.99"}, holdAll)
	if got := len(e.health.records); got != 4 {
		t.Fatalf("state exceeded its bound: %d", got)
	}

	clock.Advance(DefaultFailureWindow + time.Nanosecond)
	e.health.recordFailure(healthKey{poolID: 100, ip: "192.0.2.100"}, holdAll)
	if got := len(e.health.records); got != 1 {
		t.Fatalf("expired observations were not cleaned: %d", got)
	}
	e.health.prune(holdNone)
	if got := len(e.health.records); got != 0 {
		t.Fatalf("removed-entry history was not cleaned: %d", got)
	}
}

func TestQuarantineRemovedEntryCleanedAfterExpiry(t *testing.T) {
	clock := newFakeClock()
	e, err := New(Config{Now: clock.Now}, newFake(), nil)
	if err != nil {
		t.Fatal(err)
	}
	key := healthKey{poolID: 7, ip: "192.0.2.1"}
	holdAll := func(healthKey) bool { return true }
	e.health.recordFailure(key, holdAll)
	e.health.recordFailure(key, holdAll)
	holdNone := func(healthKey) bool { return false }
	clock.Advance(DefaultQuarantine)
	e.health.prune(holdNone)
	if _, ok := e.health.records[key]; ok {
		t.Fatal("expired quarantine for a removed entry was retained")
	}
}

func TestFailureConfigDefaultsAndValidation(t *testing.T) {
	e, err := New(Config{}, newFake(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if e.cfg.FailureWindow != 5*time.Minute || e.cfg.FailureThreshold != 2 || e.cfg.Quarantine != 15*time.Minute {
		t.Fatalf("failure defaults = %v, %d, %v", e.cfg.FailureWindow, e.cfg.FailureThreshold, e.cfg.Quarantine)
	}
	if _, err := New(Config{FailureThreshold: -1}, newFake(), nil); err == nil {
		t.Fatal("negative failure threshold was accepted")
	}

	clock := newFakeClock()
	one, err := New(Config{Now: clock.Now, FailureThreshold: 1}, newFake(), nil)
	if err != nil {
		t.Fatal(err)
	}
	key := healthKey{poolID: 7, ip: "192.0.2.1"}
	one.health.recordFailure(key, holdAll)
	if !one.health.quarantined(key) {
		t.Fatal("threshold one did not quarantine on the first failure")
	}
}
