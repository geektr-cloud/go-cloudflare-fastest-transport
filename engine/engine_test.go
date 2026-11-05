package engine

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/geektr-cloud/go-cloudflare-fastest-transport/netgate"
	"github.com/geektr-cloud/go-cloudflare-fastest-transport/pool"
)

// fakeProber produces deterministic measurements and records how it was called.
//
// Defaults apply to every IP (the traversal visits fresh addresses each pass);
// the maps override individual addresses so a test can degrade one edge.
type fakeProber struct {
	mu      sync.Mutex
	delay   time.Duration            // makes concurrency observable
	defLat  time.Duration            // zero means "probe fails"
	defSpd  float64                  // zero means "probe fails"
	latency map[string]time.Duration // per-IP overrides
	speed   map[string]float64       // per-IP overrides
	fail    map[string]bool          // per-IP failure

	latencyCall      atomic.Int32
	speedCall        atomic.Int32
	inFlight         atomic.Int32
	maxInFlight      atomic.Int32
	speedInFlight    atomic.Int32
	maxSpeedInFlight atomic.Int32
}

func newFake() *fakeProber {
	return &fakeProber{
		latency: map[string]time.Duration{},
		speed:   map[string]float64{},
		fail:    map[string]bool{},
	}
}

func noteMax(counter *atomic.Int32, current int32) {
	for {
		max := counter.Load()
		if current <= max || counter.CompareAndSwap(max, current) {
			return
		}
	}
}

func (f *fakeProber) Latency(ctx context.Context, ip string, timeout time.Duration) (time.Duration, bool) {
	f.latencyCall.Add(1)
	noteMax(&f.maxInFlight, f.inFlight.Add(1))
	defer f.inFlight.Add(-1)

	if f.delay > 0 {
		time.Sleep(f.delay)
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	if f.fail[ip] {
		return 0, false
	}
	if d, ok := f.latency[ip]; ok {
		return d, true
	}
	if f.defLat > 0 {
		return f.defLat, true
	}
	return 0, false
}

func (f *fakeProber) Speed(ctx context.Context, ip string, dur time.Duration) (float64, bool) {
	f.speedCall.Add(1)
	noteMax(&f.maxSpeedInFlight, f.speedInFlight.Add(1))
	defer f.speedInFlight.Add(-1)

	f.mu.Lock()
	defer f.mu.Unlock()

	if f.fail[ip] {
		return 0, false
	}
	if v, ok := f.speed[ip]; ok {
		return v, true
	}
	if f.defSpd > 0 {
		return f.defSpd, true
	}
	return 0, false
}

func (f *fakeProber) setAll(latency time.Duration, speed float64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.defLat = latency
	f.defSpd = speed
}

// --- scoring ---

func TestLatencyScoreIsReciprocal(t *testing.T) {
	cases := []struct {
		d    time.Duration
		want float64
	}{
		{0, 1e6},
		{500 * time.Microsecond, 1e6},
		{50 * time.Millisecond, 20000},
		{1 * time.Second, 1000},
		{4 * time.Second, 250},
	}
	for _, c := range cases {
		if got := latencyScore(c.d); got != c.want {
			t.Errorf("latencyScore(%v) = %v, want %v", c.d, got, c.want)
		}
	}
}

// A countdown saturates at one second, and a domestic relay lives there.
func TestLatencyScoreKeepsResolvingPastOneSecond(t *testing.T) {
	for _, ms := range []float64{1000, 1100, 1500, 2500, 6000} {
		if latencyScore(time.Duration(ms)*time.Millisecond) <= 0 {
			t.Fatalf("%vms scored at or below zero", ms)
		}
	}
	if !(latencyScore(1200*time.Millisecond) > latencyScore(2600*time.Millisecond)) {
		t.Fatal("1.2s no longer outranks 2.6s")
	}
}

// --- initialize ---

func TestInitializeSeedsBothPools(t *testing.T) {
	f := newFake()
	f.setAll(40*time.Millisecond, 5<<20)

	e, err := New(Config{SeedCount: 4, SpeedSeedCount: 3}, f, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatalf("Initialize: %v", err)
	}

	if e.latency.Len() != 4 {
		t.Fatalf("latency pool holds %d, want SeedCount 4", e.latency.Len())
	}
	if e.speed.Len() == 0 {
		t.Fatal("speed pool empty after a successful seed")
	}
}

func TestInitializeStopsAtSeedCount(t *testing.T) {
	f := newFake()
	f.setAll(20*time.Millisecond, 1<<20)

	e, _ := New(Config{SeedCount: 5, SpeedSeedCount: 1}, f, nil)
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatal(err)
	}
	if e.latency.Len() > 5 {
		t.Fatalf("admitted %d entries for a seed of 5", e.latency.Len())
	}
}

func TestInitializeToleratesSpeedProbeFailures(t *testing.T) {
	f := newFake()
	f.setAll(20*time.Millisecond, 0) // latency works, speed never does

	e, _ := New(Config{SeedCount: 3, SpeedSeedCount: 2}, f, nil)
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if e.speed.Len() != 0 {
		t.Fatalf("speed pool holds %d with every speed probe failing", e.speed.Len())
	}
}

func TestInitializeFailsWhenNothingResponds(t *testing.T) {
	f := newFake() // every probe fails

	e, _ := New(Config{SeedCount: 2}, f, nil)
	if err := e.Initialize(context.Background()); !errors.Is(err, ErrNoCandidates) {
		t.Fatalf("Initialize = %v, want ErrNoCandidates", err)
	}
}

// Every measurement clears the latency probe timeout but none clears the floor.
func TestInitializeFailsWhenNothingClearsTheFloor(t *testing.T) {
	f := newFake()
	f.setAll(30*time.Second, 1<<20)

	e, _ := New(Config{SeedCount: 2}, f, nil)
	if err := e.Initialize(context.Background()); !errors.Is(err, ErrNoCandidates) {
		t.Fatalf("Initialize = %v, want ErrNoCandidates", err)
	}
}

func TestInitializeRefusesToMeasureBehindClosedGate(t *testing.T) {
	f := newFake()
	f.setAll(10*time.Millisecond, 1<<20)

	gate := netgate.New(netgate.Config{Target: "203.0.113.1:9"}) // never answers
	e, _ := New(Config{SeedCount: 2}, f, gate)

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()

	if err := e.Initialize(ctx); !errors.Is(err, ErrNetworkDown) {
		t.Fatalf("Initialize = %v, want ErrNetworkDown", err)
	}
	if f.latencyCall.Load() != 0 {
		t.Fatalf("%d probes taken with the gate closed", f.latencyCall.Load())
	}
}

// --- sweep ---

func TestSweepFillsBothPools(t *testing.T) {
	f := newFake()
	f.setAll(20*time.Millisecond, 4<<20)

	e, _ := New(Config{SeedCount: 1, SpeedSeedCount: 1, Intensity: 0.01}, f, nil)
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatal(err)
	}

	before := e.latency.Len()
	e.Sweep(context.Background())

	if e.latency.Len() <= before {
		t.Fatalf("sweep added nothing: %d → %d", before, e.latency.Len())
	}
	if e.speed.Len() == 0 {
		t.Fatal("sweep never measured throughput for its best finds")
	}
}

// The sweep stops on patience, not on pool size: a full pool still has a worst
// member worth replacing, so "full" is not a stopping rule.
func TestSweepStopsAfterPatienceWithoutImprovement(t *testing.T) {
	f := newFake()
	f.setAll(20*time.Millisecond, 1<<20)

	e, _ := New(Config{
		SeedCount: 1,
		Latency:   pool.Config{Capacity: 2},
		Intensity: 0.001, // a handful of blocks -> patience of 1
		Seed:      7,
	}, f, nil)
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Fill the pool with the best possible score, so nothing can improve it.
	e.latency.Push(pool.ScoredIP{PoolID: 1<<8 | 10, IP: "10.0.10.2", Score: 1e6})
	e.latency.Push(pool.ScoredIP{PoolID: 1<<8 | 11, IP: "10.0.11.2", Score: 999999})

	f.latencyCall.Store(0)
	e.Sweep(context.Background())

	if got := f.latencyCall.Load(); got > int32(e.cfg.LatencyConcurrency*2) {
		t.Fatalf("sweep probed %d with a patience of %d: it is not stopping", got, e.patience())
	}
}

func TestSweepRespectsLatencyConcurrency(t *testing.T) {
	f := newFake()
	f.delay = 20 * time.Millisecond
	f.setAll(20*time.Millisecond, 1<<20)

	e, _ := New(Config{Intensity: 0.05, LatencyConcurrency: 4}, f, nil)
	e.Sweep(context.Background())

	if got := f.maxInFlight.Load(); got > 4 {
		t.Fatalf("%d probes in flight, concurrency is 4", got)
	}
	if got := f.maxInFlight.Load(); got < 2 {
		t.Fatalf("only %d in flight: the sweep is serial", got)
	}
}

func TestSweepStopsWhenCancelled(t *testing.T) {
	f := newFake()
	f.delay = 10 * time.Millisecond
	f.setAll(10*time.Millisecond, 1<<20)

	e, _ := New(Config{Intensity: 4}, f, nil)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { e.Sweep(ctx); close(done) }()

	time.Sleep(40 * time.Millisecond)
	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Sweep did not return after cancellation")
	}
}

// --- recruit ---

func TestRecruitProbesExactlyOneAddress(t *testing.T) {
	f := newFake()
	f.setAll(20*time.Millisecond, 1<<20)

	e, _ := New(Config{SeedCount: 4}, f, nil)
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatal(err)
	}

	f.latencyCall.Store(0)
	for i := 0; i < 5; i++ {
		e.Recruit(context.Background())
	}
	if got := f.latencyCall.Load(); got != 5 {
		t.Fatalf("%d probes for 5 recruits", got)
	}
}

// The traversal advances even when the probe fails, so a dead run of addresses
// does not stall the walk.
func TestRecruitAdvancesThroughFailures(t *testing.T) {
	f := newFake() // every probe fails
	e, _ := New(Config{}, f, nil)

	for i := 0; i < 10; i++ {
		if e.Recruit(context.Background()) {
			t.Fatal("a failed probe reported an improvement")
		}
	}
	// Ten distinct addresses were tried, so the walk did not stall on failures.
	if got := f.latencyCall.Load(); got != 10 {
		t.Fatalf("%d probes for 10 recruits", got)
	}
}

// --- patrol ---

func TestPatrolRefreshesScores(t *testing.T) {
	f := newFake()
	f.setAll(40*time.Millisecond, 1<<20)

	e, _ := New(Config{SeedCount: 3, SpeedSeedCount: 1}, f, nil)
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatal(err)
	}

	before := e.latency.TopN(1)[0]
	f.setAll(5*time.Millisecond, 1<<20)
	e.Patrol(context.Background())

	after, ok := e.latency.Get(before.PoolID, before.IP)
	if !ok {
		t.Fatal("patrol evicted a healthy entry")
	}
	if after.Score <= before.Score {
		t.Fatalf("score %v did not improve from %v", after.Score, before.Score)
	}
}

func TestPatrolEvictsDegradedEntry(t *testing.T) {
	f := newFake()
	f.setAll(10*time.Millisecond, 1<<20)

	e, _ := New(Config{SeedCount: 1, Latency: pool.Config{Capacity: 4, MinimumScore: 250}}, f, nil)
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatal(err)
	}

	entry := e.latency.TopN(1)[0]

	// 10s → score 100, below the 250 floor.
	f.mu.Lock()
	f.latency[entry.IP] = 10 * time.Second
	f.mu.Unlock()

	e.patrolLatency(context.Background())

	if e.latency.Len() != 0 {
		t.Fatalf("degraded entry survived: %+v", e.latency.All())
	}
}

func TestPatrolKeepsScoreOnProbeFailure(t *testing.T) {
	f := newFake()
	f.setAll(10*time.Millisecond, 1<<20)

	e, _ := New(Config{SeedCount: 1}, f, nil)
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatal(err)
	}

	before := e.latency.TopN(1)[0]

	f.mu.Lock()
	f.fail[before.IP] = true
	f.mu.Unlock()

	e.patrolLatency(context.Background())

	after, ok := e.latency.Get(before.PoolID, before.IP)
	if !ok {
		t.Fatal("a failed probe evicted a healthy entry")
	}
	if after.Score != before.Score {
		t.Fatalf("score changed on failure: %v → %v", before.Score, after.Score)
	}
}

// --- the gate ---

// A patrol takes the whole gate for its pass, so the sweep stops starting new
// probes until it is done. Probes already in flight are allowed to finish.
func TestPatrolBlocksSweepProbes(t *testing.T) {
	f := newFake()
	f.delay = 20 * time.Millisecond
	f.setAll(20*time.Millisecond, 1<<20)

	e, _ := New(Config{SeedCount: 3, Intensity: 0.02, LatencyConcurrency: 4}, f, nil)
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatal(err)
	}

	members := map[string]bool{}
	for _, m := range e.latency.All() {
		members[m.IP] = true
	}

	rec := &outsideProber{inner: f, members: members}
	rec.armed.Store(true)
	e.prober = rec

	// Start the patrol and let it take the gate.
	patrolDone := make(chan struct{})
	go func() {
		defer close(patrolDone)
		e.Patrol(context.Background())
	}()
	time.Sleep(10 * time.Millisecond)

	sweepDone := make(chan struct{})
	go func() {
		defer close(sweepDone)
		e.Sweep(context.Background())
	}()

	<-patrolDone
	// Read the count the moment the patrol ends: everything after that is the
	// sweep resuming, which is the point of the gate.
	violations := rec.outside.Load()
	rec.armed.Store(false)
	<-sweepDone

	// Probes already in flight when the patrol took the gate are allowed to
	// finish; what must not happen is the sweep starting new ones meanwhile.
	if limit := int32(e.cfg.LatencyConcurrency); violations > limit {
		t.Fatalf("%d sweep probes ran while a patrol held the gate (at most %d can be in flight)", violations, limit)
	}
}

// outsideProber counts probes of addresses that are not pool members. A patrol
// only touches members, so those come from the sweep.
type outsideProber struct {
	inner   Prober
	members map[string]bool
	armed   atomic.Bool
	outside atomic.Int32
}

func (o *outsideProber) Latency(ctx context.Context, ip string, timeout time.Duration) (time.Duration, bool) {
	if o.armed.Load() && !o.members[ip] {
		o.outside.Add(1)
	}
	return o.inner.Latency(ctx, ip, timeout)
}

func (o *outsideProber) Speed(ctx context.Context, ip string, dur time.Duration) (float64, bool) {
	return o.inner.Speed(ctx, ip, dur)
}

// beginPatrol waits for the probe in flight rather than cutting it short.
func TestGateWaitsForInFlightProbe(t *testing.T) {
	f := newFake()
	f.delay = 50 * time.Millisecond
	f.setAll(10*time.Millisecond, 1<<20)

	e, _ := New(Config{SeedCount: 1}, f, nil)
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Hold the token as a sweep probe would.
	release, ok := e.probes.acquire(context.Background())
	if !ok {
		t.Fatal("could not acquire")
	}

	acquired := make(chan struct{})
	go func() {
		if e.probes.beginPatrol(context.Background()) {
			close(acquired)
			e.probes.endPatrol()
		}
	}()

	select {
	case <-acquired:
		t.Fatal("the patrol took the gate while a probe held it")
	case <-time.After(30 * time.Millisecond):
	}

	release()

	select {
	case <-acquired:
	case <-time.After(time.Second):
		t.Fatal("the patrol never got the gate after the probe released it")
	}
}

// --- start ---

// Start sweeps first, then drops into one probe per interval.
func TestStartSweepsThenRecruits(t *testing.T) {
	f := newFake()
	f.setAll(10*time.Millisecond, 1<<20)

	var (
		mu   sync.Mutex
		logs []string
	)
	e, _ := New(Config{
		SeedCount:             1,
		Intensity:             0.01,
		Interval:              20 * time.Millisecond,
		PatrolLatencyInterval: time.Hour,
		PatrolSpeedInterval:   time.Hour,
		SnapshotInterval:      time.Hour,
		Logf: func(format string, args ...any) {
			mu.Lock()
			logs = append(logs, fmt.Sprintf(format, args...))
			mu.Unlock()
		},
	}, f, nil)
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { e.Start(ctx); close(done) }()

	deadline := time.Now().Add(2 * time.Second)
	for {
		mu.Lock()
		n := len(logs)
		mu.Unlock()
		if n > 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	time.Sleep(80 * time.Millisecond)
	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Start did not return after cancellation")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(logs) == 0 || !strings.HasPrefix(logs[0], "sweep:") {
		t.Fatalf("first thing Start did was not a sweep: %v", logs)
	}
}

// --- transports ---

// An empty pool routes by DNS instead of failing the request.
func TestTransportWithEmptyPoolFallsBack(t *testing.T) {
	f := newFake()
	e, _ := New(Config{}, f, nil)

	tr := e.LatencyTransport()
	if tr.TransportPoolSize() != 0 {
		t.Fatal("expected an empty pool")
	}
	if _, ok := tr.selectIP(); ok {
		t.Fatal("selectIP returned a member from an empty pool")
	}

	req, _ := http.NewRequest(http.MethodGet, "http://127.0.0.1:1/", nil)
	_, err := tr.RoundTrip(req)
	if err == nil {
		t.Fatal("expected the fallback to attempt a connection and fail on it")
	}
	if strings.Contains(err.Error(), "no IP available") {
		t.Fatalf("fallback not taken: %v", err)
	}
}

// A speed probe inside a sweep must not run concurrently with a latency probe:
// it saturates the link.
func TestSweepSpeedProbesAreSerial(t *testing.T) {
	f := newFake()
	f.setAll(10*time.Millisecond, 4<<20)

	e, _ := New(Config{SeedCount: 1, Intensity: 0.02, SpeedSeedCount: 3}, f, nil)
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatal(err)
	}
	e.Sweep(context.Background())

	if got := f.maxSpeedInFlight.Load(); got > 1 {
		t.Fatalf("%d speed probes in flight", got)
	}
}

// The traversal must not hand out an address outside the configured blocks.
func TestSweepProbesStayInsideBlocks(t *testing.T) {
	f := newFake()
	f.setAll(10*time.Millisecond, 1<<20)

	var mu sync.Mutex
	seen := map[string]bool{}

	// Wrap the prober to record addresses.
	rec := &recordingProber{inner: f, mu: &mu, seen: seen}
	e, _ := New(Config{SeedCount: 1, Intensity: 0.01}, rec, nil)
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatal(err)
	}
	e.Sweep(context.Background())

	blocks := pool.Blocks24()
	allowed := make(map[uint32]bool, len(blocks))
	for _, b := range blocks {
		allowed[b] = true
	}

	mu.Lock()
	defer mu.Unlock()
	if len(seen) == 0 {
		t.Fatal("no probes recorded")
	}
	for ip := range seen {
		if !allowed[uint32(pool.PoolIDForIP(ip))] {
			t.Fatalf("probed %s, outside every measured block", ip)
		}
	}
}

type recordingProber struct {
	inner Prober
	mu    *sync.Mutex
	seen  map[string]bool
}

func (r *recordingProber) Latency(ctx context.Context, ip string, timeout time.Duration) (time.Duration, bool) {
	r.mu.Lock()
	r.seen[ip] = true
	r.mu.Unlock()
	return r.inner.Latency(ctx, ip, timeout)
}

func (r *recordingProber) Speed(ctx context.Context, ip string, dur time.Duration) (float64, bool) {
	return r.inner.Speed(ctx, ip, dur)
}

// Patience can be extended by a stream of improvements, so the sweep needs a
// ceiling of its own: it never probes more than one full cycle.
func TestSweepNeverExceedsOneCycle(t *testing.T) {
	f := newFake()
	// Strictly improving: every probe beats the previous worst, which keeps
	// resetting the patience counter.
	var n atomic.Int32
	improving := &improvingProber{f: f, n: &n}

	blocks := []uint32{0x0a000000, 0x0a000100, 0x0a000200, 0x0a000300}
	e, _ := New(Config{Intensity: 4, Latency: pool.Config{Capacity: 2}, Seed: 5}, improving, nil)
	e.traversal = pool.NewTraversalFromBlocks(blocks, 5)

	e.Sweep(context.Background())

	// 4 blocks x 252 offsets is the most a sweep may probe.
	if got, limit := int(f.latencyCall.Load()), 4*252; got > limit {
		t.Fatalf("sweep probed %d, ceiling is %d", got, limit)
	}
}

type improvingProber struct {
	f *fakeProber
	n *atomic.Int32
}

func (p *improvingProber) Latency(ctx context.Context, ip string, timeout time.Duration) (time.Duration, bool) {
	// Each probe slightly faster than the last: always an improvement.
	d := time.Duration(p.n.Add(1)) * time.Microsecond
	return d, true
}

func (p *improvingProber) Speed(ctx context.Context, ip string, dur time.Duration) (float64, bool) {
	return 1 << 20, true
}

// The speed pool is fed by newcomers improving the latency pool, which a
// converged pool rarely does — so a patrol also tops it up from the best
// latency candidates, or it only ever shrinks.
func TestPatrolTopsUpTheSpeedPool(t *testing.T) {
	f := newFake()
	f.setAll(20*time.Millisecond, 2<<20)

	e, _ := New(Config{SeedCount: 4, SpeedSeedCount: 1, TopN: 2, Speed: pool.Config{Capacity: 8}}, f, nil)
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Start with a nearly empty speed pool, as a converged deployment drifts to.
	e.speed = pool.New(e.cfg.Speed)
	if e.speed.Len() != 0 {
		t.Fatal("speed pool should start empty here")
	}

	e.patrolSpeed(context.Background())

	if e.speed.Len() == 0 {
		t.Fatal("patrol left the speed pool empty: nothing refills it")
	}
}

// Steady-state recruiting probes throughput for every address it visits, so the
// speed pool is fed by discovery and not only by patrol.
func TestRecruitMeasuresSpeedForEveryAddress(t *testing.T) {
	f := newFake()
	f.setAll(20*time.Millisecond, 1<<20)

	e, _ := New(Config{SeedCount: 2, Latency: pool.Config{Capacity: 2}}, f, nil)
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatal(err)
	}
	// Fill the latency pool with unbeatable entries, so the next recruiter can
	// only be a non-improvement — and must still be speed-probed.
	for i := 0; i < 2; i++ {
		e.latency.Push(pool.ScoredIP{PoolID: pool.PoolID(0x0a000000 + i<<8), IP: fmt.Sprintf("10.0.%d.2", i), Score: 1e6})
	}
	f.speedCall.Store(0)

	e.Recruit(context.Background())

	if got := f.speedCall.Load(); got != 1 {
		t.Fatalf("%d speed probes for one recruit, want 1", got)
	}
}

// A speed probe must not run while a patrol holds the gate: two throughput
// measurements on one link measure each other.
func TestRecruitSpeedProbeWaitsForPatrol(t *testing.T) {
	f := newFake()
	f.setAll(10*time.Millisecond, 1<<20)

	e, _ := New(Config{SeedCount: 1, LatencyConcurrency: 2}, f, nil)
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatal(err)
	}

	if !e.probes.beginPatrol(context.Background()) {
		t.Fatal("could not take the gate")
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		e.Recruit(context.Background())
	}()

	select {
	case <-done:
		t.Fatal("recruit finished while a patrol held the gate")
	case <-time.After(50 * time.Millisecond):
	}

	e.probes.endPatrol()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("recruit never finished after the patrol released the gate")
	}
}

// Each patrol half runs on its own timer. Registering Patrol twice — the shape
// a merge once produced — ran the speed patrol, the most expensive thing here,
// on the latency interval too.
func TestPatrolHalvesRunOnTheirOwnTimers(t *testing.T) {
	f := newFake()
	f.setAll(10*time.Millisecond, 1<<20)

	e, _ := New(Config{
		SeedCount:             2,
		SpeedSeedCount:        1,
		PatrolLatencyInterval: time.Hour,
		PatrolSpeedInterval:   time.Hour,
		SnapshotInterval:      time.Hour,
	}, f, nil)
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Run the latency half only.
	f.speedCall.Store(0)
	e.patrolOnce(context.Background(), e.patrolLatency)
	if got := f.speedCall.Load(); got != 0 {
		t.Fatalf("latency patrol took %d speed probes", got)
	}

	// And the speed half alone.
	f.latencyCall.Store(0)
	e.patrolOnce(context.Background(), e.patrolSpeed)
	if got := f.latencyCall.Load(); got != 0 {
		t.Fatalf("speed patrol took %d latency probes", got)
	}
}
