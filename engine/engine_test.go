package engine

import (
	"context"
	"errors"
	"fmt"
	"net"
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
// Defaults apply to every IP (the engine samples fresh random IPs each pass);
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

// setAll makes every IP measure the same.
func (f *fakeProber) setAll(latency time.Duration, speed float64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.defLat = latency
	f.defSpd = speed
}

func TestLatencyScoreIsReciprocal(t *testing.T) {
	cases := []struct {
		d    time.Duration
		want float64
	}{
		{0, 1e6},                      // clamped to 1ms, not +Inf
		{500 * time.Microsecond, 1e6}, // still 1ms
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

// The old countdown saturated at one second, so every edge slower than that
// tied at zero and Top-N became a lottery. A domestic relay lives in that band.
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

// A path can be uniformly slow; the floor must not be the thing that empties
// the pool, or the relay has nothing to select from.
func TestSlowPathStillFillsThePool(t *testing.T) {
	f := newFake()
	f.setAll(1100*time.Millisecond, 1<<20) // ~1.1s TTFB, as measured on a CN host

	e, err := New(Config{SeedCount: 6, SpeedSeedCount: 2}, f, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatalf("Initialize on a slow path: %v", err)
	}
	if e.latency.Len() == 0 {
		t.Fatal("pool empty on a 1.1s path")
	}
}

// Initialize reports failure when every measurement is below the floor, rather
// than handing back a transport that can only say "no IP available".
func TestInitializeFailsWhenNothingClearsTheFloor(t *testing.T) {
	f := newFake()
	f.setAll(30*time.Second, 1<<20)

	e, err := New(Config{SeedCount: 2}, f, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Initialize(context.Background()); !errors.Is(err, ErrNoCandidates) {
		t.Fatalf("Initialize = %v, want ErrNoCandidates", err)
	}
}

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
	if e.speed.Len() != 3 {
		t.Fatalf("speed pool holds %d, want SpeedSeedCount 3", e.speed.Len())
	}

	// ADR-0007: the speed pool holds real measurements, never a placeholder.
	for _, entry := range e.speed.All() {
		if entry.Score <= 0 {
			t.Fatalf("speed entry %+v has no measured score", entry)
		}
		if entry.Score != 5<<20 {
			t.Fatalf("speed score = %v, want 5MiB/s", entry.Score)
		}
	}
}

// Initialization stops probing once it has enough, rather than measuring every
// address pool.
func TestInitializeStopsAtSeedCount(t *testing.T) {
	f := newFake()
	f.setAll(40*time.Millisecond, 1<<20)

	e, _ := New(Config{SeedCount: 3, LatencyConcurrency: 1}, f, nil)
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatal(err)
	}

	// With concurrency 1 the stop fires after the third success, so at most one
	// probe beyond SeedCount can be in flight.
	if got := int(f.latencyCall.Load()); got > 4 {
		t.Fatalf("probed %d targets with SeedCount 3 and concurrency 1", got)
	}
	if e.latency.Len() != 3 {
		t.Fatalf("latency pool holds %d, want exactly SeedCount", e.latency.Len())
	}
}

// A speed pool that cannot be seeded is not a startup failure: patrol fills it.
func TestInitializeToleratesSpeedProbeFailures(t *testing.T) {
	f := newFake()
	f.setAll(40*time.Millisecond, 0) // speed 0 → every speed probe fails

	e, _ := New(Config{SeedCount: 4}, f, nil)
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatalf("Initialize: %v", err)
	}

	if e.latency.Len() == 0 {
		t.Fatal("latency pool should still be seeded")
	}
	if e.speed.Len() != 0 {
		t.Fatalf("speed pool should be empty, holds %d", e.speed.Len())
	}
}

func TestInitializeFailsWhenNothingResponds(t *testing.T) {
	f := newFake()

	e, _ := New(Config{}, f, nil)
	err := e.Initialize(context.Background())
	if !errors.Is(err, ErrNoCandidates) {
		t.Fatalf("err = %v, want ErrNoCandidates", err)
	}
}

func TestInitializeRefusesToMeasureBehindClosedGate(t *testing.T) {
	f := newFake()
	f.setAll(10*time.Millisecond, 1<<20)

	closed := netgate.New(netgate.Config{Dial: failingDial()})
	e, _ := New(Config{}, f, closed)

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()

	if err := e.Initialize(ctx); !errors.Is(err, ErrNetworkDown) {
		t.Fatalf("err = %v, want ErrNetworkDown", err)
	}
	if f.latencyCall.Load() != 0 {
		t.Fatal("probed while the gate was closed")
	}
}

func TestScanAdmitsLatencyAndSpeed(t *testing.T) {
	f := newFake()
	f.setAll(100*time.Millisecond, 2<<20)

	e, _ := New(Config{LatencyConcurrency: 4}, f, nil)
	admitted := e.Scan(context.Background(), 3)

	if admitted != 3 {
		t.Fatalf("admitted %d, want 3", admitted)
	}
	if e.latency.Len() != 3 {
		t.Fatalf("latency pool holds %d", e.latency.Len())
	}

	// Speed probes run after the latency pass, one at a time.
	if f.speedCall.Load() == 0 {
		t.Fatal("scan did not speed-probe its candidates")
	}
	if max := f.maxSpeedInFlight.Load(); max > 1 {
		t.Fatalf("speed probes ran %d at a time; they must be serial", max)
	}
}

func TestScanRespectsLatencyConcurrency(t *testing.T) {
	f := newFake()
	f.setAll(50*time.Millisecond, 1<<20)

	e, _ := New(Config{LatencyConcurrency: 2}, f, nil)
	e.Scan(context.Background(), 6)

	if max := f.maxInFlight.Load(); max > 2 {
		t.Fatalf("%d latency probes ran at once, limit was 2", max)
	}
	if max := f.maxInFlight.Load(); max < 2 {
		t.Logf("note: concurrency peaked at %d (scheduling dependent)", max)
	}
}

// A scan that started while the network was up but finished after it went down
// must not record anything: its numbers describe the outage.
func TestScanDiscardsResultsWhenGateCloses(t *testing.T) {
	f := newFake()
	f.setAll(50*time.Millisecond, 1<<20)

	var open atomic.Bool
	open.Store(false)
	gate := netgate.New(netgate.Config{Dial: func(ctx context.Context, network, addr string) (net.Conn, error) {
		if open.Load() {
			c, s := net.Pipe()
			go s.Close()
			return c, nil
		}
		return nil, errors.New("down")
	}})
	gate.Probe(context.Background()) // settle the verdict: closed

	e, _ := New(Config{}, f, gate)

	if admitted := e.Scan(context.Background(), 4); admitted != 0 {
		t.Fatalf("admitted %d measurements behind a closed gate", admitted)
	}
	if e.latency.Len() != 0 {
		t.Fatalf("pool holds %d entries", e.latency.Len())
	}
}

func TestPatrolRefreshesScores(t *testing.T) {
	f := newFake()
	f.setAll(50*time.Millisecond, 1<<20)

	e, _ := New(Config{SeedCount: 2, SpeedSeedCount: 2}, f, nil)
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatal(err)
	}

	before := e.latency.TopN(1)[0]

	// The network improves.
	f.setAll(10*time.Millisecond, 4<<20)
	e.Patrol(context.Background())

	after, ok := e.latency.Get(before.PoolID, before.IP)
	if !ok {
		t.Fatal("patrol evicted an entry that is still healthy")
	}
	if after.Score <= before.Score {
		t.Fatalf("score %v did not improve from %v", after.Score, before.Score)
	}
}

// A patrol that finds an IP degraded past the floor removes it.
func TestPatrolEvictsDegradedEntry(t *testing.T) {
	f := newFake()
	f.setAll(10*time.Millisecond, 1<<20)

	e, _ := New(Config{SeedCount: 1, SpeedSeedCount: 1, Latency: pool.Config{
		Capacity: 4, MinimumScore: 200, MaxPerPool: 4,
	}}, f, nil)
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatal(err)
	}

	entry := e.latency.TopN(1)[0]

	// 10s → score 100, below the 250 floor. (Under the reciprocal score a
	// 900ms edge is a *good* one, so this has to be genuinely degraded.)
	f.mu.Lock()
	f.latency[entry.IP] = 10 * time.Second
	f.mu.Unlock()

	e.patrolLatency(context.Background())

	if e.latency.Len() != 0 {
		t.Fatalf("degraded entry survived: %+v", e.latency.All())
	}
}

// An unreachable IP during patrol keeps its last known score rather than being
// treated as a zero.
func TestPatrolKeepsScoreOnProbeFailure(t *testing.T) {
	f := newFake()
	f.setAll(10*time.Millisecond, 1<<20)

	e, _ := New(Config{SeedCount: 1, SpeedSeedCount: 1}, f, nil)
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatal(err)
	}

	entry := e.latency.TopN(1)[0]

	f.mu.Lock()
	f.fail[entry.IP] = true
	f.mu.Unlock()

	e.patrolLatency(context.Background())

	after, ok := e.latency.Get(entry.PoolID, entry.IP)
	if !ok {
		t.Fatal("a failed probe evicted the entry")
	}
	if after.Score != entry.Score {
		t.Fatalf("score changed from %v to %v on a failed probe", entry.Score, after.Score)
	}
}

func TestRecruitIsASmallScan(t *testing.T) {
	f := newFake()
	f.setAll(50*time.Millisecond, 1<<20)

	e, _ := New(Config{RecruitSamples: 2}, f, nil)
	e.Recruit(context.Background())

	if got := int(f.latencyCall.Load()); got != 2 {
		t.Fatalf("recruit probed %d targets, want RecruitSamples 2", got)
	}
}

func TestStartRunsUntilCancelled(t *testing.T) {
	f := newFake()
	f.setAll(50*time.Millisecond, 1<<20)

	e, _ := New(Config{
		RecruitSamples:        1,
		RecruitInterval:       5 * time.Millisecond,
		ScanInterval:          time.Hour,
		PatrolLatencyInterval: time.Hour,
		PatrolSpeedInterval:   time.Hour,
	}, f, nil)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { e.Start(ctx); close(done) }()

	time.Sleep(60 * time.Millisecond)
	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Start did not return after cancellation")
	}

	if f.latencyCall.Load() < 2 {
		t.Fatalf("recruit loop did not run: %d probes", f.latencyCall.Load())
	}
}

// Start explores before it maintains: with a bootstrap-sized pool, the first
// full scan has to happen now, not one scan interval from now.
func TestStartScansBeforeStartingTheLoops(t *testing.T) {
	f := newFake()
	f.setAll(20*time.Millisecond, 1<<20)

	var (
		mu   sync.Mutex
		logs []string
	)
	e, _ := New(Config{
		SeedCount:       1,
		PatrolIntensity: 1,
		Latency:         pool.Config{Capacity: 8},
		// Every periodic job is parked an hour out, so anything that runs
		// immediately is Start's own scan.
		ScanInterval:          time.Hour,
		PatrolLatencyInterval: time.Hour,
		PatrolSpeedInterval:   time.Hour,
		RecruitInterval:       time.Hour,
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
	seeded := f.latencyCall.Load()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { e.Start(ctx); close(done) }()

	// Wait for the scan to finish, then stop.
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
	cancel()
	<-done

	mu.Lock()
	defer mu.Unlock()
	if len(logs) == 0 {
		t.Fatal("the first scan never ran")
	}
	if !strings.HasPrefix(logs[0], "scan:") {
		t.Fatalf("first thing Start did was not a scan: %q", logs[0])
	}

	// The scan admitted into an empty pool, so it must have probed more than the
	// seed did; and it must have stopped at capacity rather than at the 6k budget.
	probed := f.latencyCall.Load() - seeded
	if probed < 2 {
		t.Fatalf("only %d probes after Initialize: the initial scan did not explore", probed)
	}
	if probed > int32(e.Config().Latency.Capacity+e.Config().LatencyConcurrency) {
		t.Fatalf("%d probes for a pool of %d: the budget is being spent in full",
			probed, e.Config().Latency.Capacity)
	}
}

// Start's first scan reports what it did, because otherwise "did the scan run"
// is unanswerable from the outside.
func TestScanLogsWhatItDid(t *testing.T) {
	f := newFake()
	f.setAll(20*time.Millisecond, 1<<20)

	var got string
	e, _ := New(Config{
		SeedCount: 1,
		Logf:      func(format string, args ...any) { got = fmt.Sprintf(format, args...) },
	}, f, nil)
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatal(err)
	}

	e.Scan(context.Background(), 20)
	if !strings.Contains(got, "admitted") || !strings.Contains(got, "responded") {
		t.Fatalf("scan log line is not informative: %q", got)
	}
	if !strings.Contains(got, "latency=") {
		t.Fatalf("scan log line omits pool sizes: %q", got)
	}
}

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
