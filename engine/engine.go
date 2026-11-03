// Package engine schedules the measurements that keep two transport pools
// stocked, and exposes them as http.RoundTrippers.
//
// Four behaviours, with different cost profiles and reasons to run (see
// docs/adr/0005-three-maintenance-jobs.md):
//
//   - Initialize bootstraps both pools once and blocks.
//   - Scan explores address pools for new candidates.
//   - Patrol re-measures what is already held.
//   - Recruit is a small, frequent scan aimed at replenishment.
//
// Every measurement is gated: while the network gate is closed nothing is
// probed, and results that were already in flight are discarded rather than
// recorded (docs/adr/0002-network-gate.md).
package engine

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/geektr-cloud/go-cloudflare-fastest-transport/netgate"
	"github.com/geektr-cloud/go-cloudflare-fastest-transport/pool"
)

// Default floors for the two pools.
//
// The latency floor is expressed in latencyScore units: 250 means "hold
// anything that answers within four seconds". It is deliberately generous,
// because the pools rank and the transports only ever select Top-N — a mediocre
// member is never picked while better ones exist, and it still beats having no
// member at all when a domestic path is uniformly slow. A tight floor does not
// improve selection; it empties the pool and makes the relay fail.
//
// The speed floor is in bytes per second: below 64 KiB/s a layer download is
// better served by not pretending the edge is usable.
const (
	DefaultLatencyMinScore = 250
	DefaultSpeedMinScore   = 64 << 10
)

// MaxPatrolIntensity caps how far a patrol may scale past the pre-rewrite
// candidate volume.
//
// The old Refresh probed every candidate four times (TCPPing x4), so one patrol
// at intensity 4 issues the same order of probes that a single old-style
// refresh did end to end. Beyond that a patrol stops being a maintenance pass
// and becomes a continuous crawl of the address space.
const MaxPatrolIntensity = 4.0

// Errors returned by Engine.
var (
	// ErrNoCandidates means every probe failed, so there is nothing to serve.
	ErrNoCandidates = errors.New("engine: no candidate produced a measurement")

	// ErrNetworkDown means the gate stayed closed for the whole wait.
	ErrNetworkDown = errors.New("engine: local network is not reachable")
)

// Prober measures one IP. *probe.Prober implements it; tests substitute fakes.
type Prober interface {
	Latency(ctx context.Context, ip string, timeout time.Duration) (time.Duration, bool)
	Speed(ctx context.Context, ip string, dur time.Duration) (float64, bool)
}

// Config bounds an Engine. Zero values take the defaults below.
type Config struct {
	// Latency and Speed bound the two transport pools.
	Latency pool.Config
	Speed   pool.Config

	// TopN is how many of the best-scoring IPs each transport selects from.
	TopN int

	// LatencyProbeTimeout bounds one latency probe.
	LatencyProbeTimeout time.Duration

	// SpeedProbeDuration is how long one speed probe reads for.
	SpeedProbeDuration time.Duration

	// LatencyConcurrency is how many latency probes run at once. Speed probes
	// always run one at a time: they saturate the link, so parallel runs would
	// measure each other.
	LatencyConcurrency int

	// Penalty multiplies an IP's score when a request through it fails.
	Penalty float64

	// SeedCount is how many latency results initialization gathers before it
	// stops; SpeedSeedCount is how many of the best it then speed-probes.
	SeedCount      int
	SpeedSeedCount int

	// ScanInterval drives the background scan. Its volume is set by
	// PatrolIntensity, not by a separate count: one quantity, one knob.
	ScanInterval time.Duration

	// PatrolLatencyInterval / PatrolSpeedInterval drive the two patrols.
	PatrolLatencyInterval time.Duration
	PatrolSpeedInterval   time.Duration

	// RecruitSamples / RecruitInterval drive the frequent small scan.
	RecruitSamples  int
	RecruitInterval time.Duration

	// PatrolIntensity sets the scan budget, measured against the pre-rewrite
	// pool manager: 1 allows as many candidates as its Refresh generated (one
	// IP per /24 across the published ranges, ~6k), 0.5 allows half, above 1
	// proportionally more. Clamped to MaxPatrolIntensity.
	//
	// It is a ceiling, not a quota. A scan stops as soon as the latency pool
	// has taken Capacity admissible results, so the budget is only spent in
	// full when most candidates fail — which is exactly when looking longer
	// pays. Patrol itself is not scaled: it re-measures members, whose count
	// the pool's capacity already bounds.
	PatrolIntensity float64

	// SnapshotPath is where to persist the candidate snapshot. Empty disables
	// persistence.
	SnapshotPath string

	// SnapshotInterval is how often the snapshot is refreshed.
	SnapshotInterval time.Duration

	// BootstrapHost is resolved when there is no snapshot, to get a first
	// candidate list. Usually the upstream hostname.
	BootstrapHost string

	// DialTimeout bounds a single TCP connect made by a transport.
	DialTimeout time.Duration

	// Logf, when set, receives lifecycle messages — one line per scan. Nil is
	// silent, which is what tests and one-shot callers want. It is a hook
	// rather than a logger dependency: this package is published on its own and
	// should not impose one.
	Logf func(format string, args ...any)
}

func (c *Config) applyDefaults() {
	// Filled field by field: an operator who sets only the floor must not have
	// it overwritten by the default for the capacity.
	if c.Latency.Capacity == 0 {
		c.Latency.Capacity = 64
	}
	if c.Latency.MinimumScore == 0 {
		c.Latency.MinimumScore = DefaultLatencyMinScore
	}
	if c.Latency.MaxPerPool == 0 {
		c.Latency.MaxPerPool = 4
	}
	if c.Speed.Capacity == 0 {
		c.Speed.Capacity = 8
	}
	if c.Speed.MinimumScore == 0 {
		c.Speed.MinimumScore = DefaultSpeedMinScore
	}
	if c.Speed.MaxPerPool == 0 {
		c.Speed.MaxPerPool = 2
	}
	if c.TopN <= 0 {
		c.TopN = 3
	}
	if c.LatencyProbeTimeout <= 0 {
		c.LatencyProbeTimeout = 2 * time.Second
	}
	if c.SpeedProbeDuration <= 0 {
		c.SpeedProbeDuration = 3 * time.Second
	}
	if c.LatencyConcurrency <= 0 {
		// A bad path is mostly timeouts, so the sweep is latency-bound rather
		// than CPU-bound: more workers shorten a pass without adding traffic.
		c.LatencyConcurrency = 32
	}
	if c.Penalty <= 0 || c.Penalty >= 1 {
		c.Penalty = 0.5
	}
	if c.SeedCount <= 0 {
		c.SeedCount = 10
	}
	if c.SpeedSeedCount <= 0 {
		c.SpeedSeedCount = 3
	}
	if c.ScanInterval <= 0 {
		c.ScanInterval = time.Hour
	}
	if c.PatrolLatencyInterval <= 0 {
		// Cheap: a patrol only re-measures the members the pool already holds,
		// so this is a freshness cadence, not a discovery one.
		c.PatrolLatencyInterval = 5 * time.Minute
	}
	if c.PatrolSpeedInterval <= 0 {
		c.PatrolSpeedInterval = 30 * time.Minute
	}
	if c.RecruitSamples <= 0 {
		c.RecruitSamples = 2
	}
	if c.RecruitInterval <= 0 {
		c.RecruitInterval = 10 * time.Minute
	}
	if c.DialTimeout <= 0 {
		c.DialTimeout = 5 * time.Second
	}
	if c.PatrolIntensity <= 0 {
		c.PatrolIntensity = 1
	}
	if c.PatrolIntensity > MaxPatrolIntensity {
		c.PatrolIntensity = MaxPatrolIntensity
	}
	if c.SnapshotInterval <= 0 {
		c.SnapshotInterval = time.Hour
	}
}

// Engine owns the two transport pools and the goroutines that maintain them.
type Engine struct {
	cfg    Config
	prober Prober
	gate   *netgate.Gate

	latency *pool.Pool
	speed   *pool.Pool

	mu         sync.Mutex
	transports map[string]*transportEntry
	plain      *http.Transport

	// patrolMu serialises patrol against recruit. A patrol is a bulk pass over
	// every member; letting a recruit probe concurrently would have both
	// competing for the link and each measuring the other's traffic.
	patrolMu sync.Mutex
}

// New returns an Engine. A nil gate means "assume the network is up", which is
// what tests and one-shot callers want.
func New(cfg Config, p Prober, g *netgate.Gate) (*Engine, error) {
	if p == nil {
		return nil, errors.New("engine: nil prober")
	}
	cfg.applyDefaults()

	return &Engine{
		cfg:        cfg,
		prober:     p,
		gate:       g,
		latency:    pool.New(cfg.Latency),
		speed:      pool.New(cfg.Speed),
		transports: make(map[string]*transportEntry),
	}, nil
}

// Config returns the effective configuration.
func (e *Engine) Config() Config { return e.cfg }

// LatencyPool exposes the low-latency pool (read-mostly; for diagnostics).
func (e *Engine) LatencyPool() *pool.Pool { return e.latency }

// SpeedPool exposes the high-speed pool (read-mostly; for diagnostics).
func (e *Engine) SpeedPool() *pool.Pool { return e.speed }

// networkUp reports whether measurements may be taken right now.
func (e *Engine) networkUp() bool { return e.gate == nil || e.gate.Open() }

// logf reports a lifecycle event, if anyone is listening.
func (e *Engine) logf(format string, args ...any) {
	if e.cfg.Logf != nil {
		e.cfg.Logf(format, args...)
	}
}

// --- initialization ---

// Initialize boots the transport and blocks until it is usable.
//
// One IP is sampled from every address pool and latency-probed. The first
// SeedCount successes are enough to open the transport; the best SpeedSeedCount
// of them are then speed-probed immediately, so no pool ever holds an entry
// whose score was never measured (docs/adr/0007-no-pending-state.md).
//
// Speed-probe failures are not errors: the high-speed pool then comes up
// smaller — possibly empty — and the first patrol or recruit fills it.
func (e *Engine) Initialize(ctx context.Context) error {
	if e.gate != nil {
		if !e.gate.WaitOpen(ctx, 200*time.Millisecond) {
			return ErrNetworkDown
		}
	}

	results, _ := e.probeLatency(ctx, e.initialCandidates(ctx), e.cfg.SeedCount, e.cfg.Latency.MinimumScore)

	// Candidates come from a snapshot, then from DNS, then from sampling the
	// published ranges — and every earlier step can be short. A hostname usually
	// resolves to a handful of addresses, and a snapshot is only as wide as the
	// last Top-N. Topping up from the ranges matters most when those few
	// addresses *work*: without it the relay would start with two edges and wait
	// an hour for the first scan.
	if need := e.cfg.SeedCount - len(results); need > 0 && ctx.Err() == nil {
		extra, _ := e.probeLatency(ctx, sampleCandidates(seedTopUp(need)), need, e.cfg.Latency.MinimumScore)
		results = append(results, extra...)
	}

	if len(results) == 0 {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return ErrNoCandidates
	}

	// Admit only the best SeedCount, not everything that happened to be in
	// flight when the stop fired: the pool's contents must not depend on probe
	// scheduling.
	chosen := topByScore(results, e.cfg.SeedCount)
	for _, r := range chosen {
		e.recordLatency(r)
	}

	// Bootstrap the speed pool from the best latency performers, measured now.
	for _, r := range topByScore(chosen, e.cfg.SpeedSeedCount) {
		if !e.networkUp() {
			break
		}
		e.measureSpeed(ctx, r.poolID, r.ip)
	}

	// Every candidate measured but none cleared the floor. Reporting success
	// here would leave a transport that can only answer "no IP available".
	if e.latency.Len() == 0 {
		return fmt.Errorf("%w: %d candidates measured, none above the latency floor of %.0f",
			ErrNoCandidates, len(results), e.cfg.Latency.MinimumScore)
	}
	return nil
}

// --- the three maintenance jobs ---

// Scan explores address pools for candidates and measures both dimensions:
// latency for everything it samples, then speed for everything reachable.
func (e *Engine) Scan(ctx context.Context, budget int) int {
	start := time.Now()
	// The sweep runs to the end of its budget even once the pool is full: a
	// full pool still has a worst member, and only new measurements can replace
	// it. The budget — not the pool's fill level — is what bounds the cost
	// (ADR-0015).
	r := e.scanCandidates(ctx, sampleCandidates(budget))

	// probed is the number that matters: the budget is a ceiling, and a healthy
	// path stops far below it. Reporting budget instead would read as "5956
	// probes were issued" when a few hundred were.
	e.logf("scan: %d probed, %d responded, %d admitted in %s (latency=%d speed=%d)",
		r.probed, r.responded, r.admitted, time.Since(start).Round(100*time.Millisecond),
		e.latency.Len(), e.speed.Len())

	return r.admitted
}

// scanCandidates probes targets, admits what measures well and speed-probes the
// best newcomers. It probes every target it was given: bounding the sweep is the
// caller's job, through the budget.
func (e *Engine) scanCandidates(ctx context.Context, targets []target) scanReport {
	results, probed := e.probeLatency(ctx, targets, 0, e.cfg.Latency.MinimumScore)

	report := scanReport{probed: probed, responded: len(results)}
	for _, r := range results {
		if e.recordLatency(r) {
			report.admitted++
		}
	}

	// Speed-probe a bounded slice of the best, the way the old manager HTTP-pinged
	// the top of its latency results rather than everything. Serial on purpose:
	// speed probes saturate the link, so concurrent ones measure each other.
	for _, r := range topByScore(results, 5*e.cfg.SpeedSeedCount) {
		if ctx.Err() != nil || !e.networkUp() {
			break
		}
		e.measureSpeed(ctx, r.poolID, r.ip)
	}

	return report
}

// scanReport is what one sweep did: how much it cost, what answered, what stuck.
type scanReport struct {
	probed    int // probes issued
	responded int // probes that produced a measurement
	admitted  int // measurements the pool took
}

// Recruit is a small scan on a short cadence: it keeps the pools from draining
// between full scans. A rejected IP may be recruited again the moment it
// measures well — recruits judge only the score they just took.
func (e *Engine) Recruit(ctx context.Context) int {
	// Waits for a patrol in progress: the two are bulk measurements of the same
	// links, and running them together makes both numbers wrong.
	e.patrolMu.Lock()
	defer e.patrolMu.Unlock()

	// RecruitSamples counts address pools, not candidates: a recruit is meant to
	// touch many ranges shallowly rather than dig into one.
	return e.scanCandidates(ctx, sampleOnePerPool(e.cfg.RecruitSamples)).admitted
}

// Patrol re-measures every member of both pools.
//
// Exhaustive rather than sampled: the member count is bounded by the pools'
// capacity, so the cost is small, and a sampled patrol would leave stale scores
// competing against fresh ones. Discovery belongs to Scan and Recruit.
func (e *Engine) Patrol(ctx context.Context) {
	e.patrolMu.Lock()
	defer e.patrolMu.Unlock()

	e.patrolLatency(ctx)
	e.patrolSpeed(ctx)
	e.pruneTransports()
}

// seedTopUp sizes the extra sampling that tops an undersized bootstrap up to
// SeedCount. Only a fraction of the published space is reachable from any one
// vantage point — a measured domestic host found 6 of 30 — so the probe count
// has to be several times the number of results wanted.
func seedTopUp(need int) int {
	n := need * 4
	if n > 64 {
		n = 64
	}
	return n
}

// scanBudget translates PatrolIntensity into a ceiling on candidates per scan.
func (e *Engine) scanBudget() int {
	intensity := e.cfg.PatrolIntensity
	if intensity <= 0 {
		intensity = 1
	}
	if intensity > MaxPatrolIntensity {
		intensity = MaxPatrolIntensity
	}

	n := int(math.Round(float64(legacyCandidateCount()) * intensity))
	if n < 1 {
		n = 1
	}
	return n
}

func (e *Engine) patrolLatency(ctx context.Context) {
	for _, entry := range e.latency.All() {
		if ctx.Err() != nil || !e.networkUp() {
			return
		}
		d, ok := e.prober.Latency(ctx, entry.IP, e.cfg.LatencyProbeTimeout)
		if !ok {
			continue
		}
		e.recordLatency(measurement{poolID: entry.PoolID, ip: entry.IP, score: latencyScore(d)})
	}
}

func (e *Engine) patrolSpeed(ctx context.Context) {
	for _, entry := range e.speed.All() {
		if ctx.Err() != nil || !e.networkUp() {
			return
		}
		e.measureSpeed(ctx, entry.PoolID, entry.IP)
	}
}

// --- measurement plumbing ---

type measurement struct {
	poolID pool.PoolID
	ip     string
	score  float64
}

// latencyScore turns a measurement into the pool's ordering: 1e6/milliseconds.
//
// A countdown (1000-ms) looks natural and is wrong. It saturates at one second,
// so every edge slower than that ties at zero — and a domestic relay routinely
// lives there, where the best reachable edge answers in ~900ms and the rest in
// 2-3s. Ties at zero turn Top-N selection into a lottery among edges that are
// not equally good.
//
// The reciprocal never saturates, and it shares its shape with the penalty:
// halving a score is the same step as doubling the latency, so a failed request
// and a slower edge are measured on one scale.
func latencyScore(d time.Duration) float64 {
	ms := float64(d) / float64(time.Millisecond)
	if ms < 1 {
		ms = 1
	}
	return 1e6 / ms
}

// recordLatency admits a latency result, discarding it if the gate closed while
// the probe was in flight: a measurement taken across an outage describes the
// outage.
func (e *Engine) recordLatency(m measurement) bool {
	if !e.networkUp() {
		return false
	}
	return e.latency.Push(pool.ScoredIP{PoolID: m.poolID, IP: m.ip, Score: m.score})
}

// measureSpeed probes one IP and admits the result. Reports whether it landed.
func (e *Engine) measureSpeed(ctx context.Context, id pool.PoolID, ip string) bool {
	speed, ok := e.prober.Speed(ctx, ip, e.cfg.SpeedProbeDuration)
	if !ok || !e.networkUp() {
		return false
	}
	return e.speed.Push(pool.ScoredIP{PoolID: id, IP: ip, Score: speed})
}

// probeLatency probes targets with LatencyConcurrency workers.
//
// earlyStop > 0 cancels the remaining probes once that many successes have been
// collected; initialization uses it to avoid probing every pool when ten
// answers would already open the transport.
func (e *Engine) probeLatency(ctx context.Context, targets []target, earlyStop int, minScore float64) ([]measurement, int) {
	if len(targets) == 0 || !e.networkUp() {
		return nil, 0
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		mu      sync.Mutex
		results []measurement
		done    atomic.Int32
		probed  atomic.Int32
	)

	sem := make(chan struct{}, e.cfg.LatencyConcurrency)
	var wg sync.WaitGroup

	for _, t := range targets {
		if ctx.Err() != nil {
			break
		}
		wg.Add(1)
		sem <- struct{}{}

		go func(t target) {
			defer wg.Done()
			defer func() { <-sem }()

			probed.Add(1)
			d, ok := e.prober.Latency(ctx, t.ip, e.cfg.LatencyProbeTimeout)
			if !ok {
				return
			}
			score := latencyScore(d)

			mu.Lock()
			results = append(results, measurement{poolID: t.poolID, ip: t.ip, score: score})
			// Only a result the pool would actually take counts towards the
			// early stop; otherwise a run of slow-but-alive candidates ends the
			// sweep with nothing admitted.
			reached := int(done.Load())
			if score >= minScore {
				reached = int(done.Add(1))
			}
			mu.Unlock()

			if earlyStop > 0 && reached >= earlyStop {
				cancel()
			}
		}(t)
	}

	wg.Wait()
	return results, int(probed.Load())
}

// --- scheduling ---

// Start scans once and then runs the maintenance loops until ctx ends.
//
// The order is the design: explore first, maintain second (ADR-0014). Start
// does not initialize — the caller decides whether startup blocks on that — and
// it is safe to call even if the pools are still empty.
func (e *Engine) Start(ctx context.Context) {
	// The first full scan runs now, and the periodic jobs start after it.
	//
	// Initialize only seeds the pools with a handful of addresses, so deferring
	// exploration by a whole scan interval would leave the relay running on a
	// bootstrap-sized pool — for the hour it is least likely to survive
	// uninterrupted. The patrols are held back for the mirror-image reason: with
	// ten bootstrap members, a five-minute re-measure pass has almost nothing to
	// maintain and competes with the scan for the same links.
	e.Scan(ctx, e.scanBudget())

	var wg sync.WaitGroup

	loops := []struct {
		interval time.Duration
		run      func(context.Context)
	}{
		{e.cfg.RecruitInterval, func(ctx context.Context) { e.Recruit(ctx) }},
		{e.cfg.ScanInterval, func(ctx context.Context) { e.Scan(ctx, e.scanBudget()) }},
		{e.cfg.PatrolLatencyInterval, e.patrolLatency},
		{e.cfg.PatrolSpeedInterval, e.patrolSpeed},
		{e.cfg.SnapshotInterval, func(context.Context) { e.saveSnapshot() }},
	}

	for _, l := range loops {
		wg.Add(1)
		go func(interval time.Duration, run func(context.Context)) {
			defer wg.Done()
			runEvery(ctx, interval, run)
		}(l.interval, l.run)
	}

	wg.Wait()
}

// runEvery calls run on each tick until ctx ends. It deliberately does not run
// immediately: Initialize already did the first pass, and a scan at startup
// would compete with it.
func runEvery(ctx context.Context, interval time.Duration, run func(context.Context)) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			run(ctx)
		}
	}
}

// Close persists the candidate snapshot and releases pooled connections.
func (e *Engine) Close() {
	// Written here as well as on the interval: a restart is the moment the
	// snapshot matters, and an hour-old file loses whatever the last patrol
	// learned.
	e.saveSnapshot()

	e.mu.Lock()
	defer e.mu.Unlock()

	for ip, entry := range e.transports {
		entry.transport.CloseIdleConnections()
		delete(e.transports, ip)
	}
	if e.plain != nil {
		e.plain.CloseIdleConnections()
	}
}

// --- address pool sampling ---

type target struct {
	poolID pool.PoolID
	ip     string
}

// sampleOnePerPool draws one IP from n randomly chosen address pools, or from
// every pool when n <= 0 or n exceeds the pool count.
func sampleOnePerPool(n int) []target {
	pools := pool.AddressPools()
	if len(pools) == 0 {
		return nil
	}

	if n <= 0 || n >= len(pools) {
		out := make([]target, 0, len(pools))
		for _, ap := range pools {
			if ip, ok := pool.SampleFromCIDR(ap.CIDR); ok {
				out = append(out, target{poolID: ap.ID, ip: ip})
			}
		}
		return out
	}

	perm := rand.Perm(len(pools))
	out := make([]target, 0, n)
	for _, i := range perm[:n] {
		if ip, ok := pool.SampleFromCIDR(pools[i].CIDR); ok {
			out = append(out, target{poolID: pools[i].ID, ip: ip})
		}
	}
	return out
}

// topByScore returns the n highest-scoring measurements.
func topByScore(ms []measurement, n int) []measurement {
	if n <= 0 || len(ms) == 0 {
		return nil
	}

	sorted := make([]measurement, len(ms))
	copy(sorted, ms)
	// Insertion sort: n is single digits.
	for i := 1; i < len(sorted); i++ {
		for j := i; j > 0 && sorted[j].score > sorted[j-1].score; j-- {
			sorted[j], sorted[j-1] = sorted[j-1], sorted[j]
		}
	}

	if n > len(sorted) {
		n = len(sorted)
	}
	return sorted[:n]
}

// Describe renders both pools for diagnostics.
func (e *Engine) Describe() string {
	return fmt.Sprintf("latency=%d speed=%d", e.latency.Len(), e.speed.Len())
}

// legacyCandidateCount is the number of candidates the pre-rewrite pool manager
// generated in one Refresh: one random IP per /24 across every published range.
//
// It is computed from the range list rather than hardcoded so the baseline stays
// true when Cloudflare adds or retires prefixes — the number is "one per /24",
// not a magic total.
func legacyCandidateCount() int {
	total := 0
	for _, ap := range pool.AddressPools() {
		ones, bits := ap.CIDR.Mask.Size()
		if bits-ones < 8 {
			total++
			continue
		}
		total += 1 << (24 - ones)
	}
	if total == 0 {
		return 1
	}
	return total
}

// sampleCandidates draws n IPs at random from the address pools, weighted by
// size so a /12 contributes proportionally more than a /22.
//
// Sampling uniformly across all published addresses is equivalent to the old
// manager's "one IP per /24" when the sample is a fraction of the space, and it
// spreads a long patrol over every prefix instead of favouring the order the
// ranges happen to be listed in.
func sampleCandidates(n int) []target {
	pools := pool.AddressPools()
	if len(pools) == 0 || n <= 0 {
		return nil
	}

	weights := make([]int, len(pools))
	total := 0
	for i, ap := range pools {
		ones, bits := ap.CIDR.Mask.Size()
		w := 1
		if bits-ones >= 8 {
			w = 1 << (24 - ones)
		}
		weights[i] = w
		total += w
	}

	out := make([]target, 0, n)
	for len(out) < n {
		idx := weightedPick(weights, total)
		ap := pools[idx]
		ip, ok := pool.SampleFromCIDR(ap.CIDR)
		if !ok {
			continue
		}
		out = append(out, target{poolID: ap.ID, ip: ip})
	}
	return out
}

func weightedPick(weights []int, total int) int {
	r := rand.IntN(total)
	for i, w := range weights {
		if r < w {
			return i
		}
		r -= w
	}
	return len(weights) - 1
}
