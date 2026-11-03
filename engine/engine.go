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
	"sync"
	"sync/atomic"
	"time"

	"github.com/geektr-cloud/go-cloudflare-fastest-transport/netgate"
	"github.com/geektr-cloud/go-cloudflare-fastest-transport/pool"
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

	// ScanSamples / ScanInterval drive the background scan.
	ScanSamples  int
	ScanInterval time.Duration

	// PatrolLatencyInterval / PatrolSpeedInterval drive the two patrols.
	PatrolLatencyInterval time.Duration
	PatrolSpeedInterval   time.Duration

	// RecruitSamples / RecruitInterval drive the frequent small scan.
	RecruitSamples  int
	RecruitInterval time.Duration

	// PatrolIntensity scales how much a patrol explores, measured against the
	// pre-rewrite pool manager: 1 samples as many candidates as its Refresh
	// did (one IP per /24 across the published ranges, ~8.3k), 0.5 samples
	// half, above 1 proportionally more. Clamped to MaxPatrolIntensity.
	//
	// Membership re-measurement is not scaled: it is bounded by the pool's
	// capacity and is what keeps the scores honest.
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
}

func (c *Config) applyDefaults() {
	if c.Latency.Capacity == 0 {
		c.Latency = pool.Config{Capacity: 32, MinimumScore: 200, MaxPerPool: 4}
	}
	if c.Speed.Capacity == 0 {
		c.Speed = pool.Config{Capacity: 8, MinimumScore: 64 << 10, MaxPerPool: 2}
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
		c.LatencyConcurrency = 16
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
	if c.ScanSamples <= 0 {
		c.ScanSamples = 8
	}
	if c.ScanInterval <= 0 {
		c.ScanInterval = time.Hour
	}
	if c.PatrolLatencyInterval <= 0 {
		// A patrol explores as well as re-measures, so this is the cadence of a
		// full pass — the old manager's Refresh, not a liveness check.
		c.PatrolLatencyInterval = 30 * time.Minute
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

	results := e.probeLatency(ctx, e.initialCandidates(ctx), e.cfg.SeedCount)

	// Candidates come from a snapshot, then from DNS, then from sampling the
	// published ranges. Every earlier step can yield a dead list — a stale
	// snapshot, a hostname that resolves to edges this host cannot reach — so
	// fall back rather than fail while an unexplored range might still work.
	if len(results) == 0 {
		results = e.probeLatency(ctx, sampleOnePerPool(0), e.cfg.SeedCount)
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

	return nil
}

// --- the three maintenance jobs ---

// Scan explores address pools for candidates and measures both dimensions:
// latency for everything it samples, then speed for everything reachable.
func (e *Engine) Scan(ctx context.Context, samples int) int {
	results := e.scanLatency(ctx, samples)

	admitted := 0
	for _, r := range results {
		if e.recordLatency(r) {
			admitted++
		}
	}

	// Then measure speed for the same candidates. Serial on purpose: speed
	// probes saturate the link, so running them together would measure each
	// other rather than the edge.
	for _, r := range results {
		if ctx.Err() != nil || !e.networkUp() {
			break
		}
		e.measureSpeed(ctx, r.poolID, r.ip)
	}

	return admitted
}

// Recruit is a small scan on a short cadence: it keeps the pools from draining
// between full scans. A rejected IP may be recruited again the moment it
// measures well — recruits judge only the score they just took.
func (e *Engine) Recruit(ctx context.Context) int {
	// Waits for a patrol in progress: the two are bulk measurements of the same
	// links, and running them together makes both numbers wrong.
	e.patrolMu.Lock()
	defer e.patrolMu.Unlock()

	return e.Scan(ctx, e.cfg.RecruitSamples)
}

// Patrol re-measures every member of both pools.
//
// Exhaustive rather than sampled: with a bounded pool the cost is small, and a
// sampled patrol would leave stale scores competing against fresh ones.
func (e *Engine) Patrol(ctx context.Context) {
	e.patrolMu.Lock()
	defer e.patrolMu.Unlock()

	e.patrolLatency(ctx)
	e.patrolSpeed(ctx)
	e.explore(ctx)
	e.pruneTransports()
}

// explore samples candidates from the address pools and keeps what measures
// well.
//
// This is the half of a patrol that finds *new* addresses; patrolLatency and
// patrolSpeed only keep the current members honest. The volume is governed by
// PatrolIntensity, whose reference point is the pre-rewrite pool manager's
// candidate count (see legacyCandidateCount).
func (e *Engine) explore(ctx context.Context) {
	n := e.exploreSampleCount()
	if n <= 0 {
		return
	}

	results := e.probeLatency(ctx, sampleCandidates(n), 0)
	if len(results) == 0 {
		return
	}

	for _, r := range results {
		e.recordLatency(r)
	}

	// Speed-probe a bounded slice of the newcomers, the way the old manager
	// HTTP-pinged the top 5x its pool size rather than everything.
	budget := 5 * e.cfg.TopN
	for _, r := range topByScore(results, budget) {
		if ctx.Err() != nil || !e.networkUp() {
			return
		}
		e.measureSpeed(ctx, r.poolID, r.ip)
	}
}

// exploreSampleCount translates PatrolIntensity into a probe count.
func (e *Engine) exploreSampleCount() int {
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

// latencyScore inverts milliseconds so that larger is better, matching the
// pool's ordering. Sub-millisecond results are clamped rather than allowed to
// exceed the scale.
func latencyScore(d time.Duration) float64 {
	ms := float64(d) / float64(time.Millisecond)
	if ms < 0 {
		ms = 0
	}
	if ms > 1000 {
		ms = 1000
	}
	return 1000 - ms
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

// scanLatency samples address pools and probes their IPs with bounded
// concurrency, stopping early once the latency pool has enough fresh results to
// be worth the speed probes that follow.
func (e *Engine) scanLatency(ctx context.Context, samples int) []measurement {
	return e.probeLatency(ctx, sampleOnePerPool(samples), 0)
}

// probeLatency probes targets with LatencyConcurrency workers.
//
// earlyStop > 0 cancels the remaining probes once that many successes have been
// collected; initialization uses it to avoid probing every pool when ten
// answers would already open the transport.
func (e *Engine) probeLatency(ctx context.Context, targets []target, earlyStop int) []measurement {
	if len(targets) == 0 || !e.networkUp() {
		return nil
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		mu      sync.Mutex
		results []measurement
		done    atomic.Int32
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

			d, ok := e.prober.Latency(ctx, t.ip, e.cfg.LatencyProbeTimeout)
			if !ok {
				return
			}

			mu.Lock()
			results = append(results, measurement{poolID: t.poolID, ip: t.ip, score: latencyScore(d)})
			reached := int(done.Add(1))
			mu.Unlock()

			if earlyStop > 0 && reached >= earlyStop {
				cancel()
			}
		}(t)
	}

	wg.Wait()
	return results
}

// --- scheduling ---

// Start runs the maintenance loops until ctx ends. It does not initialize:
// callers decide whether startup blocks on Initialize, and Start is safe to
// call even if they did not.
func (e *Engine) Start(ctx context.Context) {
	var wg sync.WaitGroup

	loops := []struct {
		interval time.Duration
		run      func(context.Context)
	}{
		{e.cfg.RecruitInterval, func(ctx context.Context) { e.Recruit(ctx) }},
		{e.cfg.ScanInterval, func(ctx context.Context) { e.Scan(ctx, e.cfg.ScanSamples) }},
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
