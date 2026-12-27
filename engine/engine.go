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

// Defaults for body-failure tracking and edge quarantine.
const (
	DefaultFailureWindow    = 5 * time.Minute
	DefaultFailureThreshold = 2
	DefaultQuarantine       = 15 * time.Minute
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

	// ErrNoAvailableEdge means every member of Top-N was excluded or
	// quarantined for a request that carries retry exclusions. Unlike an empty
	// pool, this must not fall back to DNS and silently reuse a failed edge.
	ErrNoAvailableEdge = errors.New("engine: no available edge")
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

	// FailureWindow is the sliding window in which body failures count toward
	// quarantine. Zero uses five minutes; a negative duration disables
	// quarantine while leaving the ordinary score penalty enabled.
	FailureWindow time.Duration

	// FailureThreshold is how many body failures inside FailureWindow trigger
	// quarantine. Zero uses two. Any other value below one is invalid.
	FailureThreshold int

	// Quarantine is how long an edge remains ineligible before a successful
	// probe may release it. Zero uses fifteen minutes; a negative duration
	// disables quarantine while leaving the ordinary score penalty enabled.
	// Expiry alone never returns an edge to selection.
	Quarantine time.Duration

	// Now supplies the body-failure component's clock. Nil uses time.Now.
	// Tests can inject a deterministic clock; no per-edge timers are started.
	Now func() time.Time

	// SeedCount is how many latency results initialization gathers before it
	// stops; SpeedSeedCount is how many of the best it then speed-probes.
	SeedCount      int
	SpeedSeedCount int

	// Intensity is the patience of the opening sweep: it stops after
	// Intensity x len(blocks) consecutive probes that did not improve the pool.
	//
	// It is a fraction of one full cycle over the block list, so it scales with
	// the list rather than with an absolute probe count: the same 0.13 means
	// ~303 probes against Cloudflare's 2334 /24s and a handful against a short
	// list of three subnets.
	Intensity float64

	// Interval is how long the steady state rests between single probes.
	// It is a sleep after each probe, not a ticker: the period is
	// Interval + probe duration, which cannot pile up.
	Interval time.Duration

	// PatrolLatencyInterval / PatrolSpeedInterval drive the patrols, which
	// preempt everything else.
	PatrolLatencyInterval time.Duration
	PatrolSpeedInterval   time.Duration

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

	// Seed fixes the traversal order; 0 picks a fresh one per process, which is
	// what a restart should do — a different order explores different ground.
	Seed uint64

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
	if c.Speed.Capacity == 0 {
		c.Speed.Capacity = 8
	}
	if c.Speed.MinimumScore == 0 {
		c.Speed.MinimumScore = DefaultSpeedMinScore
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
	if c.FailureWindow == 0 {
		c.FailureWindow = DefaultFailureWindow
	}
	if c.FailureThreshold == 0 {
		c.FailureThreshold = DefaultFailureThreshold
	}
	if c.Quarantine == 0 {
		c.Quarantine = DefaultQuarantine
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	if c.SeedCount <= 0 {
		c.SeedCount = 10
	}
	if c.SpeedSeedCount <= 0 {
		c.SpeedSeedCount = 3
	}
	if c.PatrolLatencyInterval <= 0 {
		// Cheap: a patrol only re-measures the members the pool already holds,
		// so this is a freshness cadence, not a discovery one.
		c.PatrolLatencyInterval = 5 * time.Minute
	}
	if c.PatrolSpeedInterval <= 0 {
		c.PatrolSpeedInterval = 30 * time.Minute
	}
	if c.Interval <= 0 {
		c.Interval = 10 * time.Second
	}
	if c.DialTimeout <= 0 {
		c.DialTimeout = 5 * time.Second
	}
	if c.Intensity <= 0 {
		c.Intensity = 0.13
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
	health  *edgeHealth

	traversal *pool.Traversal
	probes    *probeGate
	speedMu   sync.Mutex

	mu         sync.Mutex
	transports map[string]*transportEntry
	plain      *http.Transport
}

// New returns an Engine. A nil gate means "assume the network is up", which is
// what tests and one-shot callers want.
func New(cfg Config, p Prober, g *netgate.Gate) (*Engine, error) {
	if p == nil {
		return nil, errors.New("engine: nil prober")
	}
	if cfg.FailureThreshold < 0 {
		return nil, errors.New("engine: failure threshold must be positive when set")
	}
	cfg.applyDefaults()

	// A fresh order per process unless the caller pinned one: a restart should
	// explore different ground, not repeat the same prefix.
	seed := cfg.Seed
	if seed == 0 {
		seed = rand.Uint64()
	}

	return &Engine{
		cfg:        cfg,
		prober:     p,
		gate:       g,
		traversal:  pool.NewTraversal(seed),
		probes:     newProbeGate(cfg.LatencyConcurrency),
		latency:    pool.New(cfg.Latency),
		speed:      pool.New(cfg.Speed),
		health:     newEdgeHealth(cfg),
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

	targets := e.initialCandidates(ctx)
	for len(targets) < e.cfg.SeedCount {
		id, ip, ok := e.traversal.Next()
		if !ok {
			break
		}
		targets = append(targets, target{poolID: id, ip: ip})
	}

	results, _ := e.probeLatency(ctx, targets, e.cfg.SeedCount, e.cfg.Latency.MinimumScore)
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

	// Bootstrap the speed pool from the best of them, measured now.
	for _, r := range topByScore(chosen, e.cfg.SpeedSeedCount) {
		if !e.networkUp() {
			break
		}
		e.measureSpeed(ctx, r.poolID, r.ip)
	}

	if e.latency.Len() == 0 {
		return fmt.Errorf("%w: %d candidates measured, none above the latency floor of %.0f",
			ErrNoCandidates, len(results), e.cfg.Latency.MinimumScore)
	}
	return nil
}

func (e *Engine) Sweep(ctx context.Context) int {
	if e.traversal.Blocks() == 0 {
		return 0
	}

	patience := e.patience()
	// Patience can be extended indefinitely by a stream of improvements, so it
	// needs a ceiling: one full cycle over the block list. A sweep may stop
	// early or run to one pass, never further.
	ceiling := e.traversal.Blocks()
	start := time.Now()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		mu       sync.Mutex
		stall    int
		admitted int
		probed   int
	)

	sem := make(chan struct{}, e.cfg.LatencyConcurrency)
	var wg sync.WaitGroup

	for {
		mu.Lock()
		full := stall >= patience || probed >= ceiling
		mu.Unlock()
		if full || ctx.Err() != nil {
			break
		}

		id, ip, ok := e.traversal.Next()
		if !ok {
			break
		}

		mu.Lock()
		probed++
		mu.Unlock()

		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()

			improved := e.probeAddress(ctx, id, ip, false)

			mu.Lock()
			if improved {
				admitted++
				stall = 0
			} else {
				stall++
			}
			mu.Unlock()
		}()
	}
	wg.Wait()

	e.logf("sweep: %d probed, %d admitted, stopped after %d without improvement in %s (latency=%d speed=%d)",
		probed, admitted, stall, time.Since(start).Round(100*time.Millisecond),
		e.latency.Len(), e.speed.Len())

	return admitted
}

// Recruit probes exactly one address and reports whether it helped.
func (e *Engine) Recruit(ctx context.Context) bool {
	return e.probeNext(ctx)
}

// patience is how many unproductive probes end a sweep.
func (e *Engine) patience() int {
	n := int(math.Round(float64(e.traversal.Blocks()) * e.cfg.Intensity))
	if n < 1 {
		n = 1
	}
	return n
}

// Recruit probes exactly one address from the traversal and reports whether it
// improved the pool.
func (e *Engine) probeNext(ctx context.Context) bool {
	id, ip, ok := e.traversal.Next()
	if !ok {
		return false
	}
	return e.probeAddress(ctx, id, ip, true)
}

// probeAddress measures one address, admits it and reports whether the pool got
// better for it.
//
// withSpeed probes throughput as well, whatever the latency result did. The
// steady state does that for every address it visits, which is how the speed
// pool is fed by discovery rather than only by patrol; the sweep does it only
// for a newcomer that lands near the top, because a sweep probes thousands of
// addresses and a speed probe costs a second of the link rather than a round
// trip.
func (e *Engine) probeAddress(ctx context.Context, id pool.PoolID, ip string, withSpeed bool) bool {
	release, ok := e.probes.acquire(ctx)
	if !ok {
		return false
	}

	before, worstBefore := e.latency.Stats()
	d, measured := e.prober.Latency(ctx, ip, e.cfg.LatencyProbeTimeout)
	release()

	if !measured || !e.networkUp() {
		return false
	}

	e.recordLatency(measurement{poolID: id, ip: ip, score: latencyScore(d)})

	after, worstAfter := e.latency.Stats()
	improved := after > before || worstAfter > worstBefore

	if withSpeed || (improved && e.isTopOfThePool(id, ip)) {
		e.measureSpeed(ctx, id, ip)
	}
	return improved
}

// isTopOfThePool reports whether an entry is among the best the latency pool
// holds, which is the only part of it the speed pool cares about.
func (e *Engine) isTopOfThePool(id pool.PoolID, ip string) bool {
	for _, entry := range e.latency.TopN(5 * e.cfg.SpeedSeedCount) {
		if entry.PoolID == id && entry.IP == ip {
			return true
		}
	}
	return false
}

// Patrol re-measures every member of both pools.
//
// Exhaustive rather than sampled: the member count is bounded by the pools'
// capacity, so the cost is small, and a sampled patrol would leave stale scores
// competing against fresh ones. Discovery belongs to Scan and Recruit.
func (e *Engine) Patrol(ctx context.Context) {
	e.patrolOnce(ctx, func(ctx context.Context) {
		e.patrolLatency(ctx)
		e.patrolSpeed(ctx)
	})
}

// patrolOnce runs one patrol body under the exclusive gate.
func (e *Engine) patrolOnce(ctx context.Context, body func(context.Context)) {
	if !e.probes.beginPatrol(ctx) {
		return
	}
	defer e.probes.endPatrol()

	body(ctx)
	e.pruneTransports()
	e.health.prune(e.edgeHeld)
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
		e.measureSpeedUngated(ctx, entry.PoolID, entry.IP)
	}

	// Top up from the best latency candidates.
	//
	// A speed pool can only lose members otherwise: entries are added when a
	// newcomer improves the latency pool, and a converged pool rarely does. On a
	// measured deployment that left the pool drifting from 8 members to 6 with
	// nothing able to replace them — a pool that only shrinks is not maintained.
	// Two Top-N is a bounded six probes, and it is the part of the latency pool
	// most likely to be fast in absolute terms anyway.
	if e.speed.Len() >= e.cfg.Speed.Capacity {
		return
	}
	for _, entry := range e.latency.TopN(2 * e.cfg.TopN) {
		if ctx.Err() != nil || !e.networkUp() {
			return
		}
		e.measureSpeedUngated(ctx, entry.PoolID, entry.IP)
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
	held := e.latency.Push(pool.ScoredIP{PoolID: m.poolID, IP: m.ip, Score: m.score})
	if held && e.networkUp() {
		e.health.probeSucceeded(healthKey{poolID: m.poolID, ip: m.ip})
	}
	return held
}

// measureSpeed probes one IP and admits the result. Reports whether it landed.
//
// Serialised: a speed probe saturates the link, so two running together measure
// each other rather than the edges. The sweep is concurrent in latency probes,
// which is why this needs a lock rather than an assumption.
func (e *Engine) measureSpeed(ctx context.Context, id pool.PoolID, ip string) bool {
	release, ok := e.probes.acquire(ctx)
	if !ok {
		return false
	}
	defer release()

	return e.measureSpeedUngated(ctx, id, ip)
}

// measureSpeedUngated is measureSpeed for callers that already hold the probe
// gate — a patrol, whose whole pass is exclusive.
func (e *Engine) measureSpeedUngated(ctx context.Context, id pool.PoolID, ip string) bool {
	e.speedMu.Lock()
	defer e.speedMu.Unlock()

	speed, ok := e.prober.Speed(ctx, ip, e.cfg.SpeedProbeDuration)
	if !ok || !e.networkUp() {
		return false
	}
	held := e.speed.Push(pool.ScoredIP{PoolID: id, IP: ip, Score: speed})
	if held && e.networkUp() {
		e.health.probeSucceeded(healthKey{poolID: id, ip: ip})
	}
	return held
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
	var wg sync.WaitGroup

	// The patrols start first so they can preempt the opening sweep, which is
	// the longest run of probes the process will ever do.
	loops := []struct {
		interval time.Duration
		run      func(context.Context)
	}{
		// One half of the patrol per timer. Registering Patrol() twice — which
		// is what a merge once did — runs both halves on the shorter interval,
		// and a speed patrol is the most expensive thing here.
		{e.cfg.PatrolLatencyInterval, func(ctx context.Context) { e.patrolOnce(ctx, e.patrolLatency) }},
		{e.cfg.PatrolSpeedInterval, func(ctx context.Context) { e.patrolOnce(ctx, e.patrolSpeed) }},
		{e.cfg.SnapshotInterval, func(context.Context) { e.saveSnapshot() }},
	}
	for _, l := range loops {
		wg.Add(1)
		go func(interval time.Duration, run func(context.Context)) {
			defer wg.Done()
			runEvery(ctx, interval, run)
		}(l.interval, l.run)
	}

	// Explore first: the pools hold only what Initialize seeded.
	e.Sweep(ctx)

	// Then a single probe per interval, forever. The traversal guarantees this
	// eventually tries every address, and the interval is the only thing
	// standing between the relay and its own bandwidth.
	wg.Add(1)
	go func() {
		defer wg.Done()
		e.recruitLoop(ctx)
	}()

	wg.Wait()
}

// recruitLoop probes one address, rests, repeats.
//
// The rest is a sleep after the probe rather than a ticker: the period is
// Interval + probe duration, which cannot pile up, and there is no tick to
// "catch up" on after a slow measurement.
func (e *Engine) recruitLoop(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		e.Recruit(ctx)
		select {
		case <-ctx.Done():
			return
		case <-time.After(e.cfg.Interval):
		}
	}
}

// runEvery calls run on each tick until ctx ends.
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
