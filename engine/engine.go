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
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/geektr-cloud/go-cloudflare-fastest-transport/netgate"
	"github.com/geektr-cloud/go-cloudflare-fastest-transport/pool"
)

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

	targets := sampleOnePerPool(0) // 0 → every address pool
	results := e.probeLatency(ctx, targets, e.cfg.SeedCount)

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
	return e.Scan(ctx, e.cfg.RecruitSamples)
}

// Patrol re-measures every member of both pools.
//
// Exhaustive rather than sampled: with a bounded pool the cost is small, and a
// sampled patrol would leave stale scores competing against fresh ones.
func (e *Engine) Patrol(ctx context.Context) {
	e.patrolLatency(ctx)
	e.patrolSpeed(ctx)
	e.pruneTransports()
}

func (e *Engine) patrolLatency(ctx context.Context) {
	snapshot := e.latency.All()
	for _, entry := range snapshot {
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
	snapshot := e.speed.All()
	for _, entry := range snapshot {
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

// Close releases pooled connections.
func (e *Engine) Close() {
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
