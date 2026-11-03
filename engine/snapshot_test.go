package engine

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/geektr-cloud/go-cloudflare-fastest-transport/pool"
)

func newEngineWithSnapshot(t *testing.T, f *fakeProber, cfg Config) *Engine {
	t.Helper()
	cfg.SnapshotPath = filepath.Join(t.TempDir(), "cf-candidates.csv")
	e, err := New(cfg, f, nil)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

// The snapshot holds both pools, capped at TopN.
func TestSnapshotCapturesBothPools(t *testing.T) {
	f := newFake()
	f.setAll(20*time.Millisecond, 2<<20)

	e := newEngineWithSnapshot(t, f, Config{TopN: 2, SeedCount: 5, SpeedSeedCount: 2})
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatal(err)
	}

	snap := e.snapshot()
	if len(snap.Latency) != 2 {
		t.Fatalf("latency entries = %d, want TopN 2", len(snap.Latency))
	}
	if len(snap.Speed) == 0 {
		t.Fatal("speed entries missing")
	}
	for _, entry := range snap.Speed {
		if entry.Score <= 0 {
			t.Fatalf("speed entry has no score: %+v", entry)
		}
	}
}

func TestSaveAndLoadSnapshot(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cf-candidates.csv")

	want := Snapshot{
		Latency: []pool.ScoredIP{
			{PoolID: 1, IP: "104.16.0.1", Score: 385},
			{PoolID: 2, IP: "104.24.0.2", Score: 250},
		},
		Speed: []pool.ScoredIP{
			{PoolID: 1, IP: "104.16.0.1", Score: 734235.9},
		},
	}
	if err := SaveSnapshot(path, want); err != nil {
		t.Fatal(err)
	}

	got, err := LoadSnapshot(path)
	if err != nil {
		t.Fatal(err)
	}

	if len(got.Latency) != 2 || got.Latency[0].IP != "104.16.0.1" {
		t.Fatalf("latency = %+v", got.Latency)
	}
	if got.Latency[0].PoolID != 1 || got.Latency[0].Score != 385 {
		t.Fatalf("round trip changed the entry: %+v", got.Latency[0])
	}
	if len(got.Speed) != 1 || got.Speed[0].IP != "104.16.0.1" {
		t.Fatalf("speed = %+v", got.Speed)
	}
}

func TestLoadSnapshotMissingIsNotAnError(t *testing.T) {
	_, err := LoadSnapshot(filepath.Join(t.TempDir(), "absent.csv"))
	if !errors.Is(err, ErrNoSnapshot) {
		t.Fatalf("err = %v, want ErrNoSnapshot", err)
	}

	if _, err := LoadSnapshot(""); !errors.Is(err, ErrNoSnapshot) {
		t.Fatalf("empty path: err = %v", err)
	}
}

// A truncated or hand-mangled file must not look like a warm start with half
// the candidates — it is reported as no snapshot.
func TestLoadSnapshotRejectsEmptyFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "empty.csv")
	if err := os.WriteFile(path, []byte("kind,ip,pool_id,score\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadSnapshot(path); !errors.Is(err, ErrNoSnapshot) {
		t.Fatalf("err = %v, want ErrNoSnapshot", err)
	}
}

// Duplicates across the two pools collapse to one candidate.
func TestSnapshotCandidatesDeduplicate(t *testing.T) {
	snap := &Snapshot{
		Latency: []pool.ScoredIP{{PoolID: 1, IP: "104.16.0.1"}},
		Speed:   []pool.ScoredIP{{PoolID: 1, IP: "104.16.0.1"}, {PoolID: 2, IP: "104.24.0.2"}},
	}

	candidates := snap.Candidates()
	if len(candidates) != 2 {
		t.Fatalf("candidates = %+v, want 2", candidates)
	}
}

// A snapshot lets Initialize skip exploring the published ranges entirely.
func TestInitializeUsesSnapshot(t *testing.T) {
	f := newFake()
	f.setAll(30*time.Millisecond, 1<<20)

	e := newEngineWithSnapshot(t, f, Config{SeedCount: 2, SpeedSeedCount: 1})

	// Pre-seed a snapshot with two known-good addresses.
	if err := SaveSnapshot(e.cfg.SnapshotPath, Snapshot{
		Latency: []pool.ScoredIP{
			{PoolID: 7, IP: "198.51.100.1"},
			{PoolID: 7, IP: "198.51.100.2"},
		},
	}); err != nil {
		t.Fatal(err)
	}

	if err := e.Initialize(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Two probes, not sixteen: the snapshot was trusted as a candidate list.
	if got := int(f.latencyCall.Load()); got != 2 {
		t.Fatalf("probed %d candidates, want 2 from the snapshot", got)
	}
	if _, ok := e.latency.Get(7, "198.51.100.1"); !ok {
		t.Fatalf("snapshot candidate not admitted: %+v", e.latency.All())
	}
}

// A snapshot full of dead addresses falls back to exploring the ranges.
func TestInitializeFallsBackWhenSnapshotIsStale(t *testing.T) {
	f := newFake()
	f.setAll(30*time.Millisecond, 1<<20)

	e := newEngineWithSnapshot(t, f, Config{SeedCount: 2})

	if err := SaveSnapshot(e.cfg.SnapshotPath, Snapshot{
		Latency: []pool.ScoredIP{{PoolID: 7, IP: "198.51.100.9"}},
	}); err != nil {
		t.Fatal(err)
	}
	// The snapshot address no longer answers.
	f.mu.Lock()
	f.fail["198.51.100.9"] = true
	f.mu.Unlock()

	if err := e.Initialize(context.Background()); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if e.latency.Len() == 0 {
		t.Fatal("did not fall back to sampling the address ranges")
	}
}

// Writing a snapshot of an empty engine would look like a warm start on the
// next boot, so nothing is written.
func TestCloseSkipsEmptySnapshot(t *testing.T) {
	f := newFake()
	e := newEngineWithSnapshot(t, f, Config{})

	e.Close()

	if _, err := os.Stat(e.cfg.SnapshotPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("wrote a snapshot with no measurements: %v", err)
	}
}

func TestCloseWritesSnapshot(t *testing.T) {
	f := newFake()
	f.setAll(20*time.Millisecond, 1<<20)

	e := newEngineWithSnapshot(t, f, Config{TopN: 2, SeedCount: 2, SpeedSeedCount: 1})
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatal(err)
	}

	e.Close()

	snap, err := LoadSnapshot(e.cfg.SnapshotPath)
	if err != nil {
		t.Fatalf("snapshot not written on exit: %v", err)
	}
	if len(snap.Latency) == 0 {
		t.Fatal("snapshot has no latency candidates")
	}
}

// --- patrol intensity ---

func TestScanBudget(t *testing.T) {
	baseline := legacyCandidateCount()
	if baseline < 1000 {
		t.Fatalf("legacy candidate count collapsed to %d; the baseline is meant to be one per /24", baseline)
	}

	cases := []struct {
		intensity float64
		want      int
	}{
		{1, baseline},
		{0.5, baseline / 2},
		{0.1, int(math.Round(float64(baseline) * 0.1))},
		{2, baseline * 2},
		{4, baseline * 4},
		{1000, baseline * 4}, // clamped
	}

	for _, c := range cases {
		e, _ := New(Config{PatrolIntensity: c.intensity}, newFake(), nil)
		if got := e.scanBudget(); got != c.want {
			t.Errorf("intensity %v → %d samples, want %d", c.intensity, got, c.want)
		}
	}
}

func TestPatrolIntensityClamped(t *testing.T) {
	e, _ := New(Config{PatrolIntensity: 1000}, newFake(), nil)
	if got := e.Config().PatrolIntensity; got != MaxPatrolIntensity {
		t.Fatalf("intensity = %v, want clamp to %v", got, MaxPatrolIntensity)
	}
}

// The baseline is derived from the range list, so it tracks prefixes appearing
// or disappearing rather than being a number nobody can explain.
func TestLegacyCandidateCountMatchesPer24Blocks(t *testing.T) {
	want := 0
	for _, ap := range pool.AddressPools() {
		ones, bits := ap.CIDR.Mask.Size()
		if bits-ones < 8 {
			want++
			continue
		}
		want += 1 << (24 - ones)
	}
	if got := legacyCandidateCount(); got != want {
		t.Fatalf("legacyCandidateCount = %d, want %d", got, want)
	}
}

func TestSampleCandidatesSpread(t *testing.T) {
	samples := sampleCandidates(500)
	if len(samples) != 500 {
		t.Fatalf("got %d samples", len(samples))
	}

	// Every sample must belong to a published range and carry that range's ID.
	for _, s := range samples {
		if pool.PoolIDForIP(s.ip) != s.poolID {
			t.Fatalf("%s attributed to pool %d, want %d", s.ip, s.poolID, pool.PoolIDForIP(s.ip))
		}
	}

	// Not all from one range: sampling is weighted, not exclusive.
	pools := map[pool.PoolID]bool{}
	for _, s := range samples {
		pools[s.poolID] = true
	}
	if len(pools) < 3 {
		t.Fatalf("samples came from only %d ranges", len(pools))
	}
}

// Discovery belongs to Scan: a patrol only re-measures what is already held, so
// it must never silently change the pool's membership.
func TestScanFindsNewCandidatesAndPatrolDoesNot(t *testing.T) {
	f := newFake()
	f.setAll(30*time.Millisecond, 1<<20)

	e, _ := New(Config{SeedCount: 1, SpeedSeedCount: 1, PatrolIntensity: 0.01}, f, nil)
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatal(err)
	}

	before := e.latency.Len()
	e.Patrol(context.Background())
	if e.latency.Len() != before {
		t.Fatalf("patrol changed membership: %d → %d", before, e.latency.Len())
	}

	if e.Scan(context.Background(), e.scanBudget()) == 0 {
		t.Fatal("scan admitted nothing")
	}
	if e.latency.Len() <= before {
		t.Fatalf("scan added nothing: %d → %d", before, e.latency.Len())
	}
}

// The budget is a ceiling, not a quota: a scan stops as soon as the pool is
// stocked, which is what keeps a 6k-candidate budget from turning into a
// continuous crawl of the address space.
func TestScanStopsOnceThePoolIsStocked(t *testing.T) {
	f := newFake()
	f.setAll(30*time.Millisecond, 1<<20)

	e, _ := New(Config{PatrolIntensity: 1}, f, nil)
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.latencyCall.Store(0)

	budget := e.scanBudget()
	if budget < 1000 {
		t.Fatalf("budget collapsed to %d", budget)
	}
	e.Scan(context.Background(), budget)

	// Concurrency is 32, so the sweep may overshoot the stop by one wave.
	limit := int32(e.Config().Latency.Capacity + e.Config().LatencyConcurrency)
	if got := f.latencyCall.Load(); got > limit {
		t.Fatalf("scan probed %d candidates for a pool of %d (limit %d): the budget is being spent in full",
			got, e.Config().Latency.Capacity, limit)
	}
}

// A run of alive-but-slow candidates must not end the sweep early: the early
// stop counts only results the pool would actually take.
func TestScanEarlyStopIgnoresResultsBelowTheFloor(t *testing.T) {
	f := newFake()
	f.setAll(30*time.Second, 1<<20) // every candidate is below the floor

	e, _ := New(Config{Latency: pool.Config{MinimumScore: 250}}, f, nil)
	targets := sampleCandidates(200)
	got, probed := e.probeLatency(context.Background(), targets, 1, e.Config().Latency.MinimumScore)
	if len(got) != 200 || probed != 200 {
		t.Fatalf("stopped after %d of 200 results: a below-floor result counts as a success", len(got))
	}
}

// Intensity scales the exploration only; every member is still re-measured, or
// scores would rot for the sake of a smaller probe count.
func TestPatrolAlwaysRemeasuresMembers(t *testing.T) {
	f := newFake()
	f.setAll(20*time.Millisecond, 1<<20)

	e, _ := New(Config{SeedCount: 4, SpeedSeedCount: 1, PatrolIntensity: 0.001}, f, nil)
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatal(err)
	}

	members := e.latency.All()
	f.setAll(5*time.Millisecond, 1<<20)
	e.patrolLatency(context.Background())

	for _, m := range members {
		got, ok := e.latency.Get(m.PoolID, m.IP)
		if !ok {
			t.Fatalf("member %s disappeared", m.IP)
		}
		if got.Score <= m.Score {
			t.Fatalf("member %s was not re-measured: %v → %v", m.IP, m.Score, got.Score)
		}
	}
}

// --- patrol blocks recruit ---

// A patrol is a bulk pass over every member; a recruit running alongside it
// would compete for the link and make both numbers wrong.
func TestPatrolBlocksRecruit(t *testing.T) {
	e, _ := New(Config{SeedCount: 1, SpeedSeedCount: 1}, newFake(), nil)
	e.latency.Push(scored(1, "10.0.0.1", 900))

	// Simulate a patrol in progress by holding its lock.
	e.patrolMu.Lock()
	locked := make(chan struct{})
	release := make(chan struct{})
	go func() {
		close(locked)
		<-release
		e.patrolMu.Unlock()
	}()
	<-locked

	recruited := make(chan struct{})
	go func() {
		defer close(recruited)
		e.Recruit(context.Background())
	}()

	select {
	case <-recruited:
		t.Fatal("recruit ran while a patrol held the lock")
	case <-time.After(50 * time.Millisecond):
	}

	close(release)

	select {
	case <-recruited:
	case <-time.After(2 * time.Second):
		t.Fatal("recruit never ran after the patrol finished")
	}
}

// A recruit that acquires the lock first is not starved by a patrol.
func TestRecruitThenPatrolSerialise(t *testing.T) {
	e, _ := New(Config{SeedCount: 1, SpeedSeedCount: 1}, newFake(), nil)
	e.latency.Push(scored(1, "10.0.0.1", 900))

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); e.Recruit(context.Background()) }()
	go func() { defer wg.Done(); e.Patrol(context.Background()) }()

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("patrol and recruit deadlocked")
	}
}
