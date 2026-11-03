package engine

import (
	"context"
	"errors"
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

func TestPatrolPlanCount(t *testing.T) {
	cases := []struct {
		intensity float64
		members   int
		want      int
	}{
		{1, 10, 10},
		{0.5, 10, 5},
		{0.1, 10, 1}, // never zero: a patrol that measures nothing is pointless
		{2, 10, 20},
		{4, 10, 40},
		{99, 10, 40}, // clamped to MaxPatrolIntensity
	}

	for _, c := range cases {
		e, _ := New(Config{PatrolIntensity: c.intensity}, newFake(), nil)
		if got := len(e.patrolPlan(c.members)); got != c.want {
			t.Errorf("intensity %v over %d members → %d probes, want %d",
				c.intensity, c.members, got, c.want)
		}
	}
}

func TestPatrolIntensityClamped(t *testing.T) {
	e, _ := New(Config{PatrolIntensity: 1000}, newFake(), nil)
	if got := e.Config().PatrolIntensity; got != MaxPatrolIntensity {
		t.Fatalf("intensity = %v, want clamp to %v", got, MaxPatrolIntensity)
	}
}

// Repeats are averaged, so intensity above 1 means a less noisy score, not a
// different one.
func TestPatrolAveragesRepeatedMeasurements(t *testing.T) {
	f := newFake()
	f.setAll(20*time.Millisecond, 1<<20)

	e, _ := New(Config{TopN: 1, SeedCount: 1, SpeedSeedCount: 1, PatrolIntensity: 1}, f, nil)
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatal(err)
	}

	entry := e.latency.TopN(1)[0]
	before := entry.Score

	// Now intensity 2 with a slower link: the average must land between.
	e.cfg.PatrolIntensity = 2
	f.setAll(40*time.Millisecond, 1<<20)
	e.patrolLatency(context.Background())

	after, ok := e.latency.Get(entry.PoolID, entry.IP)
	if !ok {
		t.Fatal("entry disappeared")
	}
	if after.Score >= before {
		t.Fatalf("score did not reflect the slower link: %v → %v", before, after.Score)
	}

	// 40ms → 960; averaging identical samples must land exactly there.
	if after.Score < 950 || after.Score > 970 {
		t.Fatalf("averaged score = %v, want ≈960", after.Score)
	}
}

func TestPatrolPartialCoversSubset(t *testing.T) {
	f := newFake()
	f.setAll(20*time.Millisecond, 1<<20)

	e, _ := New(Config{SeedCount: 8, SpeedSeedCount: 1, PatrolIntensity: 0.5}, f, nil)
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatal(err)
	}

	members := e.latency.Len()
	before := f.latencyCall.Load()

	e.patrolLatency(context.Background())

	probes := int(f.latencyCall.Load() - before)
	if probes >= members {
		t.Fatalf("intensity 0.5 probed %d of %d members", probes, members)
	}
	if probes == 0 {
		t.Fatal("intensity 0.5 probed nothing")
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
