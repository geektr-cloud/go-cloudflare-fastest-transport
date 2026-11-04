package engine

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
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

// --- patience ---

// Patience scales with the block list, so the same intensity means "a large
// slice of the space" on Cloudflare and "a few addresses" on a short list.
func TestPatienceScalesWithTheBlockList(t *testing.T) {
	e, _ := New(Config{Intensity: 0.13, Seed: 3}, newFake(), nil)

	want := int(math.Round(float64(e.traversal.Blocks()) * 0.13))
	if got := e.patience(); got != want {
		t.Fatalf("patience = %d, want %d for %d blocks", got, want, e.traversal.Blocks())
	}

	short, _ := New(Config{Intensity: 0.13, Seed: 3}, newFake(), nil)
	short.traversal = pool.NewTraversalFromBlocks([]uint32{0x0a000000, 0x0a000100, 0x0a000200}, 1)
	if got := short.patience(); got != 1 {
		t.Fatalf("patience on a 3-block list = %d, want 1", got)
	}
}

func TestIntensityDefault(t *testing.T) {
	e, _ := New(Config{}, newFake(), nil)
	if got := e.Config().Intensity; got != 0.13 {
		t.Fatalf("default intensity = %v, want 0.13", got)
	}
}

// A full pool is not a reason to stop: it still has a worst member, and only a
// fresh measurement can replace it. Patience is what bounds the sweep, not the
// fill level.
func TestSweepKeepsGoingWhenThePoolIsFull(t *testing.T) {
	f := newFake()
	f.setAll(30*time.Millisecond, 1<<20)

	e, _ := New(Config{
		SeedCount: 4,
		Latency:   pool.Config{Capacity: 4},
		Intensity: 0.02,
		Seed:      11,
	}, f, nil)
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Fill it with unbeatable entries: every later probe is a non-improvement,
	// so the sweep must still run its full patience rather than stopping at 4.
	for i := 0; i < 4; i++ {
		e.latency.Push(pool.ScoredIP{PoolID: pool.PoolID(0x0a000000 + i<<8), IP: fmt.Sprintf("10.0.%d.2", i), Score: 1e6})
	}
	if e.latency.Len() != 4 {
		t.Fatalf("pool is not full: %d", e.latency.Len())
	}

	f.latencyCall.Store(0)
	e.Sweep(context.Background())

	want := e.patience()
	got := int(f.latencyCall.Load())
	if got < want {
		t.Fatalf("sweep probed %d with a full pool and a patience of %d", got, want)
	}
}

// Intensity scales the exploration only; every member is still re-measured, or
// scores would rot for the sake of a smaller probe count.
func TestPatrolAlwaysRemeasuresMembers(t *testing.T) {
	f := newFake()
	f.setAll(20*time.Millisecond, 1<<20)

	e, _ := New(Config{SeedCount: 4, SpeedSeedCount: 1}, f, nil)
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

// A patrol holds every probe slot for its whole pass, so a recruit waits.
func TestPatrolBlocksRecruit(t *testing.T) {
	f := newFake()
	f.setAll(10*time.Millisecond, 1<<20)

	e, _ := New(Config{SeedCount: 1, SpeedSeedCount: 1, LatencyConcurrency: 4}, f, nil)
	if err := e.Initialize(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Drain the gate as a patrol would.
	if !e.probes.beginPatrol(context.Background()) {
		t.Fatal("could not take the gate")
	}

	recruited := make(chan struct{})
	go func() {
		defer close(recruited)
		e.Recruit(context.Background())
	}()

	select {
	case <-recruited:
		t.Fatal("recruit ran while a patrol held every slot")
	case <-time.After(50 * time.Millisecond):
	}

	e.probes.endPatrol()

	select {
	case <-recruited:
	case <-time.After(2 * time.Second):
		t.Fatal("recruit never ran after the patrol released the gate")
	}
}
