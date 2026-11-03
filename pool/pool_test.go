package pool

import (
	"fmt"
	"testing"
)

func mustPush(t *testing.T, p *Pool, id PoolID, ip string, score float64) {
	t.Helper()
	if !p.Push(ScoredIP{PoolID: id, IP: ip, Score: score}) {
		t.Fatalf("Push(%d,%s,%v) rejected", id, ip, score)
	}
}

func scores(entries []ScoredIP) []float64 {
	out := make([]float64, len(entries))
	for i, e := range entries {
		out[i] = e.Score
	}
	return out
}

func TestPushKeepsDescendingOrder(t *testing.T) {
	p := New(Config{Capacity: 10})

	for _, s := range []float64{300, 900, 100, 700, 500} {
		mustPush(t, p, PoolID(1), fmt.Sprint(s), s)
	}

	got := scores(p.All())
	want := []float64{900, 700, 500, 300, 100}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("order = %v, want %v", got, want)
		}
	}
}

func TestPushUpdatesExistingEntry(t *testing.T) {
	p := New(Config{Capacity: 5})

	mustPush(t, p, 1, "1.1.1.1", 500)
	mustPush(t, p, 1, "1.1.1.2", 300)
	mustPush(t, p, 1, "1.1.1.1", 100) // same identity, lower score

	if p.Len() != 2 {
		t.Fatalf("Len = %d, want 2 (update must not insert)", p.Len())
	}

	e, ok := p.Get(1, "1.1.1.1")
	if !ok || e.Score != 100 {
		t.Fatalf("Get = %+v, %v", e, ok)
	}

	// And it must have moved below the other entry.
	all := p.All()
	if all[0].IP != "1.1.1.2" {
		t.Fatalf("order after update = %+v", all)
	}
}

// Same IP in two address pools is two distinct entries — ADR-0001.
func TestIdentityIsPoolIDPlusIP(t *testing.T) {
	p := New(Config{Capacity: 5})

	mustPush(t, p, 1, "1.1.1.1", 500)
	mustPush(t, p, 2, "1.1.1.1", 700)

	if p.Len() != 2 {
		t.Fatalf("Len = %d, want 2", p.Len())
	}
	if e, _ := p.Get(1, "1.1.1.1"); e.Score != 500 {
		t.Fatalf("pool 1 score = %v", e.Score)
	}
	if e, _ := p.Get(2, "1.1.1.1"); e.Score != 700 {
		t.Fatalf("pool 2 score = %v", e.Score)
	}
}

func TestBelowMinimumScoreIsRejected(t *testing.T) {
	p := New(Config{Capacity: 5, MinimumScore: 200})

	if p.Push(ScoredIP{PoolID: 1, IP: "1.1.1.1", Score: 199}) {
		t.Fatal("entry below MinimumScore was admitted")
	}
	if p.Len() != 0 {
		t.Fatalf("Len = %d, want 0", p.Len())
	}
}

// A measurement that decays past the floor evicts the entry it replaces.
func TestPushBelowMinimumRemovesExisting(t *testing.T) {
	p := New(Config{Capacity: 5, MinimumScore: 200})
	mustPush(t, p, 1, "1.1.1.1", 500)

	if p.Push(ScoredIP{PoolID: 1, IP: "1.1.1.1", Score: 100}) {
		t.Fatal("degenerate update accepted")
	}
	if p.Len() != 0 {
		t.Fatalf("Len = %d, want 0", p.Len())
	}
}

// Zero is a real score, not a missing measurement — ADR-0007.
func TestZeroScoreIsSelectable(t *testing.T) {
	p := New(Config{Capacity: 5, MinimumScore: 0})
	mustPush(t, p, 1, "1.1.1.1", 0)

	e, ok := p.Get(1, "1.1.1.1")
	if !ok || e.Score != 0 {
		t.Fatalf("zero-score entry = %+v, %v", e, ok)
	}
	if got := p.TopN(5); len(got) != 1 || got[0].IP != "1.1.1.1" {
		t.Fatalf("zero-score entry must be selectable, TopN = %+v", got)
	}
}

func TestCapacityEvictsLowest(t *testing.T) {
	p := New(Config{Capacity: 3})

	for _, s := range []float64{100, 200, 300} {
		mustPush(t, p, 1, fmt.Sprint(s), s)
	}

	// Better than the worst: evicts 100.
	mustPush(t, p, 1, "better", 250)
	if _, ok := p.Get(1, "100"); ok {
		t.Fatal("worst entry was not evicted")
	}

	// Worse than the current worst: rejected, pool unchanged.
	if p.Push(ScoredIP{PoolID: 1, IP: "worse", Score: 150}) {
		t.Fatal("entry worse than the pool minimum was admitted")
	}
	if _, ok := p.Get(1, "better"); !ok {
		t.Fatal("rejected push changed the pool")
	}
}

func TestMaxPerPoolLimit(t *testing.T) {
	p := New(Config{Capacity: 10, MaxPerPool: 2})

	mustPush(t, p, 1, "a", 900)
	mustPush(t, p, 1, "b", 800)

	// Third entry from the same address pool, worse than the worst held
	// member: rejected.
	if p.Push(ScoredIP{PoolID: 1, IP: "c", Score: 700}) {
		t.Fatal("MaxPerPool did not reject a worse third entry")
	}

	// A better one displaces the worst member of that address pool.
	mustPush(t, p, 1, "d", 850)
	if _, ok := p.Get(1, "b"); ok {
		t.Fatal("worst member of saturated address pool was not displaced")
	}

	// Other address pools are unaffected.
	mustPush(t, p, 2, "e", 100)
	if p.Len() != 3 {
		t.Fatalf("Len = %d, want 3", p.Len())
	}
}

func TestPenalizeMultipliesScore(t *testing.T) {
	p := New(Config{Capacity: 5})
	mustPush(t, p, 1, "1.1.1.1", 800)

	if !p.Penalize(1, "1.1.1.1", 0.5) {
		t.Fatal("penalize reported eviction")
	}
	if e, _ := p.Get(1, "1.1.1.1"); e.Score != 400 {
		t.Fatalf("score = %v, want 400", e.Score)
	}
}

func TestPenalizeEvictsBelowFloor(t *testing.T) {
	p := New(Config{Capacity: 5, MinimumScore: 200})
	mustPush(t, p, 1, "1.1.1.1", 300)

	if p.Penalize(1, "1.1.1.1", 0.5) {
		t.Fatal("entry below the floor was kept")
	}
	if p.Len() != 0 {
		t.Fatalf("Len = %d, want 0", p.Len())
	}
}

func TestPenalizeUnknownEntry(t *testing.T) {
	p := New(Config{Capacity: 5})
	if p.Penalize(1, "nope", 0.5) {
		t.Fatal("penalize reported success for an unknown entry")
	}
}

func TestTopN(t *testing.T) {
	p := New(Config{Capacity: 10})
	for _, s := range []float64{100, 500, 300, 900, 700} {
		mustPush(t, p, 1, fmt.Sprint(s), s)
	}

	top := p.TopN(3)
	if len(top) != 3 {
		t.Fatalf("TopN(3) returned %d", len(top))
	}
	if top[0].Score != 900 || top[1].Score != 700 || top[2].Score != 500 {
		t.Fatalf("TopN = %v", scores(top))
	}

	if got := p.TopN(99); len(got) != 5 {
		t.Fatalf("TopN beyond capacity returned %d", len(got))
	}
	if got := p.TopN(0); got != nil {
		t.Fatalf("TopN(0) = %v", got)
	}
}

func TestAllReturnsCopy(t *testing.T) {
	p := New(Config{Capacity: 5})
	mustPush(t, p, 1, "1.1.1.1", 500)

	all := p.All()
	all[0].Score = 0

	if e, _ := p.Get(1, "1.1.1.1"); e.Score != 500 {
		t.Fatal("All returned a live slice")
	}
}

func TestEmptyPool(t *testing.T) {
	p := New(Config{Capacity: 5})

	if p.Len() != 0 {
		t.Fatal("fresh pool not empty")
	}
	if got := p.TopN(3); len(got) != 0 {
		t.Fatalf("TopN on empty = %v", got)
	}
	if _, ok := p.Get(1, "x"); ok {
		t.Fatal("Get on empty pool")
	}
}
