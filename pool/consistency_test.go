package pool

import (
	"fmt"
	"math/rand"
	"sync"
	"testing"
)

// The index, the sorted slice and the per-pool counters are three views of the
// same fact; any operation that leaves them disagreeing shows up as a stale
// entry that can never be found or evicted again.
func TestConsistencyAfterChurn(t *testing.T) {
	p := New(Config{Capacity: 16, MinimumScore: 50, MaxPerPool: 4})
	rng := rand.New(rand.NewSource(42))

	for i := 0; i < 5000; i++ {
		id := PoolID(rng.Intn(12))
		ip := fmt.Sprintf("10.0.%d.%d", id, rng.Intn(6))
		score := float64(rng.Intn(1000))

		if rng.Intn(10) == 0 {
			p.Penalize(id, ip, 0.5)
		} else {
			p.Push(ScoredIP{PoolID: id, IP: ip, Score: score})
		}

		if i%500 == 0 {
			assertConsistent(t, p)
		}
	}
	assertConsistent(t, p)
}

func assertConsistent(t *testing.T, p *Pool) {
	t.Helper()

	all := p.All()

	if len(all) > p.cfg.Capacity {
		t.Fatalf("over capacity: %d > %d", len(all), p.cfg.Capacity)
	}

	// Sorted descending.
	for i := 1; i < len(all); i++ {
		if compare(all[i-1], all[i]) > 0 {
			t.Fatalf("not sorted at %d: %v then %v", i, all[i-1], all[i])
		}
	}

	// Index agrees with the slice, and has no stale keys.
	if len(p.index) != len(all) {
		t.Fatalf("index has %d keys for %d entries", len(p.index), len(all))
	}
	for pos, e := range all {
		got, ok := p.index[identity(e)]
		if !ok || got != pos {
			t.Fatalf("index[%v] = %d,%v want %d", identity(e), got, ok, pos)
		}
	}

	// Per-pool counters agree with the slice.
	want := map[PoolID]int{}
	for _, e := range all {
		want[e.PoolID]++
	}
	for id, n := range want {
		if p.perPool[id] != n {
			t.Fatalf("perPool[%d] = %d, want %d", id, p.perPool[id], n)
		}
		if p.cfg.MaxPerPool > 0 && n > p.cfg.MaxPerPool {
			t.Fatalf("pool %d holds %d > MaxPerPool %d", id, n, p.cfg.MaxPerPool)
		}
	}
	for id := range p.perPool {
		if want[id] == 0 {
			t.Fatalf("perPool has stale key %d", id)
		}
	}
}

// Selection is called per request while patrols mutate the pool.
func TestConcurrentReadWrite(t *testing.T) {
	p := New(Config{Capacity: 32, MinimumScore: 10, MaxPerPool: 8})

	var wg sync.WaitGroup

	// Writer: admission, as a scan would do.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 20000; i++ {
			p.Push(ScoredIP{PoolID: PoolID(i % 8), IP: fmt.Sprint(i), Score: float64(i % 1000)})
		}
	}()

	// Readers: selection plus penalties, as request handling would do.
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 2000; i++ {
				for _, e := range p.TopN(3) {
					p.Penalize(e.PoolID, e.IP, 0.9)
				}
			}
		}()
	}

	wg.Wait()
	assertConsistent(t, p)
}
