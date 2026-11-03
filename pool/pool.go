// Package pool holds scored Cloudflare IPs in a capacity-bounded collection
// ordered by score.
//
// A Pool knows nothing about networks: it stores, ranks and evicts. Everything
// that measures an IP lives in the probe and engine packages.
package pool

import (
	"sort"
	"sync"
)

// PoolID identifies a Cloudflare address pool: the integer form of the CIDR
// block's network address.
type PoolID uint32

// ScoredIP is one candidate IP and the score it earned.
//
// Identity is PoolID + IP. The same IP may appear in two different Pools with
// unrelated scores; a caller holding a ScoredIP must know which Pool it came
// from.
//
// Every entry in a Pool is a real measurement: there is no "not yet measured"
// state, because bootstrap entries are probed before they are admitted
// (ADR-0007). A score of 0 is a real, usually poor, measurement.
type ScoredIP struct {
	PoolID PoolID
	IP     string
	Score  float64
}

// Config bounds a Pool.
type Config struct {
	// Capacity is the maximum number of entries. Pushing into a full pool
	// evicts the lowest scorer.
	Capacity int

	// MinimumScore is the floor. An entry scoring below it is discarded
	// outright rather than merely deprioritised.
	MinimumScore float64

	// MaxPerPool caps how many entries from one address pool may be held at
	// once, so a single CIDR block can't crowd out the others.
	MaxPerPool int
}

// Pool is a score-ordered collection of ScoredIP with bounded capacity.
//
// Implementation is a slice kept sorted by descending score plus a map index;
// with a capacity of tens of entries this is simpler than container/heap and its
// linear insert is irrelevant.
type Pool struct {
	cfg Config

	mu      sync.RWMutex
	entries []ScoredIP       // sorted by Score, descending
	index   map[ScoredIP]int // (PoolID, IP) → position in entries
	perPool map[PoolID]int   // PoolID → how many entries held
}

// New returns a Pool bounded by cfg.
func New(cfg Config) *Pool {
	if cfg.Capacity <= 0 {
		cfg.Capacity = 1
	}
	return &Pool{
		cfg:     cfg,
		index:   make(map[ScoredIP]int),
		perPool: make(map[PoolID]int),
	}
}

// Config returns the pool's bounds.
func (p *Pool) Config() Config { return p.cfg }

// Len returns the number of entries held.
func (p *Pool) Len() int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return len(p.entries)
}

// Push admits an entry.
//
// If PoolID and IP already exist the score is replaced in place. Otherwise the
// entry is admitted subject to MinimumScore and MaxPerPool; when the pool is
// full the lowest scorer is evicted to make room. A push that is rejected leaves
// the pool untouched.
//
// Push reports whether the entry is in the pool afterwards.
func (p *Pool) Push(s ScoredIP) bool {
	if s.Score < p.cfg.MinimumScore {
		// Below the floor: drop it, and drop any older copy too. A score can
		// only decay past the floor if a measurement said so.
		p.remove(s)
		return false
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if pos, ok := p.index[identity(s)]; ok {
		p.setAt(pos, s)
		return true
	}

	if p.cfg.MaxPerPool > 0 && p.perPool[s.PoolID] >= p.cfg.MaxPerPool {
		// This address pool is saturated. Admit only if the newcomer beats the
		// worst member from the same address pool.
		worst := p.worstFromPool(s.PoolID)
		if worst < 0 {
			return false
		}
		cmp := compare(s, p.entries[worst])
		if cmp > 0 {
			// Not better than the worst member of this address pool.
			return false
		}
		p.removeAt(worst)
	}

	for len(p.entries) >= p.cfg.Capacity {
		worst := p.worst()
		if worst < 0 {
			break
		}
		// Never let an admission evict a better entry.
		if !better(s, p.entries[worst]) {
			return false
		}
		p.removeAt(worst)
	}

	p.insertAt(p.rank(s), s)
	return true
}

// TopN returns up to n highest-scoring entries, best first.
func (p *Pool) TopN(n int) []ScoredIP {
	if n <= 0 {
		return nil
	}

	p.mu.RLock()
	defer p.mu.RUnlock()

	if n > len(p.entries) {
		n = len(p.entries)
	}
	out := make([]ScoredIP, n)
	copy(out, p.entries[:n])
	return out
}

// All returns every entry, best first.
func (p *Pool) All() []ScoredIP {
	p.mu.RLock()
	defer p.mu.RUnlock()

	out := make([]ScoredIP, len(p.entries))
	copy(out, p.entries)
	return out
}

// Get returns the entry for (poolID, ip) if held.
func (p *Pool) Get(poolID PoolID, ip string) (ScoredIP, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()

	pos, ok := p.index[ScoredIP{PoolID: poolID, IP: ip}]
	if !ok {
		return ScoredIP{}, false
	}
	return p.entries[pos], true
}

// Penalize multiplies the score of a held entry by factor, discarding it if the
// result falls below MinimumScore.
//
// Penalize reports whether the entry is still held.
func (p *Pool) Penalize(poolID PoolID, ip string, factor float64) bool {
	p.mu.Lock()

	pos, ok := p.index[ScoredIP{PoolID: poolID, IP: ip}]
	if !ok {
		p.mu.Unlock()
		return false
	}
	next := p.entries[pos]
	next.Score *= factor

	if next.Score < p.cfg.MinimumScore {
		p.removeAt(pos)
		p.mu.Unlock()
		return false
	}

	p.setAt(pos, next)
	p.mu.Unlock()
	return true
}

// --- internals; callers hold p.mu ---

// rank is the insertion position for s in the descending-sorted slice.
func (p *Pool) rank(s ScoredIP) int {
	return sort.Search(len(p.entries), func(i int) bool {
		return compare(p.entries[i], s) >= 0
	})
}

func (p *Pool) insertAt(pos int, s ScoredIP) {
	p.entries = append(p.entries, ScoredIP{})
	copy(p.entries[pos+1:], p.entries[pos:])
	p.entries[pos] = s
	p.reindexFrom(pos)
	p.perPool[s.PoolID]++
}

func (p *Pool) removeAt(pos int) {
	s := p.entries[pos]
	p.entries = append(p.entries[:pos], p.entries[pos+1:]...)
	delete(p.index, identity(s))
	p.reindexFrom(pos)
	if p.perPool[s.PoolID]--; p.perPool[s.PoolID] <= 0 {
		delete(p.perPool, s.PoolID)
	}
}

func (p *Pool) setAt(pos int, s ScoredIP) {
	old := p.entries[pos]

	if old.PoolID != s.PoolID {
		if p.perPool[old.PoolID]--; p.perPool[old.PoolID] <= 0 {
			delete(p.perPool, old.PoolID)
		}
		p.perPool[s.PoolID]++
	}

	// Remove the old entry, then re-insert the new one in sorted position.
	p.entries = append(p.entries[:pos], p.entries[pos+1:]...)
	p.insertAtNoCount(p.rank(s), s)
	p.reindexFrom(0)
}

func (p *Pool) insertAtNoCount(pos int, s ScoredIP) {
	p.entries = append(p.entries, ScoredIP{})
	copy(p.entries[pos+1:], p.entries[pos:])
	p.entries[pos] = s
}

func (p *Pool) reindexFrom(pos int) {
	for i := pos; i < len(p.entries); i++ {
		p.index[identity(p.entries[i])] = i
	}
}

// worst returns the position of the lowest-scoring entry.
func (p *Pool) worst() int {
	if len(p.entries) == 0 {
		return -1
	}
	return len(p.entries) - 1
}

func (p *Pool) worstFromPool(id PoolID) int {
	worst := -1
	for i := len(p.entries) - 1; i >= 0; i-- {
		if p.entries[i].PoolID == id {
			worst = i
			break
		}
	}
	return worst
}

func (p *Pool) remove(s ScoredIP) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if pos, ok := p.index[identity(s)]; ok {
		p.removeAt(pos)
	}
}

// compare orders entries best-first: higher score first.
// Returns a negative number when a ranks before b.
func compare(a, b ScoredIP) int {
	switch {
	case a.Score > b.Score:
		return -1
	case a.Score < b.Score:
		return 1
	default:
		return 0
	}
}

// better reports whether s should displace incumbent.
func better(s, incumbent ScoredIP) bool { return compare(s, incumbent) < 0 }

func identity(s ScoredIP) ScoredIP {
	return ScoredIP{PoolID: s.PoolID, IP: s.IP}
}
