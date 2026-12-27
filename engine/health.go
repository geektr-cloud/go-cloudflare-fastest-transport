package engine

import (
	"net/netip"
	"sort"
	"sync"
	"time"

	"github.com/geektr-cloud/go-cloudflare-fastest-transport/pool"
)

// Edge identifies a selected address without exposing pool internals.
type Edge struct {
	PoolID pool.PoolID
	IP     string
}

// EdgeState is a read-only snapshot of an edge's quarantine state.
// QuarantineUntil may be in the past: expiry permits a later successful probe
// to recover the edge, but does not recover it by itself.
type EdgeState struct {
	Edge
	QuarantineUntil time.Time
}

type healthKey struct {
	poolID pool.PoolID
	ip     string
}

type healthRecord struct {
	failures        []time.Time
	quarantineUntil time.Time
}

// edgeHealth owns body-failure history and quarantine. It deliberately lives
// outside pool.Pool: time and failure policy belong to the engine, while pools
// remain score-only data structures.
type edgeHealth struct {
	mu        sync.Mutex
	now       func() time.Time
	window    time.Duration
	threshold int
	duration  time.Duration
	maximum   int
	records   map[healthKey]*healthRecord
}

func newEdgeHealth(cfg Config) *edgeHealth {
	capacity := cfg.Latency.Capacity + cfg.Speed.Capacity
	maximum := 2 * capacity
	if maximum < 16 {
		maximum = 16
	}
	if maximum < capacity {
		// Integer overflow only makes the configured pool capacities the bound.
		maximum = capacity
	}
	return &edgeHealth{
		now:       cfg.Now,
		window:    cfg.FailureWindow,
		threshold: cfg.FailureThreshold,
		duration:  cfg.Quarantine,
		maximum:   maximum,
		records:   make(map[healthKey]*healthRecord),
	}
}

func (h *edgeHealth) enabled() bool {
	return h.window > 0 && h.threshold > 0 && h.duration > 0
}

func keyFor(entry pool.ScoredIP) healthKey {
	return healthKey{poolID: entry.PoolID, ip: entry.IP}
}

// recordFailure adds one non-cancellation body failure. held identifies entries
// still present in one of the engine's pools and is used only for state cleanup.
func (h *edgeHealth) recordFailure(key healthKey, held func(healthKey) bool) {
	if !h.enabled() {
		return
	}

	now := h.now()
	h.mu.Lock()
	defer h.mu.Unlock()
	h.pruneLocked(now, held)

	record := h.records[key]
	if record == nil {
		if len(h.records) >= h.maximum {
			// Never evict a live quarantine to make room for a new observation.
			// The ordinary score penalty still applies when this bound is hit.
			return
		}
		capacity := 4
		if capacity > h.threshold {
			capacity = h.threshold
		}
		record = &healthRecord{failures: make([]time.Time, 0, capacity)}
		h.records[key] = record
	}

	if !record.quarantineUntil.IsZero() {
		// An in-flight body can fail after quarantine began. It neither extends
		// nor shortens the original quarantine.
		return
	}

	kept := record.failures[:0]
	for _, failedAt := range record.failures {
		if now.Before(failedAt.Add(h.window)) {
			kept = append(kept, failedAt)
		}
	}
	record.failures = append(kept, now)
	if len(record.failures) >= h.threshold {
		record.quarantineUntil = now.Add(h.duration)
		record.failures = nil
	}
}

// probeSucceeded releases an expired quarantine after a pool-accepted probe.
// An accepted probe before expiry may update the pool score, but deliberately
// leaves the quarantine untouched.
func (h *edgeHealth) probeSucceeded(key healthKey) {
	if !h.enabled() {
		return
	}

	now := h.now()
	h.mu.Lock()
	defer h.mu.Unlock()

	record := h.records[key]
	if record == nil || record.quarantineUntil.IsZero() || now.Before(record.quarantineUntil) {
		return
	}
	delete(h.records, key)
}

func (h *edgeHealth) quarantined(key healthKey) bool {
	if !h.enabled() {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	record := h.records[key]
	return record != nil && !record.quarantineUntil.IsZero()
}

func (h *edgeHealth) prune(held func(healthKey) bool) {
	if !h.enabled() {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.pruneLocked(h.now(), held)
}

// pruneLocked drops expired observations and expired quarantines for entries
// no pool holds any longer. An expired quarantine on a held entry is retained:
// only a successful probe may release it.
func (h *edgeHealth) pruneLocked(now time.Time, held func(healthKey) bool) {
	for key, record := range h.records {
		isHeld := held != nil && held(key)
		if !record.quarantineUntil.IsZero() {
			if !isHeld && !now.Before(record.quarantineUntil) {
				delete(h.records, key)
			}
			continue
		}

		kept := record.failures[:0]
		for _, failedAt := range record.failures {
			if now.Before(failedAt.Add(h.window)) {
				kept = append(kept, failedAt)
			}
		}
		record.failures = kept
		if len(kept) == 0 || !isHeld {
			delete(h.records, key)
		}
	}
}

func (h *edgeHealth) snapshot(held func(healthKey) bool) []EdgeState {
	if !h.enabled() {
		return []EdgeState{}
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	h.pruneLocked(h.now(), held)

	states := make([]EdgeState, 0, len(h.records))
	for key, record := range h.records {
		if record.quarantineUntil.IsZero() {
			continue
		}
		states = append(states, EdgeState{
			Edge:            Edge{PoolID: key.poolID, IP: key.ip},
			QuarantineUntil: record.quarantineUntil,
		})
	}
	sort.Slice(states, func(i, j int) bool {
		if states[i].PoolID != states[j].PoolID {
			return states[i].PoolID < states[j].PoolID
		}
		return states[i].IP < states[j].IP
	})
	return states
}

// ReportBodyFailure records a definite response-body failure that occurred
// outside observedBody, such as an outer watchdog detecting insufficient
// progress after a successful Read. Invalid or empty IPs, edges held by neither
// transport pool, and reports behind a closed network gate are ignored.
//
// Edge does not identify a transport pool. If both pools hold the identity,
// both scores are penalized while quarantine history records one failure.
// Callers must not report a failure already observed by observedBody; doing so
// counts that failure twice.
func (e *Engine) ReportBodyFailure(edge Edge) {
	if _, err := netip.ParseAddr(edge.IP); err != nil {
		return
	}
	key := healthKey{poolID: edge.PoolID, ip: edge.IP}
	if !e.edgeHeld(key) {
		return
	}
	e.bodyFailed(key, e.latency, e.speed)
}

// QuarantinedEdges returns value snapshots of every quarantined edge, including
// expired quarantines still waiting for a successful probe.
func (e *Engine) QuarantinedEdges() []EdgeState {
	return e.health.snapshot(e.edgeHeld)
}

// IsQuarantined reports whether edge is excluded from transport selection.
func (e *Engine) IsQuarantined(edge Edge) bool {
	return e.health.quarantined(healthKey{poolID: edge.PoolID, ip: edge.IP})
}

func (e *Engine) edgeHeld(key healthKey) bool {
	if _, ok := e.latency.Get(key.poolID, key.ip); ok {
		return true
	}
	_, ok := e.speed.Get(key.poolID, key.ip)
	return ok
}
