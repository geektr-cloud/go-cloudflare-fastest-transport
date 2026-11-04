package engine

import (
	"context"
	"sync"
	"time"
)

// probeGate lets many probes run at once while a patrol runs alone.
//
// Two primitives, because they answer different questions: a semaphore bounds
// how many probes run concurrently, and a reader/writer lock decides whether
// probes or a patrol own the link. Splitting them matters, because a plain
// mutex would serialise the sweep to one probe at a time — the sweep is a burst
// of measurement that should finish — while a token pool cannot express
// "the patrol owns *all* of it".
//
// Go's RWMutex gives the priority for free: once a writer is waiting, new
// readers queue behind it, so a patrol is never starved by a stream of probes.
// A probe already in flight finishes; the next one waits.
type probeGate struct {
	rw  sync.RWMutex
	sem chan struct{}
}

func newProbeGate(size int) *probeGate {
	if size <= 0 {
		size = 1
	}
	return &probeGate{sem: make(chan struct{}, size)}
}

// acquire takes one probe slot, waiting out a patrol. The returned function
// releases it.
func (g *probeGate) acquire(ctx context.Context) (release func(), ok bool) {
	select {
	case <-ctx.Done():
		return nil, false
	case g.sem <- struct{}{}:
	}

	for {
		if g.rw.TryRLock() {
			return func() {
				g.rw.RUnlock()
				<-g.sem
			}, true
		}
		select {
		case <-ctx.Done():
			<-g.sem
			return nil, false
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// beginPatrol takes exclusive ownership, waiting for probes in flight to finish.
func (g *probeGate) beginPatrol(ctx context.Context) bool {
	for {
		if g.rw.TryLock() {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func (g *probeGate) endPatrol() {
	g.rw.Unlock()
}
