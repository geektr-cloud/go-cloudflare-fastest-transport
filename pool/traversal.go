package pool

import (
	"fmt"
	"math/rand/v2"
)

// offsetCount is how many host addresses inside a /24 the traversal visits.
//
// .0 and .255 are the network and broadcast addresses and .1 and .254 are
// skipped as well: .1 is conventionally a gateway and both ends of the range are
// the most likely to be special-cased by a network. That leaves .2 . .253.
const offsetCount = 252

// Traversal yields every (block, host) pair exactly once per cycle, in a
// pseudo-random order, repeating nothing and skipping nothing.
//
// The order comes from two affine maps over the counter pair:
//
//	block  = blocks[perm(len(blocks), pindex)]
//	offset = perm(offsetCount, poffset + pindex)
//
// perm(m, x) = (a*x + b) mod m is a bijection whenever gcd(a, m) == 1, so for a
// fixed poffset the block map visits every block once, and for a fixed block
// the offset map takes offsetCount consecutive arguments as poffset advances —
// a bijection of 0..offsetCount-1. The pair therefore covers exactly
// offsetCount x len(blocks) distinct addresses per cycle.
//
// This is why the offset depends on *both* counters: if it depended only on
// poffset, every block in one round would be probed at the same last octet, and
// an early stop would build a pool from a single octet's worth of behaviour.
//
// Nothing is persisted. A restart begins a new cycle, and the parameters are
// random per process, so the new cycle visits a different order — which is a
// feature for a component that may run for a single scan on a handful of
// blocks.
type Traversal struct {
	blocks []uint32 // /24 network addresses, as integers

	// Affine parameters. a must be coprime with the corresponding modulus;
	// b is arbitrary.
	a1, b1 uint32
	a2, b2 uint32

	poffset int // 0 .. offsetCount-1
	pindex  int // 1 .. len(blocks)
}

// NewTraversal builds a traversal over the package's measured block list.
func NewTraversal(seed uint64) *Traversal {
	return NewTraversalFromBlocks(Blocks24(), seed)
}

// NewTraversalFromBlocks builds a traversal over an arbitrary set of /24
// network addresses. This is what makes the component reusable: the same
// traversal serves Cloudflare's published ranges, a handful of Singaporean
// subnets, or a mirror's own address list.
func NewTraversalFromBlocks(blocks []uint32, seed uint64) *Traversal {
	n := uint32(len(blocks))
	if n == 0 {
		return &Traversal{}
	}

	r := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))

	return &Traversal{
		blocks: append([]uint32(nil), blocks...),
		a1:     coprime(r.Uint32(), n),
		b1:     r.Uint32() % n,
		a2:     coprime(r.Uint32(), offsetCount),
		b2:     r.Uint32() % offsetCount,
		pindex: 1,
	}
}

// Next returns the next address and the /24 it belongs to.
func (t *Traversal) Next() (PoolID, string, bool) {
	n := uint32(len(t.blocks))
	if n == 0 {
		return 0, "", false
	}

	base := t.blocks[affine(n, uint32(t.pindex), t.a1, t.b1)]
	off := affine(offsetCount, uint32(t.poffset+t.pindex), t.a2, t.b2)

	ip := fmt.Sprintf("%d.%d.%d.%d",
		byte(base>>24), byte(base>>16), byte(base>>8), byte(off+2))

	t.pindex++
	if t.pindex > int(n) {
		t.pindex = 1
		t.poffset = (t.poffset + 1) % offsetCount
	}

	return PoolID(base), ip, true
}

// Len is how many addresses one full cycle covers.
func (t *Traversal) Len() int { return len(t.blocks) * offsetCount }

// Blocks is how many /24 blocks the traversal walks.
func (t *Traversal) Blocks() int { return len(t.blocks) }

// affine is the permutation x ↦ (a·x + b) mod m.
func affine(m, x, a, b uint32) uint32 {
	if m == 0 {
		return 0
	}
	return (a*x + b) % m
}

// coprime returns a value in [2, m) that is coprime with m, derived from start.
//
// A random multiplier is not automatically a bijection: with m = 2334 the odds
// of sharing a factor are small, but a caller may hand this traversal three
// blocks, and then a multiplier that happens to divide m silently skips blocks.
// The loop always terminates because 1 is coprime with everything, and the
// stride of 1 still finds an odd value for even m.
func coprime(start, m uint32) uint32 {
	if m <= 2 {
		return 1
	}

	a := start % m
	if a < 2 {
		a = 2
	}
	for gcd(a, m) != 1 {
		a++
		if a >= m {
			a = 2
		}
	}
	return a
}

func gcd(a, b uint32) uint32 {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}
