package pool

import (
	"fmt"
	"net"
	"testing"
)

func blocksOf(t *testing.T, cidrs ...string) []uint32 {
	t.Helper()
	var out []uint32
	for _, c := range cidrs {
		_, ipnet, err := net.ParseCIDR(c)
		if err != nil {
			t.Fatal(err)
		}
		base := ipnet.IP.To4()
		ones, _ := ipnet.Mask.Size()
		n := uint32(1) << (24 - ones)
		for i := uint32(0); i < n; i++ {
			out = append(out, toUint32(base)+i<<8)
		}
	}
	return out
}

// A cycle must visit every (block, offset) pair exactly once. This is the whole
// contract: nothing repeated means no wasted probes, nothing skipped means the
// promise that a long-running relay eventually tries every address holds.
func TestTraversalCoversEveryAddressOnce(t *testing.T) {
	blocks := blocksOf(t, "104.16.0.0/23", "131.0.72.0/22") // 2 + 4 = 6
	tr := NewTraversalFromBlocks(blocks, 42)

	if want := 6 * offsetCount; tr.Len() != want {
		t.Fatalf("Len() = %d, want %d", tr.Len(), want)
	}

	seen := make(map[string]struct{}, tr.Len())
	perBlock := make(map[PoolID]int, len(blocks))

	for i := 0; i < tr.Len(); i++ {
		id, ip, ok := tr.Next()
		if !ok {
			t.Fatalf("traversal ended after %d of %d", i, tr.Len())
		}
		if _, dup := seen[ip]; dup {
			t.Fatalf("%s produced twice (at position %d)", ip, i)
		}
		seen[ip] = struct{}{}
		perBlock[id]++

		if got := PoolIDForIP(ip); got != id {
			t.Fatalf("%s reported %d but belongs to %d", ip, id, got)
		}
	}

	if len(seen) != tr.Len() {
		t.Fatalf("visited %d addresses, want %d", len(seen), tr.Len())
	}
	for _, b := range blocks {
		if got := perBlock[PoolID(b)]; got != offsetCount {
			t.Fatalf("block %d visited %d times, want %d", b, got, offsetCount)
		}
	}
}

// .0/.1 and .254/.255 are never probed.
func TestTraversalSkipsReservedHosts(t *testing.T) {
	tr := NewTraversalFromBlocks(blocksOf(t, "104.16.0.0/24"), 7)
	for i := 0; i < tr.Len(); i++ {
		_, ip, _ := tr.Next()
		host := net.ParseIP(ip).To4()[3]
		if host < 2 || host > 253 {
			t.Fatalf("visited reserved host %s", ip)
		}
	}
}

// The second cycle repeats the first: the traversal is a cycle, not a stream.
func TestTraversalCycles(t *testing.T) {
	tr := NewTraversalFromBlocks(blocksOf(t, "104.16.0.0/22"), 99)

	first := make([]string, 0, tr.Len())
	for i := 0; i < tr.Len(); i++ {
		_, ip, _ := tr.Next()
		first = append(first, ip)
	}
	for i, want := range first {
		_, got, _ := tr.Next()
		if got != want {
			t.Fatalf("second cycle diverged at %d: %s vs %s", i, got, want)
		}
	}
}

// A multiplier that shares a factor with the modulus would silently skip
// blocks; coprime() must prevent that even for tiny lists, where the odds of
// drawing a bad value are high.
func TestTraversalHandlesTinyBlockLists(t *testing.T) {
	for _, n := range []int{1, 2, 3, 4, 5, 7, 9} {
		blocks := make([]uint32, n)
		for i := range blocks {
			blocks[i] = uint32(0x0a000000 + i<<8) // 10.0.i.0
		}
		for seed := uint64(1); seed <= 20; seed++ {
			tr := NewTraversalFromBlocks(blocks, seed)
			seen := map[PoolID]bool{}
			for i := 0; i < offsetCount; i++ {
				id, _, ok := tr.Next()
				if !ok {
					t.Fatalf("n=%d seed=%d: ended early", n, seed)
				}
				seen[id] = true
			}
			if len(seen) != n {
				t.Fatalf("n=%d seed=%d: visited %d blocks in one round, want %d", n, seed, len(seen), n)
			}
		}
	}
}

// Different seeds must not produce the same order, or restarts would always
// explore the same prefix.
func TestTraversalOrderVariesWithSeed(t *testing.T) {
	blocks := blocksOf(t, "104.16.0.0/12")

	sample := func(seed uint64) string {
		tr := NewTraversalFromBlocks(blocks, seed)
		out := ""
		for i := 0; i < 5; i++ {
			_, ip, _ := tr.Next()
			out += ip + " "
		}
		return out
	}

	distinct := map[string]bool{}
	for seed := uint64(1); seed <= 8; seed++ {
		distinct[sample(seed)] = true
	}
	if len(distinct) < 6 {
		t.Fatalf("only %d distinct orders from 8 seeds", len(distinct))
	}
}

func TestTraversalEmptyList(t *testing.T) {
	tr := NewTraversalFromBlocks(nil, 1)
	if tr.Len() != 0 {
		t.Fatalf("Len() = %d", tr.Len())
	}
	if _, _, ok := tr.Next(); ok {
		t.Fatal("empty traversal produced an address")
	}
}

func TestCoprime(t *testing.T) {
	for _, m := range []uint32{2, 3, 4, 5, 6, 7, 252} {
		for start := uint32(0); start < 40; start++ {
			a := coprime(start, m)
			if a == 0 {
				t.Fatalf("coprime(%d,%d) = 0", start, m)
			}
			if g := gcd(a, m); g != 1 {
				t.Fatalf("coprime(%d,%d) = %d, gcd = %d", start, m, a, g)
			}
			if a >= m && m > 2 {
				t.Fatalf("coprime(%d,%d) = %d, outside [1,%d)", start, m, a, m)
			}
		}
	}
}

// The whole point of depending on both counters: consecutive probes must not
// share a last octet, or an early stop would sample one octet's behaviour
// across every block.
func TestTraversalVariesOffsetBetweenProbes(t *testing.T) {
	tr := NewTraversalFromBlocks(blocksOf(t, "104.16.0.0/12", "172.64.0.0/14"), 5)

	run, longest := 1, 1
	_, prev, _ := tr.Next()
	prevHost := net.ParseIP(prev).To4()[3]

	for i := 1; i < 200; i++ {
		_, ip, _ := tr.Next()
		host := net.ParseIP(ip).To4()[3]
		if host == prevHost {
			run++
			if run > longest {
				longest = run
			}
		} else {
			run = 1
		}
		prevHost = host
	}

	if longest > 4 {
		t.Fatalf("%d consecutive probes shared a last octet", longest)
	}
	if testing.Verbose() {
		fmt.Printf("longest run of equal offsets: %d\n", longest)
	}
}
