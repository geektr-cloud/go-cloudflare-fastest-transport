package main

import (
	"net"
	"testing"
)

func mustCIDR(t *testing.T, s string) *net.IPNet {
	t.Helper()
	_, n, err := net.ParseCIDR(s)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// A published range expands to one block per /24 it contains.
func TestBlocks24(t *testing.T) {
	cases := []struct {
		cidr string
		want int
	}{
		{"103.21.244.0/22", 4},
		{"104.16.0.0/13", 2048},
		{"131.0.72.0/22", 4},
		{"172.64.0.0/14", 1024},
	}
	for _, c := range cases {
		got, err := blocks24(mustCIDR(t, c.cidr))
		if err != nil {
			t.Fatalf("%s: %v", c.cidr, err)
		}
		if len(got) != c.want {
			t.Errorf("%s → %d blocks, want %d", c.cidr, len(got), c.want)
		}
	}

	// The first block of a range is the range itself, and blocks step by /24.
	got, _ := blocks24(mustCIDR(t, "103.21.244.0/22"))
	if ipToUint32(uint32ToIP(got[0])) != ipToUint32(net.IPv4(103, 21, 244, 0)) {
		t.Errorf("first block = %s", uint32ToIP(got[0]))
	}
	if got[1]-got[0] != 1<<8 {
		t.Errorf("block step = %d, want 256", got[1]-got[0])
	}
}

// Merging must cover exactly the passing blocks, never a wider claim.
func TestMergeBlocks(t *testing.T) {
	b := func(a, c, d, e byte) uint32 {
		return uint32(a)<<24 | uint32(c)<<16 | uint32(d)<<8 | uint32(e)
	}
	cases := []struct {
		name string
		in   []uint32
		want []string
	}{
		{
			name: "pair merges to /23",
			in:   []uint32{b(104, 16, 0, 0), b(104, 16, 1, 0)},
			want: []string{"104.16.0.0/23"},
		},
		{
			name: "four merge to /22",
			in:   []uint32{b(104, 16, 0, 0), b(104, 16, 1, 0), b(104, 16, 2, 0), b(104, 16, 3, 0)},
			want: []string{"104.16.0.0/22"},
		},
		{
			name: "odd pair does not merge",
			in:   []uint32{b(104, 16, 1, 0), b(104, 16, 2, 0)},
			want: []string{"104.16.1.0/24", "104.16.2.0/24"},
		},
		{
			name: "a hole stops the merge",
			in:   []uint32{b(104, 16, 0, 0), b(104, 16, 1, 0), b(104, 16, 3, 0)},
			want: []string{"104.16.0.0/23", "104.16.3.0/24"},
		},
		{
			name: "empty",
			in:   nil,
			want: nil,
		},
	}

	for _, c := range cases {
		got := mergeBlocks(c.in)
		gotStr := make([]string, len(got))
		for i, n := range got {
			gotStr[i] = n.String()
		}
		if len(gotStr) != len(c.want) {
			t.Errorf("%s: got %v, want %v", c.name, gotStr, c.want)
			continue
		}
		for i := range c.want {
			if gotStr[i] != c.want[i] {
				t.Errorf("%s: got %v, want %v", c.name, gotStr, c.want)
				break
			}
		}
	}
}

// The merge is a pure function of the block set: feeding it back through
// expansion must reproduce exactly the same blocks.
func TestMergeRoundTrip(t *testing.T) {
	in := map[uint32]bool{}
	for _, c := range []string{"104.16.0.0/16", "104.17.0.0/24", "172.64.0.0/18"} {
		bases, err := blocks24(mustCIDR(t, c))
		if err != nil {
			t.Fatal(err)
		}
		for _, b := range bases {
			in[b] = true
		}
	}

	list := make([]uint32, 0, len(in))
	for b := range in {
		list = append(list, b)
	}

	var back []uint32
	for _, n := range mergeBlocks(list) {
		bases, err := blocks24(n)
		if err != nil {
			t.Fatal(err)
		}
		back = append(back, bases...)
	}

	if len(back) != len(in) {
		t.Fatalf("round trip produced %d blocks, want %d", len(back), len(in))
	}
	for _, b := range back {
		if !in[b] {
			t.Fatalf("round trip invented block %s", uint32ToIP(b))
		}
	}
}
