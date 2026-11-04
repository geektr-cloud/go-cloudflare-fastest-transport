package pool

import (
	"net"
	"testing"
)

func TestPoolIDIsTheSlash24(t *testing.T) {
	cases := []struct {
		cidr string
		want PoolID
	}{
		{"104.16.7.200", ipToID("104.16.7.0")},
		{"198.41.200.9", ipToID("198.41.200.0")},
		{"131.0.72.255", ipToID("131.0.72.0")},
	}

	for _, c := range cases {
		if got := PoolIDForIP(c.cidr); got != c.want {
			t.Errorf("PoolIDForIP(%s) = %d, want %d", c.cidr, got, c.want)
		}
	}
}

// The /24 is the identity, so two addresses in the same /24 share one and two
// in adjacent /24s do not.
func TestPoolIDGroupsBySlash24(t *testing.T) {
	if PoolIDForIP("104.16.7.1") != PoolIDForIP("104.16.7.254") {
		t.Fatal("addresses in one /24 got different ids")
	}
	if PoolIDForIP("104.16.7.1") == PoolIDForIP("104.16.8.1") {
		t.Fatal("adjacent /24s collided")
	}
}

func ipToID(s string) PoolID {
	ip := net.ParseIP(s).To4()
	return PoolID(uint32(ip[0])<<24 | uint32(ip[1])<<16 | uint32(ip[2])<<8 | uint32(ip[3]))
}

func TestSampleFromCIDR(t *testing.T) {
	_, ipnet, _ := net.ParseCIDR("104.16.0.0/12")

	seen := map[string]bool{}
	for i := 0; i < 50; i++ {
		ip, ok := SampleFromCIDR(ipnet)
		if !ok {
			t.Fatal("SampleFromCIDR discarded a valid CIDR")
		}
		if !ipnet.Contains(net.ParseIP(ip)) {
			t.Fatalf("sampled %s outside %s", ip, ipnet)
		}
		parsed := net.ParseIP(ip).To4()
		if isNetworkOrBroadcast(parsed, ipnet) {
			t.Fatalf("sampled network/broadcast address %s", ip)
		}
		seen[ip] = true
	}
	if len(seen) < 10 {
		t.Fatalf("sampling is not random: %d distinct in 50 draws", len(seen))
	}
}

func TestSampleFromCIDRSmall(t *testing.T) {
	_, ipnet, _ := net.ParseCIDR("203.0.113.4/30") // 4 addresses: .4 net, .7 bcast
	for i := 0; i < 20; i++ {
		ip, ok := SampleFromCIDR(ipnet)
		if !ok {
			t.Fatal("discarded a /30")
		}
		host := net.ParseIP(ip).To4()[3]
		if host != 5 && host != 6 {
			t.Fatalf("sampled %s inside /30; only .5 and .6 are usable", ip)
		}
	}
}

func TestSampleFromCIDRTooSmall(t *testing.T) {
	for _, cidr := range []string{"203.0.113.4/31", "203.0.113.4/32"} {
		_, ipnet, _ := net.ParseCIDR(cidr)
		if _, ok := SampleFromCIDR(ipnet); ok {
			t.Errorf("%s has no usable host address", cidr)
		}
	}
}

// Every measured block must be sampleable, and expanding it to /24s must
// reproduce exactly the blocks the traversal will walk.
func TestAllAddressBlocksSample(t *testing.T) {
	blocks := AddressBlocks()
	if len(blocks) == 0 {
		t.Fatal("no address blocks")
	}

	expanded := 0
	for _, b := range blocks {
		ip, ok := SampleFromCIDR(b.CIDR)
		if !ok {
			t.Fatalf("%s cannot sample", b.CIDR)
		}
		if !b.CIDR.Contains(net.ParseIP(ip)) {
			t.Fatalf("%s sampled outside its CIDR", b.CIDR)
		}

		ones, _ := b.CIDR.Mask.Size()
		expanded += 1 << (24 - ones)
	}

	if got := len(Blocks24()); got != expanded {
		t.Fatalf("Blocks24() = %d, want %d", got, expanded)
	}
}

func TestIsNetworkOrBroadcast(t *testing.T) {
	_, ipnet, _ := net.ParseCIDR("104.16.0.0/12")
	if !isNetworkOrBroadcast(net.ParseIP("104.16.0.0").To4(), ipnet) {
		t.Error("network address not detected")
	}
	if !isNetworkOrBroadcast(net.ParseIP("104.31.255.255").To4(), ipnet) {
		t.Error("broadcast address not detected")
	}
	if isNetworkOrBroadcast(net.ParseIP("104.20.1.1").To4(), ipnet) {
		t.Error("ordinary host flagged as reserved")
	}
}

func BenchmarkSampleFromCIDR(b *testing.B) {
	_, ipnet, _ := net.ParseCIDR("104.16.0.0/12")
	for i := 0; i < b.N; i++ {
		SampleFromCIDR(ipnet)
	}
}

func TestPoolIDForIPIsTheSlash24(t *testing.T) {
	if got, want := PoolIDForIP("104.16.0.1"), ipToID("104.16.0.0"); got != want {
		t.Errorf("PoolIDForIP(104.16.0.1) = %d, want %d", got, want)
	}
	if got, want := PoolIDForIP("104.24.3.9"), ipToID("104.24.3.0"); got != want {
		t.Errorf("PoolIDForIP(104.24.3.9) = %d, want %d", got, want)
	}

	// Outside every measured block the /24 is still the identity: an address
	// that arrived from DNS is not a special case.
	if got, want := PoolIDForIP("192.0.2.7"), ipToID("192.0.2.0"); got != want {
		t.Errorf("PoolIDForIP(192.0.2.7) = %d, want %d", got, want)
	}

	// Garbage cannot produce an id at all.
	if got := PoolIDForIP("not-an-ip"); got != 0 {
		t.Errorf("PoolIDForIP(garbage) = %d, want 0", got)
	}
}

// The published ranges must not overlap, or an address could be attributed to a
// pool it was not sampled from.
func TestMeasuredBlocksDoNotOverlap(t *testing.T) {
	blocks := AddressBlocks()
	for i := 0; i < len(blocks); i++ {
		for j := i + 1; j < len(blocks); j++ {
			if blocks[i].CIDR.Contains(blocks[j].CIDR.IP) || blocks[j].CIDR.Contains(blocks[i].CIDR.IP) {
				t.Errorf("%s and %s overlap", blocks[i].CIDR, blocks[j].CIDR)
			}
		}
	}
}

func mustCIDR(t *testing.T, cidr string) *net.IPNet {
	t.Helper()
	_, ipnet, err := net.ParseCIDR(cidr)
	if err != nil {
		t.Fatalf("%s: %v", cidr, err)
	}
	return ipnet
}
