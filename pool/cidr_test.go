package pool

import (
	"net"
	"testing"
)

func TestPoolIDFromCIDR(t *testing.T) {
	cases := []struct {
		cidr string
		want PoolID
	}{
		{"104.16.0.0/12", ipToID("104.16.0.0")},
		{"198.41.128.0/17", ipToID("198.41.128.0")},
		{"131.0.72.0/22", ipToID("131.0.72.0")},
	}

	for _, c := range cases {
		_, ipnet, err := net.ParseCIDR(c.cidr)
		if err != nil {
			t.Fatalf("%s: %v", c.cidr, err)
		}
		if got := PoolIDFromCIDR(ipnet); got != c.want {
			t.Errorf("PoolIDFromCIDR(%s) = %d, want %d", c.cidr, got, c.want)
		}
	}
}

// Two different CIDRs must not collide on an ID.
func TestPoolIDUniqueness(t *testing.T) {
	seen := map[PoolID]string{}
	for _, cidr := range cfCIDRs {
		_, ipnet, err := net.ParseCIDR(cidr)
		if err != nil {
			t.Fatalf("%s: %v", cidr, err)
		}
		id := PoolIDFromCIDR(ipnet)
		if prev, dup := seen[id]; dup {
			t.Errorf("collision: %s and %s both → %d", prev, cidr, id)
		}
		seen[id] = cidr
	}
}

// The ID is the network address, not the first host address.
func TestPoolIDIsNetworkAddress(t *testing.T) {
	_, ipnet, _ := net.ParseCIDR("104.16.0.0/12")
	if got, want := PoolIDFromCIDR(ipnet), ipToID("104.16.0.0"); got != want {
		t.Fatalf("ID = %d, want network address %d", got, want)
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

// Rebuild AddressPools from the CIDR list and check the sampling contract holds
// for every one of them.
func TestAllAddressPoolsSample(t *testing.T) {
	pools := AddressPools()
	if len(pools) == 0 {
		t.Fatal("no address pools")
	}

	seen := map[PoolID]bool{}
	for _, ap := range pools {
		if seen[ap.ID] {
			t.Fatalf("duplicate PoolID %d", ap.ID)
		}
		seen[ap.ID] = true

		ip, ok := SampleFromCIDR(ap.CIDR)
		if !ok {
			t.Fatalf("%s/%d cannot sample", ap.CIDR, ap.ID)
		}
		if !ap.CIDR.Contains(net.ParseIP(ip)) {
			t.Fatalf("%s sampled outside its CIDR", ap.CIDR)
		}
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
