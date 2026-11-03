package pool

import (
	"math/rand/v2"
	"net"
)

// Cloudflare's published IPv4 ranges.
//
// These must not overlap. An earlier draft collapsed 104.16.0.0/13 +
// 104.24.0.0/14 into a single /12 and added a /16 inside the /14, which made one
// address belong to several pools at once: sampled from one, attributed to
// another. PoolIDForIP prefers the longest prefix as a guard, but the list
// itself should not need the guard.
var cfCIDRs = []string{
	"173.245.48.0/20",
	"103.21.244.0/22",
	"103.22.200.0/22",
	"103.31.4.0/22",
	"141.101.64.0/18",
	"108.162.192.0/18",
	"190.93.240.0/20",
	"188.114.96.0/20",
	"197.234.240.0/22",
	"198.41.128.0/17",
	"162.158.0.0/15",
	"104.16.0.0/13",
	"104.24.0.0/14",
	// Published as 172.64.0.0/13, but the upper half (172.68.0.0/14) serves
	// nothing for customer zones: 85 probes across two vantage points, zero
	// responses, while 172.64.0.0/14 answers at 20-36%. The pre-rewrite manager
	// enumerated 172.64.0.0/17 … 172.67.0.0/16 instead of the /13 and was right
	// to — this is the same coverage, expressed as one block.
	"172.64.0.0/14",
	"131.0.72.0/22",
}

// AddressPool is one Cloudflare CIDR range, identified by its network address.
type AddressPool struct {
	ID   PoolID
	CIDR *net.IPNet
}

// AddressPools returns the CF address pools, in a stable order.
func AddressPools() []AddressPool {
	out := make([]AddressPool, 0, len(cfCIDRs))
	for _, cidr := range cfCIDRs {
		_, ipnet, err := net.ParseCIDR(cidr)
		if err != nil {
			continue
		}
		out = append(out, AddressPool{ID: PoolIDFromCIDR(ipnet), CIDR: ipnet})
	}
	return out
}

// PoolIDFromCIDR returns the identifier for an address pool: the integer form
// of the network address.
func PoolIDFromCIDR(ipnet *net.IPNet) PoolID {
	ip := ipnet.IP.To4()
	if ip == nil {
		return 0
	}
	return PoolID(uint32(ip[0])<<24 | uint32(ip[1])<<16 | uint32(ip[2])<<8 | uint32(ip[3]))
}

// SampleFromCIDR draws one usable IP at random from ipnet.
//
// Network and broadcast addresses are excluded: on Cloudflare's anycast ranges
// they are not answerable endpoints, and probing them only manufactures
// failures. A block with no usable host address (/31, /32) reports false.
func SampleFromCIDR(ipnet *net.IPNet) (string, bool) {
	base := ipnet.IP.To4()
	if base == nil {
		return "", false
	}

	ones, bits := ipnet.Mask.Size()
	hostBits := bits - ones
	if hostBits <= 1 {
		return "", false
	}

	// host = 1 .. 2^hostBits-2 (network and broadcast excluded)
	n := uint64(1)<<hostBits - 2
	host := uint64(1) + rand.Uint64N(n)

	// Network address as a uint32, then add the host offset.
	net32 := uint32(base[0])<<24 | uint32(base[1])<<16 | uint32(base[2])<<8 | uint32(base[3])
	n32 := net32 + uint32(host)

	return net.IPv4(
		byte(n32>>24), byte(n32>>16), byte(n32>>8), byte(n32),
	).String(), true
}

// isNetworkOrBroadcast reports whether ip is the all-zeros or all-ones host
// within ipnet.
func isNetworkOrBroadcast(ip net.IP, ipnet *net.IPNet) bool {
	ip4 := ip.To4()
	base := ipnet.IP.To4()
	if ip4 == nil || base == nil || !ipnet.Contains(ip) {
		return true
	}

	ones, bits := ipnet.Mask.Size()
	if bits != 32 {
		return true
	}
	hostBits := bits - ones
	if hostBits >= 32 {
		return false
	}

	// Compare the host portion against 0 (network) and its complement (broadcast).
	hostMask := uint32(1)<<hostBits - 1
	ipHost := toUint32(ip4) & hostMask
	return ipHost == 0 || ipHost == hostMask
}

func toUint32(ip net.IP) uint32 {
	return uint32(ip[0])<<24 | uint32(ip[1])<<16 | uint32(ip[2])<<8 | uint32(ip[3])
}

// PoolIDFromIP returns the PoolID for an IP that is not necessarily inside a
// published range.
//
// The integer form of the address is used, which is exactly what
// PoolIDFromCIDR returns for a /32. That keeps PoolID unique per IP, so an
// address that arrived from DNS (rather than from a range sample) still gets a
// stable identity and its own MaxPerPool budget instead of all sharing one.
func PoolIDFromIP(ip net.IP) PoolID {
	ip4 := ip.To4()
	if ip4 == nil {
		return 0
	}
	return PoolID(uint32(ip4[0])<<24 | uint32(ip4[1])<<16 | uint32(ip4[2])<<8 | uint32(ip4[3]))
}

// PoolIDForIP maps a textual IP onto the address pool that contains it, falling
// back to the IP's own value when no published range covers it.
//
// The longest matching prefix wins, so a nested range cannot shadow the pool an
// address was actually sampled from.
func PoolIDForIP(ip string) PoolID {
	parsed := net.ParseIP(ip).To4()
	if parsed == nil {
		return 0
	}

	best := PoolID(0)
	bestOnes := -1
	for _, ap := range AddressPools() {
		if !ap.CIDR.Contains(parsed) {
			continue
		}
		ones, _ := ap.CIDR.Mask.Size()
		if ones > bestOnes {
			best, bestOnes = ap.ID, ones
		}
	}
	if bestOnes >= 0 {
		return best
	}
	return PoolIDFromIP(parsed)
}
