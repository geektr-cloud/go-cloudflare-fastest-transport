package pool

import (
	"math/rand/v2"
	"net"
)

// cfCIDRs is the set of Cloudflare blocks that actually serve a customer zone,
// not the set Cloudflare publishes.
//
// Measured with cmd/cf-ranges from an independent vantage point: every /24 of
// the published ips-v4 was sampled once, first with a TCP handshake on :443 and
// then with a GET of the mirror's own URL, and only blocks answering 200 were
// kept; the survivors are condensed into the shortest list covering them.
// The result is 2334 /24 blocks out of 5956 published, in 65 CIDRs.
//
// The published list is not usable as-is. Several large blocks answer 403 or
// nothing at all for a customer zone — 198.41.128.0/17 and 108.162.192.0/18
// answer 403 from three independent vantage points, 162.158.0.0/16 and
// 172.68.0.0/14 do not answer at all. An address that refuses the zone is worse
// than one that is merely slow: it is measured as "alive" and then rejects real
// requests (ADR-0016, ADR-0017).
//
// This is a measurement, not a fact: re-run cmd/cf-ranges when Cloudflare
// changes its list, when a new vantage point is added, or when blocks start or
// stop answering. "Dead from here" is not "dead".
var cfCIDRs = []string{
	"103.31.4.0/24",
	"104.16.0.0/14",
	"104.20.0.0/18",
	"104.21.0.0/17",
	"104.21.192.0/19",
	"104.21.224.0/20",
	"104.24.0.0/18",
	"104.24.64.0/19",
	"104.24.128.0/17",
	"104.25.0.0/16",
	"104.26.0.0/20",
	"104.27.0.0/17",
	"104.27.192.0/20",
	"141.101.113.0/24",
	"141.101.114.0/23",
	"141.101.120.0/22",
	"162.159.81.0/24",
	"162.159.82.0/24",
	"162.159.84.0/24",
	"162.159.90.0/23",
	"162.159.92.0/22",
	"162.159.128.0/21",
	"162.159.136.0/22",
	"162.159.140.0/23",
	"162.159.143.0/24",
	"162.159.144.0/20",
	"162.159.160.0/24",
	"162.159.192.0/22",
	"162.159.196.0/24",
	"162.159.199.0/24",
	"162.159.207.0/24",
	"162.159.224.0/24",
	"162.159.228.0/22",
	"162.159.232.0/22",
	"162.159.236.0/23",
	"162.159.240.0/20",
	"172.64.66.0/23",
	"172.64.68.0/23",
	"172.64.72.0/24",
	"172.64.74.0/23",
	"172.64.76.0/22",
	"172.64.80.0/20",
	"172.64.100.0/24",
	"172.64.144.0/20",
	"172.64.176.0/24",
	"172.64.184.0/22",
	"172.64.188.0/23",
	"172.64.190.0/24",
	"172.64.229.0/24",
	"172.64.230.0/23",
	"172.64.232.0/22",
	"172.66.0.0/23",
	"172.66.3.0/24",
	"172.66.40.0/21",
	"172.66.128.0/19",
	"172.66.160.0/20",
	"172.66.176.0/23",
	"172.66.192.0/20",
	"172.66.208.0/21",
	"172.66.216.0/23",
	"172.67.64.0/18",
	"172.67.128.0/17",
	"173.245.49.0/24",
	"188.114.96.0/22",
	"190.93.244.0/22",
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
