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

// AddressBlock is one measured CIDR range. It is the shape of the candidate
// space, not the unit a Pool is keyed by — that is the /24.
type AddressBlock struct {
	CIDR *net.IPNet
}

// AddressBlocks returns the measured ranges, in a stable order.
func AddressBlocks() []AddressBlock {
	out := make([]AddressBlock, 0, len(cfCIDRs))
	for _, cidr := range cfCIDRs {
		_, ipnet, err := net.ParseCIDR(cidr)
		if err != nil {
			continue
		}
		out = append(out, AddressBlock{CIDR: ipnet})
	}
	return out
}

// Blocks24 expands the measured ranges into the /24 network addresses they
// cover. This is the list the traversal walks.
func Blocks24() []uint32 {
	var out []uint32
	for _, b := range AddressBlocks() {
		base := b.CIDR.IP.To4()
		if base == nil {
			continue
		}
		ones, bits := b.CIDR.Mask.Size()
		if bits != 32 {
			continue
		}

		net32 := toUint32(base)
		if ones >= 24 {
			out = append(out, net32&^0xff)
			continue
		}
		for i := uint32(0); i < 1<<(24-ones); i++ {
			out = append(out, net32+i<<8)
		}
	}
	return out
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

// PoolIDFor24 returns the identifier of the /24 that contains an address.
//
// The /24 is the unit everything is keyed by: it is what the traversal walks,
// and it is small enough to say something about how its addresses behave.
func PoolIDFor24(v uint32) PoolID { return PoolID(v &^ 0xff) }

// PoolIDFromIP returns the /24 identifier for an arbitrary IP, including one
// that arrived from DNS rather than from the block list.
func PoolIDFromIP(ip net.IP) PoolID {
	ip4 := ip.To4()
	if ip4 == nil {
		return 0
	}
	return PoolIDFor24(toUint32(ip4))
}

// PoolIDForIP maps a textual IP onto its /24.
//
// Every address gets one, whether or not it came from the measured block list:
// the /24 is the unit of identity and of the per-block saying "how do these
// addresses behave", not a property of the list.
func PoolIDForIP(ip string) PoolID {
	parsed := net.ParseIP(ip).To4()
	if parsed == nil {
		return 0
	}
	return PoolIDFor24(toUint32(parsed))
}
