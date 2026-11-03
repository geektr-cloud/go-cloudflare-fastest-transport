// Command cf-ranges measures which Cloudflare address blocks actually serve a
// zone, and condenses the survivors into the shortest CIDR list.
//
// The published list is a claim, not a measurement: some blocks serve no
// customer zones at all from a given vantage point (ADR-0016). So instead of
// copying ips-v4 into the pool, this expands it to /24s, samples one host per
// /24, keeps only the /24s whose answer is HTTP 200, and merges the rest.
//
//	cf-ranges                                # measure from here
//	cf-ranges -url https://mirs.uk -c 64     # more parallelism
//	cf-ranges -go                            # emit a Go slice literal
//
// The output of -go is meant to be pasted into pool/cidr.go. Re-measuring is not
// optional over time: "dead from here" is not "dead", and a different vantage
// point is a different list.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// defaultSource is Cloudflare's published IPv4 list.
const defaultSource = "https://www.cloudflare.com/ips-v4"

// maxPrefix is the granularity of the measurement. One /24 is the unit of
// evidence: an address inside it is sampled, answered or not, and the whole
// /24 is kept or dropped with it.
const maxPrefix = 24

func main() {
	var (
		source      = flag.String("src", defaultSource, "URL of the published CIDR list")
		testURL     = flag.String("url", "https://mirs.uk", "URL fetched through each candidate")
		perBlock    = flag.Int("per-block", 1, "hosts sampled per /24")
		concurrency = flag.Int("c", 32, "parallel probes")
		tcpTimeout  = flag.Duration("tcp-timeout", 1500*time.Millisecond, "TCP connect timeout (:443)")
		httpTimeout = flag.Duration("http-timeout", 5*time.Second, "whole-request timeout for the URL test")
		asGo        = flag.Bool("go", false, "emit a Go slice literal for pool/cidr.go")
		quiet       = flag.Bool("q", false, "only print the final list")
	)
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, *source, *testURL, *perBlock, *concurrency, *tcpTimeout, *httpTimeout, *asGo, *quiet); err != nil {
		fmt.Fprintf(os.Stderr, "cf-ranges: %v\n", err)
		os.Exit(1)
	}
}

// sourceRange is one published CIDR and what its blocks did.
type sourceRange struct {
	cidr   *net.IPNet
	blocks int
	passed int
}

// block is one /24 under test, with the published range it came from.
type block struct {
	base   uint32
	source *sourceRange
}

func run(ctx context.Context, source, testURL string, perBlock, concurrency int, tcpTimeout, httpTimeout time.Duration, asGo, quiet bool) error {
	target, err := url.Parse(testURL)
	if err != nil {
		return fmt.Errorf("parse -url: %w", err)
	}
	if target.Hostname() == "" || (target.Scheme != "http" && target.Scheme != "https") {
		return fmt.Errorf("-url must be http(s) with a host, got %q", testURL)
	}

	cidrs, err := fetchRanges(ctx, source)
	if err != nil {
		return err
	}

	// Expand everything to /24s, remembering which published range each came
	// from so the report can show where the dead space is.
	var (
		blocks   []block
		bySource = make(map[string]*sourceRange, len(cidrs))
	)
	for _, c := range cidrs {
		if _, bits := c.Mask.Size(); bits != 32 {
			continue // IPv6, or not a network at all
		}
		sr := &sourceRange{cidr: c}
		bySource[c.String()] = sr

		bases, err := blocks24(c)
		if err != nil {
			return err
		}
		sr.blocks = len(bases)
		for _, b := range bases {
			blocks = append(blocks, block{base: b, source: sr})
		}
	}

	if !quiet {
		fmt.Printf("source: %s\n", source)
		fmt.Printf("        %d ranges → %d /24 blocks (%d host each)\n", len(cidrs), len(blocks), perBlock)
		fmt.Printf("probe:  TCP :443 then GET %s, expecting 200\n\n", testURL)
	}

	passing, err := measure(ctx, blocks, perBlock, concurrency, tcpTimeout, httpTimeout, target, quiet)
	if err != nil {
		return err
	}

	kept := make([]uint32, 0, len(blocks))
	for _, b := range blocks {
		if passing[b.base] {
			kept = append(kept, b.base)
			b.source.passed++
		}
	}

	merged := mergeBlocks(kept)

	if asGo {
		printGo(merged)
		return nil
	}

	if !quiet {
		printReport(cidrs, bySource, len(blocks), len(kept))
	}
	printCIDRs(merged)
	return nil
}

// fetchRanges downloads and parses the published list.
func fetchRanges(ctx context.Context, source string) ([]*net.IPNet, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, source, nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetch %s: %w", source, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("fetch %s: %s", source, resp.Status)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", source, err)
	}

	var out []*net.IPNet
	for _, line := range strings.Split(string(body), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		_, ipnet, err := net.ParseCIDR(line)
		if err != nil {
			return nil, fmt.Errorf("parse %q: %w", line, err)
		}
		out = append(out, ipnet)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%s listed no ranges", source)
	}
	return out, nil
}

// blocks24 expands a CIDR into the /24 network addresses it covers.
func blocks24(cidr *net.IPNet) ([]uint32, error) {
	base := cidr.IP.To4()
	if base == nil {
		return nil, fmt.Errorf("%s is not IPv4", cidr)
	}
	ones, _ := cidr.Mask.Size()

	base32 := ipToUint32(base)
	if ones >= maxPrefix {
		// Smaller than the measurement granularity: one block, keyed by its own
		// /24 so merging stays aligned. The published list has none of these.
		return []uint32{base32 &^ 0xff}, nil
	}

	count := uint32(1) << (maxPrefix - ones)
	out := make([]uint32, 0, count)
	for i := uint32(0); i < count; i++ {
		out = append(out, base32+i<<8)
	}
	return out, nil
}

// measure probes one host per /24 and reports which blocks answered 200.
func measure(ctx context.Context, blocks []block, perBlock, concurrency int, tcpTimeout, httpTimeout time.Duration, target *url.URL, quiet bool) (map[uint32]bool, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		mu      sync.Mutex
		passing = make(map[uint32]bool, len(blocks))
		done    atomic.Int32
		tcpOK   atomic.Int32
		httpOK  atomic.Int32
		sem     = make(chan struct{}, concurrency)
		wg      sync.WaitGroup
	)

	start := time.Now()
	progress := time.NewTicker(3 * time.Second)
	defer progress.Stop()
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-progress.C:
				if !quiet {
					fmt.Fprintf(os.Stderr, "\r  %d/%d blocks, %d tcp, %d http 200 (%s)",
						done.Load(), len(blocks), tcpOK.Load(), httpOK.Load(),
						time.Since(start).Round(time.Second))
				}
			}
		}
	}()

	for _, b := range blocks {
		if ctx.Err() != nil {
			break
		}
		wg.Add(1)
		sem <- struct{}{}
		go func(base uint32) {
			defer wg.Done()
			defer func() { <-sem }()
			defer done.Add(1)

			for i := 0; i < perBlock; i++ {
				ip := hostIn24(base)
				if !tcpReachable(ctx, ip, tcpTimeout) {
					continue
				}
				tcpOK.Add(1)
				if httpOKThrough(ctx, ip, target, httpTimeout) {
					httpOK.Add(1)
					mu.Lock()
					passing[base] = true
					mu.Unlock()
					return
				}
			}
		}(b.base)
	}
	wg.Wait()

	if !quiet {
		fmt.Fprintf(os.Stderr, "\r  %d blocks, %d tcp, %d http 200 (%s)%s\n",
			done.Load(), tcpOK.Load(), httpOK.Load(), time.Since(start).Round(time.Second), strings.Repeat(" ", 20))
	}
	return passing, nil
}

// hostIn24 picks a random host address inside a /24 (network and broadcast
// excluded).
func hostIn24(base uint32) string {
	host := 1 + randByte()%254
	return fmt.Sprintf("%d.%d.%d.%d", byte(base>>24), byte(base>>16), byte(base>>8), host)
}

// tcpReachable is the cheap filter: a TCP handshake on 443 decides most
// candidates in one round trip, before a TLS handshake is spent on them.
func tcpReachable(ctx context.Context, ip string, timeout time.Duration) bool {
	d := net.Dialer{Timeout: timeout}
	conn, err := d.DialContext(ctx, "tcp", net.JoinHostPort(ip, "443"))
	if err != nil {
		return false
	}
	conn.Close()
	return true
}

// httpOKThrough fetches target through ip, keeping the URL's host for SNI and
// the Host header, and reports whether the answer was exactly 200.
func httpOKThrough(ctx context.Context, ip string, target *url.URL, timeout time.Duration) bool {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	tr := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			_, port, err := net.SplitHostPort(addr)
			if err != nil {
				port = "443"
			}
			d := net.Dialer{Timeout: timeout}
			return d.DialContext(ctx, network, net.JoinHostPort(ip, port))
		},
		TLSHandshakeTimeout:   timeout,
		ResponseHeaderTimeout: timeout,
		DisableKeepAlives:     true,
	}
	defer tr.CloseIdleConnections()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return false
	}
	req.Header.Set("User-Agent", "mirror-db/cf-ranges")

	client := &http.Client{
		Transport: tr,
		// A redirect is not a 200: the block must serve the URL as asked.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 32<<10))

	return resp.StatusCode == http.StatusOK
}

// mergeBlocks condenses /24 blocks into the shortest CIDR list covering exactly
// those blocks. Two blocks merge only when both are present and aligned at the
// wider prefix, so nothing untested is ever claimed.
func mergeBlocks(bases []uint32) []*net.IPNet {
	byPrefix := make(map[int]map[uint32]bool, 16)
	byPrefix[maxPrefix] = make(map[uint32]bool, len(bases))
	for _, b := range bases {
		byPrefix[maxPrefix][b] = true
	}

	for prefix := maxPrefix; prefix > 8; prefix-- {
		cur := byPrefix[prefix]
		if len(cur) == 0 {
			continue
		}
		size := uint32(1) << (32 - prefix)
		pair := size * 2

		for b := range cur {
			if b%pair != 0 {
				continue // only the lower half can start a merge
			}
			if !cur[b+size] {
				continue
			}
			delete(cur, b)
			delete(cur, b+size)
			if byPrefix[prefix-1] == nil {
				byPrefix[prefix-1] = make(map[uint32]bool)
			}
			byPrefix[prefix-1][b] = true
		}
	}

	var out []*net.IPNet
	for prefix, set := range byPrefix {
		for b := range set {
			out = append(out, &net.IPNet{
				IP:   uint32ToIP(b),
				Mask: net.CIDRMask(prefix, 32),
			})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := ipToUint32(out[i].IP.To4()), ipToUint32(out[j].IP.To4())
		if a != b {
			return a < b
		}
		ai, _ := out[i].Mask.Size()
		bi, _ := out[j].Mask.Size()
		return ai < bi
	})
	return out
}

func printReport(cidrs []*net.IPNet, bySource map[string]*sourceRange, tested, kept int) {
	fmt.Println("per published range:")
	// Stable order: follow the source list as published.
	for _, c := range cidrs {
		sr := bySource[c.String()]
		if sr == nil || sr.blocks == 0 {
			continue
		}
		pct := 100 * sr.passed / sr.blocks
		fmt.Printf("  %-18s %6d blocks %6d pass (%3d%%)\n", c.String(), sr.blocks, sr.passed, pct)
	}
	fmt.Printf("\nkept %d of %d /24 blocks (%.0f%%)\n", kept, tested, 100*float64(kept)/float64(tested))
}

func printCIDRs(list []*net.IPNet) {
	fmt.Printf("\n%d CIDRs:\n", len(list))
	for _, c := range list {
		fmt.Println(c.String())
	}
}

func printGo(list []*net.IPNet) {
	// Aligned into columns so the diff against the previous list stays readable.
	for _, c := range list {
		fmt.Printf("\t\"%s\",\n", c.String())
	}
}

// --- small helpers ---

var randState struct {
	mu sync.Mutex
	x  uint64
}

// randByte is a tiny xorshift: the tool only needs cheap spread, not
// cryptographic quality, and this avoids touching crypto/rand 6000 times.
func randByte() uint32 {
	randState.mu.Lock()
	defer randState.mu.Unlock()
	if randState.x == 0 {
		randState.x = uint64(time.Now().UnixNano()) | 1
	}
	randState.x ^= randState.x << 13
	randState.x ^= randState.x >> 7
	randState.x ^= randState.x << 17
	return uint32(randState.x)
}

func ipToUint32(ip net.IP) uint32 {
	v := ip.To4()
	return uint32(v[0])<<24 | uint32(v[1])<<16 | uint32(v[2])<<8 | uint32(v[3])
}

func uint32ToIP(v uint32) net.IP {
	return net.IPv4(byte(v>>24), byte(v>>16), byte(v>>8), byte(v)).To4()
}
