// Command cf-check initialises the engine and reports what it found.
//
// It is the smallest end-to-end consumer of the library: it exercises the gate,
// both probe kinds, the pools and the transports against the real network, and
// prints what the engine settled on. Use it to sanity-check a network path
// before pointing real traffic at it.
//
//	cf-check                      # bootstrap and print both pools
//	cf-check -scan 8              # additionally scan 8 address pools
//	cf-check -json                # machine-readable output
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"sort"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/geektr-cloud/go-cloudflare-fastest-transport/engine"
	"github.com/geektr-cloud/go-cloudflare-fastest-transport/netgate"
	"github.com/geektr-cloud/go-cloudflare-fastest-transport/pool"
	"github.com/geektr-cloud/go-cloudflare-fastest-transport/probe"
)

func main() {
	var (
		latencyURL = flag.String("latency-url", "", "URL fetched to measure latency (default: generic CF)")
		speedURL   = flag.String("speed-url", "", "URL fetched to measure throughput (default: generic CF)")
		topN       = flag.Int("top", 3, "how many of the best IPs a transport selects from")
		seed       = flag.Int("seed", 10, "latency results initialization gathers before it stops")
		speedSeed  = flag.Int("speed-seed", 3, "bootstrap IPs to speed-probe during initialization")
		scan       = flag.Int("scan", 0, "candidate budget for one scan after initializing")
		timeout    = flag.Duration("timeout", 60*time.Second, "overall deadline")
		asJSON     = flag.Bool("json", false, "emit JSON instead of a table")
	)
	flag.Parse()

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	ctx, cancelTimeout := context.WithTimeout(ctx, *timeout)
	defer cancelTimeout()

	if err := run(ctx, *latencyURL, *speedURL, *topN, *seed, *speedSeed, *scan, *asJSON); err != nil {
		fmt.Fprintf(os.Stderr, "cf-check: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, latencyURL, speedURL string, topN, seed, speedSeed, scan int, asJSON bool) error {
	pr, err := probe.New(probe.Config{LatencyURL: latencyURL, SpeedURL: speedURL})
	if err != nil {
		return err
	}

	gate := netgate.New(netgate.Config{})
	go gate.Run(ctx)

	eng, err := engine.New(engine.Config{
		TopN:           topN,
		SeedCount:      seed,
		SpeedSeedCount: speedSeed,
	}, pr, gate)
	if err != nil {
		return err
	}
	defer eng.Close()

	start := time.Now()
	if err := eng.Initialize(ctx); err != nil {
		return fmt.Errorf("initialize: %w", err)
	}
	elapsed := time.Since(start)

	if scan > 0 {
		eng.Scan(ctx, scan)
	}

	return report(eng, gate, elapsed, asJSON)
}

type reportRow struct {
	IP    string  `json:"ip"`
	Pool  uint32  `json:"pool_id"`
	Score float64 `json:"score"`
	// LatencyMS is only meaningful for the latency pool.
	LatencyMS float64 `json:"latency_ms,omitempty"`
	// SpeedBps is only meaningful for the speed pool.
	SpeedBps float64 `json:"speed_bps,omitempty"`
}

type reportDoc struct {
	Elapsed  string      `json:"elapsed"`
	Latency  []reportRow `json:"latency"`
	Speed    []reportRow `json:"speed"`
	GateOpen bool        `json:"gate_open"`
}

func report(eng *engine.Engine, gate *netgate.Gate, elapsed time.Duration, asJSON bool) error {
	latency, speed := collect(eng)

	if asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(reportDoc{
			Elapsed:  elapsed.Round(time.Millisecond).String(),
			Latency:  latency,
			Speed:    speed,
			GateOpen: gate.Open(),
		})
	}

	fmt.Printf("initialised in %s (network gate %s)\n\n", elapsed.Round(time.Millisecond), gateState(gate))

	if !gate.Open() {
		// Worth saying out loud: the numbers below may be missing because this
		// host cannot reach the canary, not because Cloudflare is slow.
		fmt.Println("warning: the reachability canary did not answer, so failed probes")
		fmt.Println("         are ambiguous. Check the local network first.")
		fmt.Println()
	}

	printPool("latency", latency, func(r reportRow) string {
		return fmt.Sprintf("%6.0f ms", r.LatencyMS)
	})
	printPool("speed", speed, func(r reportRow) string {
		return fmt.Sprintf("%8s/s", humanBytes(r.SpeedBps))
	})

	return nil
}

// collect turns both pools into report rows, best first. Scores are converted
// back into the unit an operator thinks in: a latency score is 1e6/ms, so
// inverting it recovers milliseconds; a speed score is already bytes per second.
func collect(eng *engine.Engine) (latency, speed []reportRow) {
	for _, e := range bestFirst(eng.LatencyPool().All()) {
		latency = append(latency, reportRow{
			IP:        e.IP,
			Pool:      uint32(e.PoolID),
			Score:     e.Score,
			LatencyMS: 1e6 / e.Score,
		})
	}
	for _, e := range bestFirst(eng.SpeedPool().All()) {
		speed = append(speed, reportRow{
			IP:       e.IP,
			Pool:     uint32(e.PoolID),
			Score:    e.Score,
			SpeedBps: e.Score,
		})
	}
	return latency, speed
}

func bestFirst(entries []pool.ScoredIP) []pool.ScoredIP {
	out := make([]pool.ScoredIP, len(entries))
	copy(out, entries)
	sort.SliceStable(out, func(i, j int) bool { return out[i].Score > out[j].Score })
	return out
}

func printPool(name string, rows []reportRow, unit func(reportRow) string) {
	if len(rows) == 0 {
		fmt.Printf("%s pool: EMPTY\n\n", name)
		return
	}

	fmt.Printf("%s pool (%d)\n", name, len(rows))
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "  IP\tPOOL ID\tSCORE\t")
	for _, r := range rows {
		fmt.Fprintf(w, "  %s\t%d\t%s\t%s\n", r.IP, r.Pool, formatScore(r.Score), unit(r))
	}
	w.Flush()
	fmt.Println()
}

func gateState(g *netgate.Gate) string {
	if g.Open() {
		return "open"
	}
	return "closed"
}

func formatScore(v float64) string {
	if v >= 1e6 {
		return humanBytes(v)
	}
	return fmt.Sprintf("%.0f", v)
}

func humanBytes(b float64) string {
	const unit = 1024.0
	switch {
	case b >= unit*unit*unit:
		return fmt.Sprintf("%.1f GiB", b/unit/unit/unit)
	case b >= unit*unit:
		return fmt.Sprintf("%.1f MiB", b/unit/unit)
	case b >= unit:
		return fmt.Sprintf("%.0f KiB", b/unit)
	default:
		return fmt.Sprintf("%.0f B", b)
	}
}
