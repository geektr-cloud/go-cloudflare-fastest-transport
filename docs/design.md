# Engine architecture

Design for the next major version of this module. The vocabulary used here is
defined in [CONTEXT.md](../CONTEXT.md); the decisions with real trade-offs are
recorded as ADRs in [docs/adr/](adr/).

Nothing in this document is implemented yet except `pool/` — the top-level
`pool.go`, `poolmanager.go` and `transport.go` files are still the v0.2 design
(one flat list of IPs, one atomic `Refresh`, a consecutive-failure counter).

## Shape

```
                        ┌─────────────────────┐
                        │   gate (netgate)    │  probes 223.5.5.5
                        │  open │ closed      │  every few seconds
                        └──────────┬──────────┘
                                   │ every probe + every penalty checks it
                                   ▼
   address pools (cidr)    low-latency pool          high-speed pool
   566 × /24 samples  ──▶  heap[ScoredIP]      ──▶   heap[ScoredIP]
   1 IP each               score = 1000 - ms         score = bytes/s
                           min = 200                 min = 64 KiB/s
                           cap = 32                  cap = 8
                                   │                         │
                          ┌────────┴──────────┬──────────────┴───┐
                          │                   │                  │
                       scan (rare)      patrol (interval)   recruit (frequent)
```

```go
// cft/pool  — data structure only, no I/O
type ScoredIP struct {
    PoolID PoolID // integer form of the address pool's network address
    IP     string
    Score  float64 // always a real measurement, >= 0
}

type Pool struct { /* max-heap by Score */ }
func (*Pool) Push(ScoredIP, minScore float64) // insert or update by (PoolID, IP)
func (*Pool) TopN(n int) []ScoredIP           // best n by score
func (*Pool) All() []ScoredIP
func (*Pool) Penalize(poolID PoolID, ip string, factor float64)
```

```go
// cft/netgate — one goroutine, one atomic bool
type Gate struct{ /* closed until a check succeeds */ }
func New(cfg Config) *Gate
func (*Gate) Open() bool                         // consult before probing and before recording
func (*Gate) Probe(ctx) bool                     // one check, updates the verdict
func (*Gate) Run(ctx)                            // loop: probe, then every Interval
func (*Gate) WaitOpen(ctx, poll) bool            // initialization uses this
```

```go
// cft/probe — the only package that touches the network
type Prober interface {
    Latency(ctx context.Context, ip string, timeout time.Duration) (time.Duration, bool)
    Speed(ctx context.Context, ip string, dur time.Duration) (float64, bool) // bytes/s
}
```

```go
// cft/engine — scheduling; wires the above together
type Engine struct{ ... }
func New(cfg Config, p Prober, g *Gate) (*Engine, error)
func (e *Engine) Initialize(ctx context.Context) error // blocks; seeds both pools
func (e *Engine) Start(ctx context.Context)             // scan/patrol/recruit loops
func (e *Engine) LatencyTransport() http.RoundTripper
func (e *Engine) SpeedTransport() http.RoundTripper
```

## The four behaviours

### Initialization

Sample one IP from every CF address pool, latency-probe them. Admit each result
into the low-latency pool as `1000 - ms`. Once the pool holds
`lowLatencySeedCount` entries (default 10), take the best `speedSeedCount`
(default 3) and **speed-probe each of them immediately**, admitting whichever
return a result into the high-speed pool with a real bytes/sec score.

Startup therefore blocks on a handful of serial speed probes — seconds, once.
Neither pool ever holds an unmeasured entry (ADR-0007), so a bootstrap node
whose probe fails is simply absent from the speed pool rather than waiting there
measured-but-unknown.

## Status

Implemented so far:

- [`pool/`](../pool/) — the `ScoredIP` store, CF address pools, CIDR sampling.
  Pure data: no I/O, no goroutines, no clocks.
- [`netgate/`](../netgate/) — the reachability gate. Gates measurement only.
- [`probe/`](../probe/) — one-IP latency and speed measurement.
- [`engine/`](../engine/) — scheduling and the two transports.

Everything below describes the same behaviour; the API sketches are now the
real signatures.

### Scan

Draw `scanSamples` address pools at random, one IP each. Latency-probe with high
concurrency, admit every result that clears the floor. Then speed-probe the same
IPs with concurrency **1** and admit those results. Endpoint URLs come from
config (see "URLs" below).

Latency concurrency and speed concurrency are configured separately because
they measure different things: latency probes are small and their cost is
dominated by the number of parallel connections, while speed probes saturate the
link and serialising them is the only way the numbers mean anything.

### Patrol

Re-probe **every** member of both pools on their own intervals and update scores
in place. Exact copies, no sampling (ADR-0005): a sampled patrol leaves stale
scores competing against fresh ones, which is worse than the extra probes.

Patrol of the high-speed pool keeps its members' throughput current; the
bootstrap already gave each one a real score.

### Recruit

A small scan — few address pools, few results — on a short interval. It exists
so the pools do not monotonically drain toward the minimum score between scans.
Recruit judges each IP on its own fresh score and nothing else: an IP rejected
earlier can come back the moment it measures well (ADR-0003).

### Penalty (not a scheduled job)

When a request through a selected IP fails, the transport multiplies that IP's
score by a penalty factor (e.g. `0.5`). The result is subject to the same gate as
any probe: while the gate is closed the penalty is **dropped**, because a failed
request during a local outage is an observation about the local network.

Penalty is deliberately not a counter. One number is one thing that can be
wrong; a counter plus a score is two representations of the same fact that can
disagree (ADR-0003). Response-body failures are the narrow exception: they add
bounded, engine-local quarantine state under ADR-0019 without putting clocks or
health fields into the pool.

### Body failure and quarantine

A successful `RoundTrip` wraps the response body with the selected `ScoredIP`.
A non-cancellation read error, or an `EOF` before a known body length, applies
one ordinary penalty and records one body failure. Two failures for the same
`(PoolID, IP)` inside the default five-minute sliding window quarantine it for
fifteen minutes. A closed network gate discards both the penalty and the
failure observation.

Quarantine filters selection without removing the pool member. Patrol keeps
measuring it. A successful probe accepted by the pool before expiry updates its
score but does not release it; an accepted probe after expiry does. A
below-floor or capacity-rejected probe never releases it. Time alone never
releases an edge, and a closed-gate measurement cannot recover it. The health
component is bounded and uses an injected clock, not per-edge timers. See
[ADR-0019](adr/0019-body-failure-quarantine.md).

## Selection

`TopN(n)` returns the N highest-scoring members; the transport picks
uniformly at random among them per request. Randomness inside Top-N keeps load
spread across equally-good IPs and avoids every process in a fleet picking the
same one.

Quarantine and request-local exclusions filter this Top-N set; selection never
widens it. `WithSelectionObserver` reports the selected `Edge` value, and
`WithExcludedEdges` supports a caller's bounded retry. When exclusions rule out
all of Top-N, `RoundTrip` returns `ErrNoAvailableEdge` instead of silently using
DNS. An actually empty pool retains DNS fallback. Observer panics are isolated
from requests, and `QuarantinedEdges` exposes value snapshots for diagnostics.
These are library APIs; relay retry integration is separate.

## URLs

Scan, patrol and recruit each need two endpoints, and they should not default to
`cloudflare.com`:

- **latency URL** — any cheap request through the edge.
- **speed URL** — a payload of known size.

These are operator-supplied, because the right endpoint is the one whose routing
matches the real traffic. A consumer that only wants generic Cloudflare
optimisation can keep the v0.2 defaults (`/cdn-cgi/trace`,
`speed.cloudflare.com/__down`), but a consumer that proxies a specific zone
should point both at that zone.

## What carries over from v0.2

- `CfNode` ping primitives (`TCPPing`, `HTTPPing`, `SpeedTest`) — useful as the
  default `Prober` implementation, and their `timeout`-as-`http.Client.Timeout`
  behaviour is already correct for bounded probes.
- The candidate-generation idea in `iprange.go`, but rebuilt: the current
  generator walks `/24`s and can emit network/broadcast addresses, and its `/24`
  enumeration duplicates boundaries. Address pools become first-class values
  (`PoolID` = network address as integer) instead of an implicit side effect of
  the loop.

## What does not carry over

- `PoolManager.Refresh`'s atomic replace (see ADR-0005).
- `Pool.failures` and `maxConsecutiveFailures` (see ADR-0003).
- `rand.Shuffle` on the final pool: it discards the ranking that was just
  measured, leaving round-robin across the 1st and 25th best IPs. Randomness now
  lives inside Top-N, where it costs nothing.

## Open questions

These are implementation choices, not architectural ones, and can be settled
while writing the code:

- Whether the gate's reachability target is probed by TCP connect or ICMP. TCP
  connect to a fixed port is more predictable across networks than ICMP, which
  is frequently rate-limited.
- Whether `Pool` uses `container/heap` or a sorted-slice-with-index. Capacity is
  small (tens of entries); a slice with a `map[(PoolID,IP)]int` index is simpler
  and its O(n) insert is irrelevant at this size.
