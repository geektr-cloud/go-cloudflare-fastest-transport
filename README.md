# go-cloudflare-fastest-transport

Go library for Cloudflare IP optimization (优选 IP). Discovers the fastest Cloudflare edge nodes from your location and provides an `http.RoundTripper` that load-balances traffic across them with automatic failover.

Zero external dependencies. Lock-free pool management via immutable snapshots + CAS.

Also includes `cf-tunnel`, a TCP proxy CLI that routes HTTPS traffic through optimized CF nodes.

**Status:** v0.3 is implemented and in production use (the mirror-db relay).
Vocabulary is fixed in [CONTEXT.md](CONTEXT.md); load-bearing decisions are the
[ADRs](docs/adr/), which include the ones that were rejected and why.

| Package | State |
|---|---|
| `pool/` | implemented — `ScoredIP` store, CF address pools, CIDR sampling |
| `netgate/` | implemented — reachability gate (ADR-0002) |
| `probe/` | implemented — latency and speed probes |
| `engine/` | implemented — initialization, scan / patrol / recruit, transports |
| `cmd/cf-check` | implemented — end-to-end sanity check against the real network |

Candidate addresses survive a restart: the top of both pools is written to a CSV
snapshot hourly and on shutdown, and a restart measures those instead of
exploring the published ranges. With no snapshot, the bootstrap host is resolved
and what DNS says is used as the candidate list
([ADR-0008](docs/adr/0008-candidate-snapshot.md)).

`pool/` is pure data: no I/O, no goroutines started, no clocks. It is safe to
use before any of the network-facing packages exist.

## Body failure isolation and retry selection

The engine observes non-cancellation response-body errors and premature EOF for
the edge selected by each `RoundTrip`. One failure applies the ordinary score
penalty. Two failures for one `(PoolID, IP)` within five minutes quarantine that
edge for fifteen minutes. Expiry alone does not restore selection: a successful
probe accepted by the pool after expiry must confirm recovery. Patrol continues
to measure quarantined pool members, and a closed network gate discards both
penalties and recovery measurements.

The defaults are configurable through `engine.Config.FailureWindow`,
`FailureThreshold` and `Quarantine`. Negative window or quarantine durations
disable quarantine but not score penalties. `QuarantinedEdges` and
`IsQuarantined` expose read-only state for diagnostics.

`engine.Engine.ReportBodyFailure(edge)` accepts a definite body failure found by
an outer consumer, such as a relay watchdog detecting low progress after a
successful `Read`. Use it only when `observedBody` did not already record that
failure; the caller is responsible for avoiding duplicate reports. Invalid or
empty IPs and identities held by neither pool are ignored without creating
health state. Because `Edge` has no transport-pool kind, a shared identity is
penalized in both pools but recorded once in quarantine history. Gate handling
and post-expiry probe recovery are identical to directly observed failures.

Retrying consumers can use these request-context APIs:

- `engine.WithSelectionObserver` receives an `engine.Edge` value copy after
  selection; repeated registrations compose in order, a nil observer disables
  observation on the returned context, and each callback panic is isolated.
- `engine.WithExcludedEdges` excludes selected identities inside Top-N. It never
  selects a lower-ranked edge.
- `engine.ErrNoAvailableEdge` reports that exclusions and quarantine exhausted
  Top-N, rather than allowing DNS fallback to reuse a failed edge. A genuinely
  empty pool keeps its existing DNS fallback.

These hooks are implemented in the library. Relay retry wiring is a separate
integration step. See [ADR-0019](docs/adr/0019-body-failure-quarantine.md).

## Try it

```bash
go run ./cmd/cf-check                 # bootstrap, print both pools
go run ./cmd/cf-check -scan 200 -json # also scan 200 candidates, machine-readable
```

`cf-check` is the smallest end-to-end consumer: it runs the reachability gate,
both probe kinds and the pools against the real network, then prints what the
engine settled on. Use it to check a path before pointing traffic at it.

## Install

```bash
go get github.com/geektr-cloud/go-cloudflare-fastest-transport
```
