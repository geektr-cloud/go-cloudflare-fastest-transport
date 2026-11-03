# go-cloudflare-fastest-transport

Go library for Cloudflare IP optimization (优选 IP). Discovers the fastest Cloudflare edge nodes from your location and provides an `http.RoundTripper` that load-balances traffic across them with automatic failover.

Zero external dependencies. Lock-free pool management via immutable snapshots + CAS.

Also includes `cf-tunnel`, a TCP proxy CLI that routes HTTPS traffic through optimized CF nodes.

**Status:** v0.2 is the current implementation. A redesigned engine — split
low-latency/high-speed pools, score-based selection, and separate
scan/patrol/recruit jobs — is specified in [docs/design.md](docs/design.md),
with vocabulary in [CONTEXT.md](CONTEXT.md) and decisions in
[docs/adr/](docs/adr/).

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

## Try it

```bash
go run ./cmd/cf-check                 # bootstrap, print both pools
go run ./cmd/cf-check -scan 8 -json   # also scan, machine-readable
```

`cf-check` is the smallest end-to-end consumer: it runs the reachability gate,
both probe kinds and the pools against the real network, then prints what the
engine settled on. Use it to check a path before pointing traffic at it.

## Install

```bash
go get github.com/geektr-cloud/go-cloudflare-fastest-transport
```
