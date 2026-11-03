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

`pool/` is pure data: no I/O, no goroutines started, no clocks. It is safe to
use before any of the network-facing packages exist.

## Install

```bash
go get github.com/geektr-cloud/go-cloudflare-fastest-transport
```
