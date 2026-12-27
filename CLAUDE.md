# CLAUDE.md

## Project Overview

Go library for Cloudflare IP optimization (优选 IP). Discovers fastest Cloudflare edge nodes and provides an `http.RoundTripper` that routes traffic through them with automatic failover.

## Build & Test

```bash
go build ./...          # build
go test ./...           # full test suite (includes network tests, ~80s per phase)
go test -short ./...    # fast local-only tests (skips network)
go vet ./...            # lint
```

## Architecture

**v0.2 (implemented):**

- `cfnode.go` — `CfNode` type with `TCPPing`, `HTTPPing`, `SpeedTest` methods
- `iprange.go` — Cloudflare IPv4 CIDR ranges, candidate IP generation
- `pool.go` / `poolmanager.go` — immutable pool snapshots, CAS updates, `Refresh`
- `transport.go` — `http.RoundTripper` implementation with round-robin + failover

**v0.3 (in progress):** see [docs/design.md](docs/design.md). Vocabulary is
fixed in [CONTEXT.md](CONTEXT.md); load-bearing decisions are
[ADRs](docs/adr/). Read those before touching the pool/transport layer — several
v0.2 behaviours (atomic `Refresh`, consecutive-failure banning, final
`rand.Shuffle`) are deliberately being removed, and "fixing" them back in would
undo the redesign.

- `pool/` — `ScoredIP` store: capacity, `MaxPerPool`, `MinimumScore`, penalty.
  Plus `AddressPools()` and `SampleFromCIDR()`. The range list is not a copy of
  Cloudflare's published `ips-v4`: `172.64.0.0/14`, not `/13`, because the upper
  half serves nothing (ADR-0016). Pure data — no I/O, no
  goroutines, no clocks. There is no "unmeasured" state: entries are probed
  before admission (ADR-0007).
- `netgate/` — one verdict, "is this host's network up". Gates measurement
  only, never traffic (ADR-0002). Closed while callers must discard results.
- `probe/` — measures one IP: latency (time to first byte) or speed (sustained
  bytes/sec). Forces the dial target while keeping the URL's host for SNI and
  the Host header.
- `engine/` — wires the three together: `Initialize` (blocks), `Start` (one
  patience-bounded `Sweep`, then one probe per `Interval`; patrols preempt both
  — ADR-0018), `LatencyTransport()` / `SpeedTransport()`. Every
  measurement is gate-checked twice: before probing and before recording.
  `Intensity` is patience as a fraction of one full cycle, not a budget
  (ADR-0018 supersedes 0009 and 0015), and patrols preempt the sweep through a
  reader/writer gate. Both pools are always maintained, even though traffic currently
  routes through the latency pool only: speed probes cost ~1000x the bytes of a
  latency probe, but a pool cannot be switched to on the first request that needs
  it (ADR-0012). A transport with no member routes by DNS rather than failing the
  request (ADR-0011). Candidate snapshots persist the pools' TopN hourly and on
  `Close()` (ADR-0008). Response-body failures add bounded, engine-local
  quarantine: two failures in five minutes exclude an edge for fifteen minutes,
  and only a successful post-expiry probe accepted by the pool releases it
  (ADR-0019). Request contexts expose selected-edge observation and Top-N-local
  retry exclusions; relay integration is separate.

## Key Design Decisions

- Latency score is `1e6/ms`, not a countdown: a countdown saturates at 1s and a
  domestic path routinely lives there (ADR-0010). Floors are therefore generous —
  the pool ranks, and transports only select Top-N.
- HTTP ping uses `https://cloudflare.com/cdn-cgi/trace` (works on all CF edge IPs)
- Speed test uses `https://speed.cloudflare.com/__down?bytes=10000000` (works on a subset of IPs, failures handled gracefully)
- Transport tests use `https://cdn.jsdelivr.net/npm/jquery@3.7.1/dist/jquery.min.js` (CF-fronted, broad anycast coverage)
- Ban duration: 1 hour. Consecutive failure threshold: 3. *(v0.2 only — replaced by
  score penalty, ADR-0003)*
- Refresh generates ~6000 candidate IPs from CF CIDR ranges, TCP pings all, HTTP pings top 5N, returns topN. *(v0.2 only — replaced by scan/patrol/recruit, ADR-0005)*

## Conventions

- Package name: `cftransport`
- No global state; all config via struct fields / method params
- `testing.Short()` guards network-dependent tests
- Keep TopN small in tests to avoid wasting time
