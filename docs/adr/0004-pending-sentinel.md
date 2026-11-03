# Use -1, not 0, for "not yet measured"

> **Status: superseded by [ADR-0007](0007-no-pending-state.md).** A pending
> sentinel was considered so the high-speed pool could be seeded without waiting
> for speed probes. We instead measure the bootstrap entries immediately during
> initialization, so no unmeasured entry ever enters a pool and the sentinel is
> unnecessary.

The high-speed pool is seeded by copying latency winners and is inherently
unmeasured for its own unit: we know those IPs are close, we know nothing about
their throughput. That state needs a value, and `0` is the wrong one — `0`
bytes/sec is a perfectly meaningful score that sits below any sane minimum, so an
entry initialised to `0` would be discarded on the first patrol before it ever
got measured, and the high-speed pool would never fill.

So `-1` means **pending**: admitted, unmeasured, occupying capacity. Pending
entries are never selected, never discarded, and are replaced the first time a
real measurement lands.

## Consequences

- `-1` is a sentinel, not a magnitude: no arithmetic is valid on a pending
  entry. Any code path that computes with a score must first decide what a
  pending entry means there.
- Scoring functions must be able to return a value ≥ 0. A probe that produces
  `0` is a real result and is treated as such.
- Initialization can finish as soon as the latency pool has enough entries and
  the speed pool holds pending copies: both pools are "populated" immediately,
  and only the speed pool is not yet usable. That is preferable to delaying
  startup until three speed probes have completed.
