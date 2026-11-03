# No unmeasured entries: measure the bootstrap nodes before returning

The high-speed pool is seeded by copying latency winners, and those entries are
unmeasured in the speed pool's own unit. An earlier design carried them in as a
distinct **pending** state (score `-1`) that is never selected and never
discarded. We dropped it: instead, initialization speed-probes the bootstrap
entries **immediately** and only then returns.

A pending state is a second kind of entry that every downstream consumer has to
reason about — selection skips it, patrol must cover it, eviction must treat it
specially, penalty must ignore it. It also makes a pool's contents mean two
different things ("these are good" vs "we have no opinion"), which is exactly the
kind of ambiguity that produced the v0.2 bug where an entry could be tracked but
never evictable.

Measuring at bootstrap costs a few seconds of startup and removes the state
entirely: every entry in a pool is a real measurement, and `Score` is always a
magnitude.

## Consequences

- `0` is a legitimate score. There is no sentinel, so no arithmetic needs a
  pending guard.
- Initialization is slower — it blocks on a handful of serial speed probes. With
  a bootstrap of 3 that is seconds, not minutes, and it happens once at startup.
- A bootstrap entry whose speed probe fails is simply not admitted. The
  high-speed pool may therefore come up with fewer than the configured bootstrap
  count, possibly empty; the first patrol and the next recruit fill it. An empty
  speed pool is a valid state, not an error.
- Numeric comparisons (`<`, `>`, ranking, penalties) are total over pool
  contents, which is what lets `pool/` stay a plain sorted collection.
