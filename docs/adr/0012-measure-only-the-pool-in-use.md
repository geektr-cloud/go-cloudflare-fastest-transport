# Measure only the pool the traffic is routed through

A relay configured with `upstream.transport: latency` never selects from the
speed pool, yet the engine was maintaining it: seeding it during
`Initialize`, speed-probing the best newcomers of every scan and recruit, and
re-measuring its members on a patrol.

That is not a rounding error. A latency probe transfers about 1.1 KB (request
line, response headers, a small body) and is bounded by a probe timeout. A speed
probe reads for `SpeedProbeDuration` — three seconds by default — so it consumes
whatever the link can deliver in that window. Measured on a real CN host, one
speed probe moved 0-700 KB depending on congestion, against ~1.1 KB for a
latency probe, a gap of roughly three orders of magnitude.

Budget measured on that host, before this change, per day:

| job | latency probes | speed probes | bytes |
|---|---|---|---|
| patrol latency (5m, 8 members) | 2,300 | — | ~2.5 MB |
| scan (hourly, ~250 candidates to stock the pool) | 5,900 | 360 | ~9 MB + 170 MB |
| recruit (10m, 2 candidates each) | 290 | 290 | ~0.3 MB + 140 MB |
| patrol speed (30m, 2 members) | — | 96 | ~45 MB |

So the unused pool was 95%+ of the traffic, and it also took the link away from
live traffic for a second or two per probe — several tens of minutes a day in
aggregate.

`engine.Config.DisableSpeedPool` turns all of it off. The relay sets it whenever
`upstream.transport` is not `speed`. The check sits in `measureSpeed` as well as
at each call site, because that is the one choke point every speed probe passes
through, and a future caller must not be able to reintroduce the cost by
forgetting it.

`Describe()` reports `speed=off` rather than `speed=0`: an empty pool is a
diagnostic, a disabled one is a decision, and a log line must not conflate them.

## Consequences

- Switching `upstream.transport` to `speed` requires a restart: the pools are
  built once at startup.
- `cf.speed_capacity` and `cf.speed_min_score` are inert while the speed pool is
  disabled. They are not removed, because the pool still exists for consumers
  that use it.
- A deployment that serves large blobs should be routing through `speed` anyway,
  and then it pays this cost — which is the point: the cost is proportional to
  what the traffic actually uses.
