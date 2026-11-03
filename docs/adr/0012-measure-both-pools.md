# Both pools are maintained, even when only one is selected

The two transport pools exist because two workloads decide "fast" differently: a
manifest fetch is decided by round-trip time, a layer download by throughput. A
relay therefore has a reason to keep both warm even though, today, every request
goes through the low-latency pool — per-request routing (manifests and metadata
versus large downloads) is the next step, and it can only switch to the
high-speed pool if that pool already holds evaluated addresses.

So the engine always fills both pools. There is deliberately no configuration
switch to disable either one: a pool that exists is a pool that is measured.

## The cost this accepts

Speed measurement is not cheap. Measured on a real CN host:

| probe | bytes | why |
|---|---|---|
| latency | ~1.1 KB | request line, response headers, a small body |
| speed | 0-700 KB | reads for the whole measurement window (3s), not to the first byte |

Per day at default cadences, with the latency pool at 8 members and the scan
stopping once stocked:

| job | probes/day | bytes/day |
|---|---|---|
| scan (hourly) | 5,900 latency + 360 speed | ~6.5 MB + ~170 MB |
| recruit (10m, 2 candidates) | 290 latency + 290 speed | ~0.3 MB + ~140 MB |
| patrol latency (5m) | 2,300 | ~2.5 MB |
| patrol speed (30m) | 96 | ~45 MB |

Roughly **10 MB/day for latency probes and 300-500 MB/day for speed probes**, so
speed is >95% of the probe budget. An earlier revision disabled the speed pool
when nothing routed through it, which removed that cost entirely; that was
reverted when per-request routing became the plan, because a cold pool cannot be
switched to on the first request that needs it.

If the budget ever matters, the levers are `SpeedProbeDuration` (shorter window,
proportionally fewer bytes) and the speed probe cadence — not disabling the pool.

## Superseded alternative

Measuring only the selected pool was implemented and then removed. Its reasoning
was sound for a single-transport relay and is recorded here so it is not
re-proposed from scratch: the cost is real, it is measured, and it is accepted
deliberately rather than overlooked.
