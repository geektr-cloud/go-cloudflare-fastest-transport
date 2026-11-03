# The latency score is a reciprocal, not a countdown

`latencyScore(d) = 1e6 / milliseconds(d)`, floored at one millisecond.

The natural first draft was a countdown: `1000 - ms`, clamped at zero. It reads
well and it fails in exactly the regime this project runs in. A domestic relay
often finds its best reachable edge answering in ~900ms and everything else in
2-3s; a countdown saturates at one second, so those edges all score `0` and
`Top-N` selection degenerates into a random pick among edges that are not equally
good. Measured on a real CN host: six reachable candidates at 876ms, 929ms,
1.03s, 1.04s, 2.27s and 2.69s — the last two indistinguishable from each other
under a countdown.

The reciprocal never saturates, so ordering is preserved however slow the path
is. It also shares its shape with the penalty: halving a score is the same step
as doubling the latency, so "this request failed" and "this edge got slower" are
expressed on one scale, and `penalty: 0.5` means literally "treat it as twice as
slow".

## Floors must not be the thing that empties a pool

With a reciprocal, `MinimumScore` is in the same units: `250` means "answers
within 4 seconds". The default is deliberately generous, because the pool ranks
and the transports only ever select `Top-N` — a mediocre member is never picked
while better ones exist, and it still beats having no member at all. A tight
floor does not improve selection; it empties the pool, and an empty pool used to
mean a dead relay (see [ADR-0011](0011-empty-pool-falls-back.md)).

The same reasoning is why the two pool defaults are not symmetric in spirit: the
speed floor (64 KiB/s) is a real utility threshold, while the latency floor is
only a sanity bound.

## Consequences

- Scores are large numbers (a 100ms edge scores 10000). Nothing depends on their
  magnitude except the floor and the multiplicative penalty.
- `latency_min_score` values from before this change mean something different.
  There is no meaningful migration: the pools are rebuilt from measurements
  within a scan.
