# Split selection into two transport pools with different scoring units

A single "fastest IP" ranking cannot serve both a 2 KB manifest fetch and a
500 MB layer download: the first is bound by round-trip latency, the second by
sustained throughput, and the IP that wins one is often not the IP that wins the
other. We keep two transport pools — **low-latency** scored in inverted
milliseconds, **high-speed** scored in bytes per second — selected by whichever
transport the caller chooses. Scores are pool-local and never compared across
pools, which is why each pool carries its own minimum score.

## Considered Options

**One pool, one composite score.** Normalising latency and throughput into a
single number requires weights, and the right weights differ per workload
(manifest vs blob) — so the weights would have to be caller-supplied, which is
just a worse spelling of "two pools", while making every score incomparable
with every other.

**Two pools sharing one entry per IP** (score tuple). Keeps identity simple but
forces both measurements to move together: a latency patrol that finds an IP has
degraded would also have to express an opinion about its throughput it did not
measure.

## Consequences

The same IP legitimately appears in both pools with different scores. `ScoredIP`
identity is therefore `(address pool, IP)`, not globally unique — a caller
holding a `ScoredIP` must also know which pool it came from.
