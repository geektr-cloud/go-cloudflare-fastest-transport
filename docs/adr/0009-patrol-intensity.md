# Make patrol intensity configurable, and let it block recruit

ADR-0005 decided patrol is exhaustive because a stale score competing against a
fresh one is worse than the extra probes. Two adjustments came out of running it:

**Intensity.** The cost of an exhaustive patrol is fixed by pool size, which is
wrong for hosts that cannot afford it — a small VPS on a metered link pays the
same as a datacenter box. So `cf.patrol_intensity` (default `1`) scales the
measurement volume: `0.5` measures a random half of the members, `1` measures
each once, and above `1` each member is measured repeatedly and the results
averaged, which reduces noise instead of changing the ranking.

The scale is capped at `4` (`MaxPatrolIntensity`). Cost is linear in intensity
while the reduction in noise is not: four samples already average out most of the
jitter a path shows, and beyond that a patrol spends real bandwidth refining a
number that only needs to be roughly right.

Below `1` the subset is drawn at random rather than taken from the front, so
every member gets re-measured eventually instead of the same few carrying fresh
scores while the rest rot. This is a deliberate weakening of ADR-0005: at
intensity < 1 the pool tolerates staleness in exchange for a bounded cost.

**Mutual exclusion.** Patrol and recruit both run bulk measurements over the same
links. Running them concurrently makes both numbers wrong — speed probes in
particular saturate the link and would measure each other — so a recruit waits
for a patrol in progress. A patrol does not wait for a recruit: patrol is the one
that keeps scores from going stale, and it is longer.

Scan is deliberately not blocked. It runs hourly, and making it queue behind a
patrol would delay discovery of new addresses for no gain.
