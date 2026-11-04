# Patrol intensity sets the scan's candidate budget

> **Superseded by [ADR-0018](0018-one-sweep-one-interval.md).** This entry
> describes the budget model that came before the sweep/patience model. It is
> kept because the anchoring idea — measure the knob against something an
> operator already knows — survived into `Intensity`.


> **Superseded in part by [ADR-0015](0015-a-scan-spends-its-budget.md).** The
> budget still anchors to the pre-rewrite candidate count, but the early stop
> described below ("a ceiling, not a quota") was removed: a scan now spends its
> whole budget. The reasoning is kept because the anchor is still in force.


`PatrolIntensity` (default `1`) bounds how many candidates one **scan** may
probe. The reference point is the **pre-rewrite pool manager's candidate count**:
one random IP per `/24` across the published ranges, which with the current list
is 5956 — the "~6000 candidates" its own comments cited. So `1` allows the volume
of candidate set the code this replaced would have generated, `0.5` allows half,
and above 1 allows proportionally more, capped at `MaxPatrolIntensity = 4`.

Measuring the knob against old behaviour rather than against some new quantity is
the point: an operator tuning it has a reference they already know.

## It is a ceiling, not a quota

A scan stops as soon as the latency pool has taken as many **admissible** results
as it has capacity. Past that point additional probes only reshuffle a ranking
that is already stocked, and the bill is paid in the bandwidth the relay exists to
accelerate. The budget is therefore spent in full exactly when most candidates
fail — the case where looking longer genuinely pays.

`admissible` matters: the early stop counts only results at or above the pool's
floor. Counting every success would let a run of alive-but-slow candidates end the
sweep with nothing admitted, which is the failure this knob is supposed to avoid.

Sampling is drawn weighted by range size rather than one-per-`/24` in list order.
For a sample that is a fraction of the address space the two are statistically
alike, and weighting avoids a long scan favouring whichever prefixes happen to be
listed first.

## Naming

The key is `patrol_intensity` because that is what it was called when the
requirement was written, but a patrol does not explore — it re-measures members,
whose count the pool's capacity already bounds. Discovery belongs to the scan.
The name is a historical artefact; the mechanic is "budget of a scan".

## The cap

`MaxPatrolIntensity = 4`: the old `Refresh` probed every candidate four times
(`TCPPing` ×4), so one scan at intensity 4 issues the same order of probes a
single old-style refresh did end to end. Past that a scan stops being a
maintenance pass and becomes a continuous crawl of the address space.

## Consequences

- On a good path a scan finishes in tens of probes and never approaches its
  budget; the knob is inert there and matters on bad paths.
- On a path where most candidates fail, one scan at intensity 1 is several
  thousand probes and takes minutes. `cf.scan_interval` (default hourly) is the
  dial that turns that into a duty cycle.
- Patrol holds a lock that **recruit waits on**: both are bulk measurements over
  the same links, and a speed probe saturates the link, so concurrent runs
  measure each other. Scan is deliberately not serialised.
