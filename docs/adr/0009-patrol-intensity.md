# Scale patrol exploration against the pre-rewrite candidate volume

A patrol does two jobs, and only one of them is worth a knob:

- **Re-measure members.** Bounded by pool capacity (tens of addresses), and it is
  what keeps scores from going stale. Never scaled.
- **Explore the address pools** for addresses worth holding. Unbounded, and the
  expensive half.

`PatrolIntensity` (default `1`) scales the exploration. The reference point is
the **pre-rewrite pool manager's candidate count**: one random IP per `/24`
across the published ranges, which with the current list is 5956 — the "~6000
candidates" its own comments cited. So `1` means "the same volume of candidates
that the code this replaced would have generated", `0.5` means half, and above 1
means proportionally more.

Measuring the knob against the old behaviour rather than against "every member
once" is the point: an operator tuning this has a reference they already know.
A `1` that means some new quantity is a number nobody can reason about.

The sample is drawn weighted by range size rather than one-per-`/24` in range
order. For a sample that is a fraction of the address space the two are
statistically alike, and weighting avoids a long patrol favouring whichever
prefixes happen to be listed first.

## The cap

`MaxPatrolIntensity = 4`. The old `Refresh` probed every candidate four times
(`TCPPing` ×4), so one patrol at intensity 4 issues the same order of probes that
a single old-style refresh did end to end. Past that a patrol stops being a
maintenance pass and becomes a continuous crawl of the address space.

## Consequences

- A patrol at intensity 1 is several thousand probes, so its interval is the
  cadence of a full pass (default 30 minutes), not a liveness check. Raising the
  intensity without raising the interval turns the relay into a crawler.
- Members are re-measured on every patrol regardless of intensity, so
  `0.5` does not mean "half the scores are current" — it means "half the
  exploration".
- Patrol holds a lock that **recruit waits on**: both are bulk measurements over
  the same links, and a speed probe saturates the link, so concurrent runs
  measure each other. Scan is deliberately not serialised — it runs hourly and
  queueing it would delay discovery for no gain.
- This supersedes ADR-0005's "patrol is exhaustive" only for exploration; the
  member pass is still complete.
