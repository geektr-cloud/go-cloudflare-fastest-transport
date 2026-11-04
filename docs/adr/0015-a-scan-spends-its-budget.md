# A scan spends its budget

> **Superseded by [ADR-0018](0018-one-sweep-one-interval.md).** A sweep is now
> bounded by patience rather than by a budget, but the reasoning below about
> "a full pool is not a reason to stop" is still the rule.


`Start` and the hourly loop run `Scan(budget)` to completion. The pool being full
is not a stop condition.

Earlier the sweep stopped as soon as it had collected `Latency.Capacity`
admissible results. That was wrong twice over. The pool holds what it holds: a
full pool still has a *worst* member, and the only way to replace it is to keep
measuring; stopping at the fill level means the ranking freezes at whatever the
first sweep happened to find. And the stop counted results, not admissions — with
`MaxPerPool` capping each address pool, a sweep of 110 probes collected 32
admissible results, admitted 14, and left the pool at 15 of 32. "Stocked" was
never actually true.

The cost of not stopping is real and belongs in the open: one scan at intensity 1
probes ~6000 candidates, which on a measured domestic path is about six minutes
and a few hundred megabytes daily. That is why the budget exists, why
`cf.patrol_intensity` scales it, and why it is the first thing to lower when a
relay's uplink is metered. The default capacity is 64 and `MaxPerPool` stays 4,
so a pool with fifteen reachable ranges can hold sixty addresses.

## Consequences

- Pool quality improves over time instead of freezing at the first sweep. A new
  best address found in hour 40 displaces the worst, which is the point of
  measuring at all.
- A scan now costs its whole budget every time, so the probe bill scales with
  `patrol_intensity × scan_interval` rather than with how healthy the path is. A
  bad path no longer costs *more* than a good one — it costs the same, which is
  the more predictable arrangement.
- `Initialize` keeps its early stop at `SeedCount`: startup latency is the one
  place where "good enough now" beats "complete later".
