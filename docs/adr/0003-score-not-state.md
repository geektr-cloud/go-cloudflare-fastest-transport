# Rank by score and discard by floor, rather than tracking IP health state

An IP has no lifecycle. It has a score. Selection takes the top N scorers at
random; anything below the pool's minimum score is dropped. There is no
`active`/`degraded`/`quarantined` state machine, and no IP is "banned" for
having failed.

State machines were the obvious alternative and we rejected them: network
quality is non-stationary on a scale of minutes (office-hours congestion in one
interconnect, evening peak in another), so any explicit state needs its own
timers, its own escape hatch, and its own way of being wrong. A score that
decays on failure and recovers on the next accepted probe gets both behaviours
from one number, and a failed IP leaves the Top-N on its own.

## Consequences

- Failure handling is a **penalty**: a multiplicative reduction applied to the
  existing score when a request through that IP fails, not an increment on a
  counter. The penalty is one observation among many and is subject to the same
  network gate as any probe (see ADR-0002).
- Because a low score only means "not in the Top-N", recovery requires no
  admission step: a patrol that finds the IP healthy again restores its score,
  and it competes on equal terms the moment it is accurate.
- An IP rejected by the minimum score is gone from that pool, but a later
  **recruit** that samples it again may re-admit it. Recruits judge an IP on the
  score they just measured, not on its history — so there is no cooldown list
  and nothing to grow unbounded.
- There is no separate failure counter to keep consistent with the score, so
  there is exactly one number that can be wrong.

*Amended for response-body failures by [ADR-0019](0019-body-failure-quarantine.md):
that narrow case adds bounded engine-local quarantine, requires a post-expiry
successful probe accepted by the pool for recovery, and leaves the pool itself
score-only.*
