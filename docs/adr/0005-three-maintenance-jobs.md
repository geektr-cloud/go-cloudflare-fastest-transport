# Split maintenance into scan, patrol and recruit instead of one refresh

The previous design had a single `Refresh()` that regenerated the whole pool from
scratch: ~6000 candidate IPs, TCP-pinged four times each, then the top 125
HTTP-pinged, then the best 25 kept. It was expensive, it was atomic — the pool
was either the old list or a completely new one, never a mixture — and it threw
away every per-IP measurement in the process, so the survivor of a refresh was
as measured as an IP that had never been probed.

Three jobs were hiding inside it, with different cost profiles and different
reasons to run:

- **Scan** explores address pools for IPs worth holding. Expensive per useful
  result, runs rarely.
- **Patrol** re-measures what is already held. Cheap, must cover everything, or
  the scores in the pool become fiction.
- **Recruit** is a small scan aimed at replenishment. Cheap, runs often.

## Consequences

- A scan never replaces the pool. It *offers* results, and the pool applies its
  own minimum score and capacity. There is no atomic swap, so a bad scan degrades
  the pool gradually instead of replacing it wholesale.
- The jobs have an order at startup: one scan first, then the periodic loops
  ([ADR-0014](0014-explore-before-maintaining.md)). Exploring before maintaining
  is what turns a bootstrap-sized pool into a measured one.
- Patrol re-measures every member, not a sample of them. With a small pool the
  cost is bounded, and a sampled patrol would leave stale scores in place while a
  stale entry competes for selection against fresh ones.
  *(Amended by [ADR-0009](0009-patrol-intensity.md): a patrol also explores the
  address pools, and that half is scalable. The member pass stays complete.)*
- Initialization is not a special case of scan: it has a different success
  condition (enough entries to open the transport) and is allowed to block
  startup, which a background scan must never do.
