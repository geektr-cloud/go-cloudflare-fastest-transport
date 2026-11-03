# Start explores before it maintains

`Start` runs one full scan synchronously, then starts the periodic jobs. The
scan therefore happens immediately after initialization, and the first patrol is
one patrol interval after the scan finishes, not one interval after startup.

## Why

`Initialize` is deliberately cheap: it resolves the bootstrap host, samples the
ranges just enough to gather `SeedCount` results, and returns. That is the right
trade for startup latency, but it leaves the pools holding a handful of
addresses — ten, on a measured deployment — chosen from whatever the snapshot
and DNS happened to offer.

Deferring exploration by a full `scan_interval` means running for an hour on that
bootstrap pool. That hour is the worst one to be wrong about: a process that
just started is the one most likely to be restarted (deploy, crash loop, an
operator poking at it), and a restart resets every ticker, so a relay that
restarts more often than `scan_interval` never scans at all. This is not
hypothetical — a relay that had been restart-looping had performed literally
zero scans.

The patrols wait for the mirror-image reason. A patrol re-measures the members
the pool already holds; with ten bootstrap members it has almost nothing to
maintain, and running it during the scan means two bulk measurements competing
for the same links, which is exactly what the patrol/recruit lock exists to
prevent. Explore first, then maintain what exploration found.

## Consequences

- Time from process start to a fully explored pool is `Initialize` + one scan
  (measured: 12s + a few minutes on a path where most candidates fail), instead
  of `Initialize` + `scan_interval`.
- The first scan competes with live traffic, because it starts immediately while
  clients may already be connecting. A 5-minute patrol would have competed
  anyway; this at least happens once rather than every hour from a bad starting
  point.
- `Start` blocks for the duration of that scan. It is already called in its own
  goroutine and honours cancellation, so `Close` still returns promptly.
- The scan logs one line when it finishes (`scan: P probed, N responded, K
  admitted in Xs (latency=… speed=…)`). `probed` is reported instead of the
  budget, because the budget is a ceiling: a healthy path issues a few hundred
  probes against a six-thousand budget, and printing the budget reads as if they
  had all been spent. Without the line "did the scan run" is unanswerable from
  outside, and this ADR is precisely about when it runs.
