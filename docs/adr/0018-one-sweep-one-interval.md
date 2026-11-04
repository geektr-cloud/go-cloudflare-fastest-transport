# One sweep, one interval

The engine used to run three scheduled jobs — scan, patrol, recruit — each with
its own interval, volume knob and stop rule. Two of those knobs (a budget and a
fill-level early stop) were added, removed and re-added inside a single day,
which is the signal that the shape was wrong rather than the values.

It is now two things:

- **One opening sweep.** It probes addresses from the traversal until
  `Intensity × len(blocks)` consecutive probes fail to improve the pool. Nothing
  else bounds it: not the pool's fill level, not a budget, not a schedule.
- **One steady state.** One probe per `Interval`, sleeping after each probe (not
  a ticker, so a slow probe cannot make the next one late by more than itself).

Patrols stay, on their own two intervals, and **preempt** both: the sweep and the
steady state take a probe slot per probe, a patrol takes every slot for its whole
pass. Go's `RWMutex` supplies the priority — a waiting writer blocks new
readers — so a stream of probes cannot starve a patrol.

## Why "did it improve" is the stopping rule

Improvement is the pool's answer, not the probe's: a measurement counts only if
it grew the pool or raised its worst score. That has three consequences worth
stating:

- The sweep is self-tuning. A good path keeps finding improvements and runs long;
  a converged pool finds none and the sweep ends after the same number of
  attempts either way.
- The cost no longer depends on how bad the link is. A failing path produces no
  improvements, so it stops on the same count as a healthy one.
- "The pool is full" is not a stopping rule. A full pool still has a worst
  member, and only a fresh measurement can replace it.

## Why intensity is a fraction

`Intensity` (default `0.13`) multiplies the number of `/24`s in the block list,
not an absolute probe count. The component is meant to be reusable: 0.13 means
~303 attempts against Cloudflare's 2334 blocks, and a handful against a list of
three subnets in one region. An absolute number would be wrong for one of them.

## The traversal

`GetNextIP()` is the only interface the sweep and the steady state use. It walks
every `(block, host)` pair exactly once per cycle with no repeats and no gaps:

	block  = blocks[perm(len(blocks), pindex)]
	offset = perm(252, poffset + pindex)

The offset depends on **both** counters. If it depended only on `poffset`, every
block in one round would be probed at the same last octet, and since a sweep is
bounded by patience rather than by a full round, the opening pool would be built
from a single octet's worth of behaviour. Depending on `pindex` too means
consecutive probes are unrelated, while the coverage proof still holds: for a
fixed block, `poffset` supplies `252` consecutive arguments to a bijection.

The traversal is deliberately unaware of scans, sweeps and pools. A caller hands
it a block list and a seed; nothing else about it changes when the caller does.

## Consequences

- `cf.intensity` and `cf.interval` replace five keys. Nothing deployed had set
  any of them.
- Nothing about the cursor is persisted: a restart starts a new cycle with fresh
  parameters, which is *better* than resuming — a different order explores
  different ground instead of repeating the same prefix.
- At 1 probe per 10 s, a full Cloudflare cycle (2334 × 252 = 588,168 addresses)
  takes 68 days. That is a deliberate trickle, not an oversight: the pool is
  refreshed by patrols, and the traversal is the long-tail discovery path.
