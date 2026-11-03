# Persist a candidate snapshot so a restart does not start from nothing

Every restart begins with empty pools, and filling them means exploring the
published address ranges — sixteen CIDR samples, each latency-probed, before the
first request can be served through an optimised edge. Until that finishes the
relay serves unoptimised, which is the exact situation the engine exists to
avoid.

So the pools' top N entries are written to `cf-candidates.csv` every hour and on
shutdown, and a restart measures those addresses instead of exploring ranges.
With no file, the engine resolves the bootstrap host (`cf.bootstrap_host`,
defaulting to the upstream hostname) and uses the result as the candidate list.

## What is and is not persisted

Only candidates. Scores are written because an operator reading the file should
see something meaningful, but they are **not trusted on load**: every candidate
is measured again before it is admitted. A score is an opinion about a moment,
and a restart is a different moment — the address may still answer while its
throughput has collapsed, or vice versa.

The DNS fallback exists for the same reason from the other side: a hostname
resolves to whatever Cloudflare currently considers appropriate for this
resolver, which is a far better prior than one random IP per subnet. It costs one
lookup and needs no file.

## Considered Options

**Trust the stored scores for an instant warm start.** Rejected: it saves a few
seconds and risks serving on a ranking that may be hours or days old, with
nothing distinguishing a fresh score from a stale one.

**Persist nothing, always explore.** Rejected: it makes every restart pay the
full exploration cost, and a restart during bad network conditions leaves the
relay degraded for as long as the maintenance loops take to recover.

## Consequences

- Every restart pays for at least one probe per candidate. With `TopN` of 3 per
  pool that is single digits, versus sixteen for a cold exploration.
- The snapshot is a hint, not a dependency: a stale, corrupt, or absent file
  degrades to the DNS list, and from there to range exploration. Each step is
  logged, so "why did startup take eight seconds" has an answer.
- An empty snapshot is never written. A zero-byte file would load as a warm
  start with no candidates, which is worse than loading nothing at all.
- The write is atomic (temp file plus rename): a crash mid-write must not leave a
  file that loads as "half the addresses vanished".
