# Cloudflare Edge Selection

Selects which Cloudflare anycast IP to send traffic through, from a specific
network vantage point. There is no "true" fastest IP — only the fastest one
*from here, right now* — so every concept below is about measuring and
ageing an opinion, not about discovering a fact.

## Language

### Pools

**CF address pool**:
One Cloudflare CIDR block, identified by the integer form of its network
address. The unit that is *sampled*: you pick IPs out of it by random draw.
_Distinct from_ the transport pools below, which hold IPs already sampled.
_Avoid_: subnet, range, segment

**Transport pool**:
A bounded collection of `ScoredIP` entries that a transport selects from. There
are two, with different notions of "good": **low-latency pool** and
**high-speed pool**.
_Avoid_: cache, list, set

**ScoredIP**:
One candidate IP together with the address pool it came from and its current
score. Identity is `(address pool, IP)` — deliberately *not* the transport pool,
because the same IP may sit in both transport pools at once under different
scores.
_Avoid_: node, entry, record

**Score**:
A single number where larger is better. Its unit follows the pool: the reciprocal
of milliseconds for the low-latency pool (`1e6 / ms`, so it never saturates and
halving it is the same step as doubling the latency), bytes per second for the
high-speed pool. Scores from the two pools are never compared. Every score in a
pool is a real measurement — an entry that has not been measured is not in the
pool.
_Avoid_: weight, rank, rating

**Fallback transport**:
Plain DNS routing, used when a transport pool has no member to select. It is not
accelerated, but it is why a measurement gap is not an outage.
_Avoid_: direct mode, passthrough

### Measurement

**Probe**:
One measurement of one IP — a latency probe or a speed probe. A probe produces a
score or nothing; a failed probe is a measurement, not an absence of one.
_Avoid_: ping, test, check

**Network gate**:
The global "is this host's network up at all" verdict, refreshed every few
seconds against a configurable reachability target. While the gate is closed,
probe results are **discarded rather than recorded** — a failed probe through a
broken local network says nothing about the IP.
_Avoid_: health check, connectivity monitor

**Scan**:
Sampling CF address pools and probing what comes out, to feed the low-latency
pool. A scan is how IPs enter the system.
_Avoid_: crawl, sweep, discover

**Patrol**:
Re-measuring every member of both transport pools to refresh their scores. Its
cost is bounded by pool capacity, so it is cheap and frequent. It is serialised
against recruit.
_Avoid_: refresh, recheck, monitor

**Patrol intensity**:
The ceiling on how many candidates one scan may probe, relative to the number the
pre-rewrite pool manager generated (one per `/24`, ≈6k): `1` allows that volume,
`0.5` allows half, capped at 4. A ceiling, not a quota — a scan stops once the
pool is stocked.
_Avoid_: effort, level, rate

**Scan budget**:
The candidate count a scan is allowed to spend, derived from patrol intensity.
Distinct from the scan's cost, which is usually far below its budget.

**Recruit**:
A small, frequent scan aimed at replenishing the pools rather than exploring
all address pools. Recruits are judged on their own merits: an IP rejected by a
previous patrol may be recruited again if it now scores well enough.
_Avoid_: refill, top-up

**Initialization**:
The one-time bootstrap before the transport is returned: measure a candidate
list, keep enough latency results to seed the low-latency pool, then speed-probe
the best of those into the high-speed pool.
_Avoid_: warmup, preload, bootstrap

**Candidate snapshot**:
The persisted list of IPs a previous run was serving through, used as the
initial candidate list for the next run. It carries scores for the benefit of a
human reading it; they are never trusted, and every candidate is measured again.
_See_: docs/adr/0008-candidate-snapshot.md

**Bootstrap host**:
The hostname resolved to produce a candidate list when there is no usable
snapshot. Usually the upstream name clients themselves use.
_Avoid_: seed host, fallback host

### Selection

**Top-N**:
The N highest-scoring members of a transport pool. Selection never reaches
outside Top-N.
_Avoid_: candidate set, elite

**Minimum score**:
A per-pool floor. An entry scoring below it is discarded outright, not merely
deprioritised. Scans and patrols produce entries that fail this test all the
time; that is the mechanism by which a bad IP leaves the system.
_Avoid_: threshold, cutoff

**Penalty**:
The multiplicative reduction applied to a score when a request through that IP
fails. A penalty is an *observation*, so it is discarded when the network gate
is closed — otherwise an outage on this host would silently demote every
healthy IP.
_Avoid_: error count, failure counter
