# Cloudflare Edge Selection

Selects which Cloudflare anycast IP to send traffic through, from a specific
network vantage point. There is no "true" fastest IP — only the fastest one
*from here, right now* — so every concept below is about measuring and
ageing an opinion, not about discovering a fact.

## Language

### Pools

**Block**:
One measured CIDR range: the shape of the candidate space, not a unit anything
is keyed by.
_Avoid_: subnet, range, segment

**Address pool**:
One `/24`. It is the identity of a `ScoredIP` and the unit the traversal walks —
small enough that "how do these addresses behave" is a meaningful question.
_Distinct from_ the transport pools below, which hold IPs already measured.
_Avoid_: block, subnet, group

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

**Traversal**:
The block list walked as `(block, host)` pairs, each visited exactly once per
cycle. It is the only thing that knows where the search has been; callers ask it
for the next address and nothing else.
_Avoid_: iterator, sampler, cursor

**Sweep**:
An unbounded-looking run of probes that ends when the pool stops improving. It
is how a newly started process turns a handful of seeds into a pool.
_Avoid_: scan, crawl, full pass

**Patience**:
How many consecutive probes without an improvement end a sweep. Expressed as a
fraction of one full traversal cycle, so the same value means "a large slice of
the space" for a big block list and "a few addresses" for a small one.
_Avoid_: intensity, budget, limit

**Improvement**:
A measurement that grew the pool or raised its worst score. Anything else —
a failure, a slow address, a worse address — is not, which is what makes the
stopping rule independent of link quality.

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
deprioritised. Sweeps and patrols produce entries that fail this test all the
time; that is the mechanism by which a bad IP leaves the system.
_Avoid_: threshold, cutoff

**Penalty**:
The multiplicative reduction applied to a score when a request through that IP
fails. A penalty is an *observation*, so it is discarded when the network gate
is closed — otherwise an outage on this host would silently demote every
healthy IP.
_Avoid_: error count, failure counter

**Body failure**:
A non-cancellation error while reading a selected edge's response body, or an
`EOF` before its known body length. One response contributes at most one body
failure. HTTP status and downstream digest or cache errors are not body
failures.
_Avoid_: request failure, origin error

**Edge quarantine**:
Temporary exclusion of one `(address pool, IP)` from transport selection after
body failures within a sliding window. Expiry does not itself end quarantine;
a later successful probe accepted by the pool does. This is engine-local
observation state, not a pool score, a global ban, or a consecutive-failure
counter.
_Avoid_: ban, cooldown, removal
