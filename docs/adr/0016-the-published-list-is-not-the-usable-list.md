# The published range list is not the usable range list

The address ranges come from Cloudflare's published `ips-v4`, which is the right
place to start and not enough on its own. Measured from two vantage points, one
published block serves nothing at all:

| range | samples | responded |
|---|---|---|
| 172.64.0.0/13 (published) | — | — |
| ├ 172.64.0.0/14 | 40 | 20-36% |
| └ 172.68.0.0/14 | 85 | **0%** |
| 104.28.0.0/14 (was in v0.2's 104.16.0.0/12) | 85 | **0%** |
| 172.64.228.0/24 (hole in v0.2's enumeration) | 60 | 63% |

A probe pins an address and keeps the real SNI, so "answers nothing" here means
"this address does not serve customer zones for us" — whether it refuses
connections or serves a different zone amounts to the same thing for a transport.

`172.68.0.0/14` is half of the published `172.64.0.0/13` by address count, and
half of that block's weight in the candidate budget. Spending a fifth of every
sweep on addresses that cannot answer is not a rounding error: it is a fifth of
the probes, a fifth of the scan's duration, and it dilutes the sample so that
real ranges get fewer draws.

The pre-rewrite manager had already worked this out. Its list enumerated
`172.64.0.0/17`, `/128/18`, `/192/19`, then the pieces up to `172.67.0.0/16`
instead of the published `/13` — deliberately, and correctly. It only went wrong
at `172.64.228.0/24`, which its enumeration skipped and which answers fine.

## Decision (first pass)

The first pass kept the published list minus one block. The list carries
`172.64.0.0/14`, not the published `172.64.0.0/13`: same
coverage as the old enumeration, expressed as one block, plus the `/24` the old
enumeration missed. `104.28.0.0/14` stays out — it was only ever in the list
because `104.16.0.0/12` contains it.

The candidate count drops from 5956 to 2334, so `patrol_intensity = 1` now means
"one candidate per `/24` of usable space". The old manager's 5955 included the
same dead fifth, so this is closer to what its "~6000 candidates" was worth in
practice.

Three more published /22s measured 0/55 (`103.22.200.0/22`, `197.234.240.0/22`,
`131.0.72.0/22`). They are kept: together they are 12 `/24`s, a quarter of a
percent of the budget, and Cloudflare may well route them for other vantage
points or restore them. Dropping them would save twelve probes a sweep and give
up the chance of a good edge there.

## Consequences

- Every sweep is ~17% shorter for the same pool quality.
- A range list is a measurement, not a copy-paste. `rc` (a throwaway tool) is how
  this was established: sample N addresses per block, count responses.
- This needs re-measuring when Cloudflare changes its list or when a new vantage
  point is added — "dead from here" is not "dead".

## Superseded by a full measurement

Block-by-block patching did not scale: it fixed what a one-off probe happened to
find. `cmd/cf-ranges` now measures the whole published list (every `/24`, TCP
then HTTP 200) and emits the condensed list directly, which is what `pool/`
carries: 2334 of 5956 `/24` blocks, 65 CIDRs. The hand-patched `/14` is inside
that result, arrived at the same way.

The lesson recorded here still holds and is now automated: the published list is
a claim, the measurement is the list.
