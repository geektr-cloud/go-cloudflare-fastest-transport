# A refusal is not a measurement

A probe records a score only when the request produced a response. It now also
requires that the response not be a **4xx**: an edge answering 403 has refused
the zone, and scoring it is worse than failing to measure it.

## How this surfaced

Two independent lines of evidence converged:

- `cmd/cf-ranges` (strictly 200) reported `198.41.128.0/17` at 0/128 and
  `108.162.192.0/18` at 0/64, while `104.16.0.0/13` answered at 61%.
- Following up by hand from three vantage points (a mainland relay, a local LAN
  relay, and an overseas server) gave identical results: every sampled address in
  those blocks answers `403`, `162.158.0.0/16` and `172.68.0.0/14` do not answer
  at all, and `104.16.0.0/14` / `162.159.81.0/24` answer `200`.

So the blocks are uniformly one thing or the other, and the 403s were being
admitted to the pools as fast, healthy edges. That is the origin of the
`upstream returned 403 Forbidden` failures seen at relay startup: the transport
had picked an edge that answers 403 for the zone it was asked to proxy.

## Decision

`rejectsZone` covers 400-499 and both probe kinds consult it.

Only 4xx is rejected. A 5xx means the zone's origin failed, not that the edge
refused it; disqualifying every edge during an origin outage would empty the
pools at the moment they are most needed. 3xx is accepted, because a redirect is
a served response and `cf.latency_url` may legitimately point at a URL that
redirects.

## Consequences

- The pool can only hold edges that actually serve the zone, so "fast" implies
  "usable".
- If the measurement URL itself starts answering 4xx for everything (a WAF rule
  matching the probe's user agent, say), every probe fails, the pools drain, and
  transports fall back to plain DNS routing (ADR-0011). Degraded and visible in
  `.mirror-relay/pool`, rather than quietly poisoning the ranking.
- The range list and this check are complementary: the list stops spending
  probes on blocks that can never answer, the check stops admitting the ones
  that answer with a refusal.
