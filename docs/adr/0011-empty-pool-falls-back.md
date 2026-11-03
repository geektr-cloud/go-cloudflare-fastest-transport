# An empty pool routes by DNS instead of failing

When a transport has no member to select, `RoundTrip` uses a plain
`http.Transport` — ordinary DNS routing — rather than returning an error.

The alternative was tried against reality and it is indefensible: on a host whose
Cloudflare path was uniformly slow, every candidate measured but none cleared the
latency floor, and the relay answered `502` for **every** request, including its
own startup fetch of the mirror manifest. It stayed that way until a background
scan happened to admit something. A measurement gap had become a total outage.

The trade-off is honest: DNS routing is not accelerated, and it may well reach
the same edge a good pool would have chosen. That is the correct failure mode —
the relay is a proxy, and the only thing it must never do is stop proxying because
it could not decide *how* to proxy.

## Consequences

- `Initialize` still reports `ErrNoCandidates` when nothing clears the floor, so
  the operator sees `edge selection not ready` in the log instead of a pool of
  zero reported as success.
- The fallback is invisible per request: adding a log line to `RoundTrip` would
  make an outage print once per request. The pool endpoint
  (`/.mirror-relay/pool`) is where a silently empty pool is diagnosed.
- A permanently empty pool is a configuration problem (usually a floor set
  higher than the best reachable latency), not a code problem, and the relay
  keeps serving while it is being fixed.
