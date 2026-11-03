# Gate probes on a reachability target, and discard results taken behind a closed gate

Every latency and speed score is an opinion about *a Cloudflare IP as reached
from this host*. When this host's own network is down, the opinion is about the
outage instead: every probe fails equally, every score collapses, and a patrol
run during a five-minute local outage would evict the entire pool. So a small
watchdog probes a configurable reachability target (default `223.5.5.5`) every
few seconds and holds a single `open`/`closed` verdict. While closed, probes are
skipped and any result that still arrives is **discarded rather than recorded**.

The gate does *not* gate traffic. A traceroute to `223.5.5.5` and a route to a
Cloudflare anycast prefix are different paths, and blocking request handling on a
third-party DNS resolver's reachability would turn a measurement convenience
into an availability dependency.

## Consequences

- The gate's purpose is measurement hygiene, not failure detection. It is
  expected to be wrong sometimes, and being wrong costs a delayed measurement.
- The **penalty** applied when a request through an IP fails is *also* an
  observation about the IP, so it is discarded too while the gate is closed.
  Without this, a local outage would demote every healthy IP by a few percent,
  and repeated outages would erode the pool from the inside with no bad IP
  anywhere near it.
- "Discarded" means the entry keeps its previous score. Closing the gate must
  never be worse for the pool than not probing at all.
