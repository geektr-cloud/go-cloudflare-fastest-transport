# Quarantine body-failing edges until a post-expiry probe is accepted

A successful `RoundTrip` establishes only that the selected edge delivered
response headers. A stalled or broken body can still make the exchange unusable,
and repeated failures on that path need a stronger response than another score
penalty. This decision adds body-failure observation and edge quarantine without
restoring v0.2's global consecutive-failure ban.

## Attribute only the selected network path

After a selected transport returns a response, the engine wraps its body and
retains the selected `ScoredIP` value. A non-cancellation `Read` error is one
body failure. An `EOF` before a known `Content-Length` is also one body failure.
The wrapper preserves the reader's `(n, err)` result, including `n > 0` with an
error, and records at most one failure per response. Responses without a message
body, including HEAD and 304 responses, do not use their representation length
as an expected body length.

Request-context cancellation is not an edge observation. Closing a body without
a pending read is not one either. A close that interrupts a pending read while
the request context remains active **is** attributable: the relay's upstream
watchdog uses exactly this mechanism to abort a stalled network body. The
wrapper therefore cannot use "Close was called" as a blanket exclusion.

HTTP status is not a body failure when the body completes normally. Digest and
cache errors produced by downstream relay components never pass through the
inner network body and are not attributed to the IP.

## Use a bounded engine-local state machine

Each body failure first receives the existing score penalty and is discarded,
penalty included, when the network gate is closed. With the gate open, two body
failures for one `(PoolID, IP)` within a sliding five-minute window quarantine
that identity for fifteen minutes. These are not consecutive failures: ordinary
successful requests do not reset the window. One response still contributes at
most one observation.

This differs from v0.2 in scope and mechanics:

- identity is one `(PoolID, IP)`, not a global IP ban;
- score ranking remains in the pure-data pool, while failure history and expiry
  live in a separate engine component;
- no IP is removed merely because it is quarantined, and patrol continues to
  measure pool members;
- the component starts no per-IP timer or goroutine, and its records are bounded;
  expired observations, records for removed entries, and expired quarantines for
  entries no longer held are pruned.

`Config.FailureWindow`, `Config.FailureThreshold` and `Config.Quarantine` expose
the defaults. Zero selects them. A negative window or quarantine duration
disables quarantine without disabling score penalties; a negative threshold is
invalid. `Config.Now` injects the clock for deterministic tests.

## Report definite failures outside the body wrapper

An outer relay watchdog can detect `low_progress`, or detect `read_idle` only
after a successful `Read` returned, without `observedBody` receiving an error.
`Engine.ReportBodyFailure(edge)` is the reporting seam for those definite body
failures. It uses the same gate check, health observation and score penalty as
the wrapper. Timer interruption that closes a pending inner read is already
attributed by `observedBody`; the caller must not report that failure again.
More generally, the caller owns duplicate avoidance for every external report.

An invalid or empty IP is a safe no-op. An identity held by neither transport
pool is also ignored and creates no health state. `Edge` deliberately carries
no latency/speed transport identifier. If both pools hold the same
`(PoolID, IP)`, both therefore receive the ordinary penalty while health records
exactly one failure. Penalizing both is the conservative interpretation of an
identity-only report; it does not create pool membership or duplicate the
quarantine observation. Quarantine duration and recovery rules are unchanged.

## Require a successful, pool-accepted probe after expiry

Quarantine does not end when its timestamp passes. Expiry only makes recovery
possible: a later successful probe whose score is accepted by the pool releases
the edge. A below-floor or capacity-rejected probe returns `Push=false` and
leaves quarantine in place, even when the same identity remains in the other
transport pool. A successful, accepted probe before expiry updates the score but
leaves selection exclusion in place. A measurement behind a closed network gate
never releases quarantine. Because patrol still covers quarantined pool members,
it supplies the recovery measurement without a second probing system.

## Keep retries inside Top-N

Selection filters quarantine and request-local exclusions **inside Top-N**. It
never reaches a lower-ranked member to avoid an exclusion. A request context can
carry `Edge` exclusions and a `SelectionObserver`; the observer receives a value
containing `PoolID` and `IP`. Observers compose in registration order, each
callback panic is recovered independently, and a nil observer disables
observation on the returned context.

An ordinary empty pool retains DNS fallback. If a request carries exclusions and
every Top-N member is excluded or quarantined, selection returns
`ErrNoAvailableEdge`: DNS fallback could silently choose the edge that just
failed. Without exclusions, having no eligible measured member retains the
ordinary DNS-fallback behaviour. `QuarantinedEdges` and `IsQuarantined` expose
read-only state for a consumer's pool snapshot.

## Consequences

- Body failures now affect both immediate ranking and temporary eligibility.
- Recovery always requires fresh evidence, never elapsed time alone.
- The pool package remains free of clocks, timers and quarantine fields.
- Consumers have the selection and exclusion hooks needed for bounded retries.
  Relay retry wiring is a separate integration step, not part of this decision's
  implementation in the engine module.
