# Keep this as a standalone module, not a vendored subpackage

This code is a general Cloudflare edge-selection engine: nothing in it is about
mirroring, mirrors, relays or HTTP proxying. It is already published at
`github.com/geektr-cloud/go-cloudflare-fastest-transport` and has consumers
beyond this repository, including its own `cf-tunnel` CLI.

Copying it into the monorepo as an ordinary package would make it unreachable
for those consumers and would force every change through a monorepo review cycle
first. Keeping it a nested module under `tools/relay/cft/` lets it be developed
alongside its main consumer while remaining importable on its own terms.

## Consequences

- It has its own `go.mod`, its own CI (or none), and its own release cadence.
  Changes that need to land in the relay must be tagged before the relay can pick
  them up, unless the relay pins a pseudo-version.
- The relay's `go.mod` will reference a version of this module, **not** a
  `replace` directive. A `replace` pointing at `./cft` works locally but breaks
  the Docker build's layer caching (`COPY go.mod go.sum` happens before the
  source exists) and makes `go mod tidy` behaviour depend on the working tree.
- Sharing types between relay and engine goes through the published package
  boundary. If the relay needs an internal detail, that is a signal the detail
  should be exported deliberately rather than reached into.
