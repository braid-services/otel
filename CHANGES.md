# Changes

Each release says what broke and how to move, what was added, and what was
fixed. A change to the names of spans, metrics or attributes, or to what
they count, is a break: dashboards and alerts read them.

## v0.1.0 (unreleased)

### Fixed

- The link counters, `braid.link.messages` and `braid.link.bytes`, forgot
  a peer `Node.Info` listed no more, as it does once a link breaks and the
  node does not back off from the peer, and counted it from 0 when it came
  back: they went back, which backends read as a reset. A peer's counters
  are now kept for as long as `Observe`'s registration.
