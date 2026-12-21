# Changes

Each release says what broke and how to move, what was added, and what was
fixed. A change to the names of spans, metrics or attributes, or to what
they count, is a break: dashboards and alerts read them.

## v0.7.0 (2026-12-21)

The API, the names of spans, metrics and attributes, and what they count
are unchanged. When a process exits with mail still queued, expect dead
letters and failed calls rather than another handler run.

Requires Go 1.27.5 and [proc v0.7.0](https://github.com/braid-services/proc/releases/tag/v0.7.0).
`Receive` now reports an exit before queued mail. To finish queued work,
ask the process to stop with a message rather than calling `Exit`.

```sh
go get braid.services/otel@v0.7.0
```

## v0.6.0 (2026-12-16)

The names of spans, metrics and attributes are unchanged. Check alerts
that depend on call errors, duration or traffic when links are replaced.

Requires [proc v0.6.0](https://github.com/braid-services/proc/releases/tag/v0.6.0).
Its wire is compatible with v0.5.0, but `proc.Info` now contains a slice.
Compare individual fields and use `proc.PID` rather than `proc.Info` as a map key.

```sh
go get braid.services/otel@v0.6.0
```

### Changed

- A reply of the wrong type now fails the call span and records
  `error.type=type` on it and on `braid.call.duration`. This needs
  [proc's reply check before Done](https://github.com/braid-services/proc/commit/ca25cf5d0ca74a1e2d6de91cf823549076ce09b0).
- `braid.call.duration` and `braid.process.duration` exclude the work
  their hooks do to start and end spans.
- `braid.link.messages` and `braid.link.bytes` count replacement links
  even at the same instant when the peer, session or dial changed. A
  new series no longer pushes an older one into the SDK's overflow.
  This prevents spurious positive or negative deltas on idle links.
- Custom propagators now receive OpenTelemetry's `propagation.MapCarrier`.
  Its `Keys` are in no particular order. If order matters, sort the
  returned slice with `slices.Sort`.

## v0.5.0 (2026-12-12)

For braid.services/proc v0.5.0, whose wire is new: a cluster moves to it
all at once. The API and the names of spans, metrics and attributes are
v0.4.0's, but some count otherwise.

```sh
go get braid.services/otel@v0.5.0
```

### Breaking

- Requires braid.services/proc v0.5.0. proc v0.5.0 changed the wire: a
  node of proc v0.5 and one of an earlier release refuse each other's
  links. Stop the cluster and start it again on v0.5, or start v0.5
  nodes as a cluster of their own and move the work to it. [proc's
  notes](https://github.com/braid-services/proc/blob/v0.5.0/CHANGES.md#v050-2026-12-12)
  list what else it breaks.
- `braid.mailbox.wait`, the histogram and the span attribute, is what
  proc v0.5.0 measures: the wait of the batch a process took the message
  in, from when the batch's first message was queued until it was taken,
  and the same for each message of the batch. It was the message's own.
  A process that keeps up takes one message at a time, whose wait is
  exact; of one that falls behind, the waits read longer for a batch's
  later messages, or shorter by the time spent on those before them, so
  an alert on them may want another threshold.
- `braid.dead_letters` counts a message or a call to a process of a node's
  earlier incarnation on the node that sent it, where proc v0.5.0 finds
  that the process is gone, and no longer on the node it was for. Its
  reason is `noproc`, as before.
- A message or a call to a process of a node that has restarted, sent while
  the link to the node's earlier incarnation is still up, fails on the
  sending node with proc v0.5.0: its span ends with an error, `error.type`
  is `noconnection`, as it is in `braid.call.duration` for a call, and no
  node counts a dead letter. The old node used to count one, `noproc`, and
  to answer a call with that.

## v0.4.0 (2026-12-10)

For braid.services/proc v0.4.1, whose wire is v0.4.0's: a cluster moves
to it all at once. The API and the names of spans, metrics and
attributes are v0.2.1's. From this release, otel's minor version is
proc's, and there is no v0.3.

```sh
go get braid.services/otel@v0.4.0
```

### Breaking

- Requires braid.services/proc v0.4.1. proc v0.4.0 changed the wire: a
  node of proc v0.4 and one of an earlier release refuse each other's
  links. Stop the cluster and start it again on v0.4, or start v0.4
  nodes as a cluster of their own and move the work to it, as [proc's
  notes](https://github.com/braid-services/proc/blob/v0.4.0/CHANGES.md#v040-2026-12-10)
  say.

## v0.2.1 (2026-12-09)

The names of spans, metrics and attributes are unchanged.

```sh
go get braid.services/otel@v0.2.1
```

### Added

- `Hooks` sets proc's `OnContext` to `Extract`, so a message's context,
  `Msg.Context`, which braid.services/actor v0.3.0 hands its handlers,
  carries the span handling the message (I16): a span a handler starts
  from its `ctx` is that span's child, with no `Extract`.
- Requires braid.services/proc v0.3.0, which has `OnContext`.

## v0.2.0 (2026-12-08)

For braid.services/proc v0.2.0, whose `Hooks` is a struct of funcs. The
names of spans, metrics and attributes are unchanged.

```sh
go get braid.services/otel@v0.2.0
```

### Breaking

- `Hooks` no longer implements proc's `Hooks`: its `Hooks` method returns
  them, for a node's `Config.Hooks`. Its `OnSend`, `OnReceive` and other
  hook methods are unexported. To move:

  ```go
  // before
  node, err := proc.NewNode(proc.Config{…, Hooks: hooks})
  // after
  node, err := proc.NewNode(proc.Config{…, Hooks: []proc.Hooks{hooks.Hooks()}})
  ```

- Requires braid.services/proc v0.2.0.

## v0.1.1 (2026-12-06)

### Changed

- `Hooks.Inject` merges what the hooks' propagator writes for ctx over
  the metadata ctx carries, as proc merges, and no longer writes the
  propagator's other fields blank: a process's sends keep the baggage it
  inherited when ctx has none. A field the propagator writes nothing for
  keeps what ctx or the process carried: a new root keeps an older
  trace's `tracestate`, and baggage taken out of ctx still leaves as the
  process inherited it.
- A propagator's key left blank in a send's metadata, by the application
  or as inherited, leaves as it is: sends dropped it.

## v0.1.0 (2026-12-06)

The first release of `braid.services/otel`: OpenTelemetry for
braid.services/proc. A span for every send, call and handled message,
chained across processes and nodes through the messages' metadata, and
metrics keyed by process label.

It is pre-1.0: a minor release may break the API or the names, and its
notes say how to move. It requires proc v0.1.0.

### Moving from floatdrop/grpcproc/otel v0.17.0

The package is `github.com/floatdrop/grpcproc/otel` at v0.17.0, the
release that goes with grpcproc v0.17.0, moved onto proc. To move:

- **Imports.** Import `braid.services/otel` where you imported
  `github.com/floatdrop/grpcproc/otel`; its package is `procotel`, where
  it was `grpcprocotel`. braid.services/proc replaces grpcproc, whose own
  moves [its notes](https://github.com/braid-services/proc/blob/v0.1.0/CHANGES.md)
  list. `New`, its options, `Observe` and `Extract` are as they were.
- **Names say `braid`.** Every metric and attribute named `grpcproc.` is
  named `braid.`: `braid.messages.sent`, `braid.label`, and so on, which
  the Prometheus exporter writes `braid_messages_sent_total`,
  `braid_label`. Spans say `messaging.system=braid`, and those of a `Down`
  and an `Exited` are `process proc.Down` and `process proc.Exited`. The
  instrumentation scope is `braid.services/otel`. Change dashboards,
  alerts and Views to match.
- **A call's span says `messaging.operation.type=send`**, which
  OpenTelemetry's messaging conventions define, where it said `call`;
  every span says `messaging.operation.name`, `send`, `call` or
  `process`, and a call's is a client span, as before.
- **`Carrier` is gone.** `Hooks.Extract` reads a message's span, as
  before, and the new `Hooks.Inject` writes a ctx's span into the
  metadata a send carries, with the hooks' own propagator.
- **`ObserveLeader` is gone**, with `AttrCluster` and `AttrRole`: braid
  has no leader module yet, and its gauges come with it.
- **`ReasonClass` knows proc's reasons**: `killed`, `name lost` and
  `name conflict`, which proc does not have, are classed `error` now, as
  any reason it does not know.
- **`ErrorType` says `stopped`** for proc's `ErrNodeStopped`, which was
  `other`, and for a link failed by it as the node stops, which was
  `noconnection`: alerts on those classes of `error.type` change.
- **`braid.links.up` and `braid.links.down` count sessions**, in
  `{session}`: proc's hooks run when a session with a peer begins and
  ends, not for every link, as their descriptions said.

### Added

- `Hooks.Inject(ctx)`: a ctx whose metadata carries what the hooks'
  propagator writes for it in place of what it carried, so that a send or
  call made with it, from a node or from a process, is its span's child.
  In a handler, start ctx from `Extract` to keep what the message
  carried, its baggage too.

### Fixed

- The link counters, `braid.link.messages` and `braid.link.bytes`, forgot
  a peer `Node.Info` listed no more, as it does once a link breaks and the
  node does not back off from the peer, and counted it from 0 when it came
  back: they went back, which backends read as a reset. A peer's counters
  are now kept for as long as `Observe`'s registration.
- `ErrorType` classes a handler's error as `remote` whatever its text:
  it was classed by any of proc's errors of the same text, as
  `RemoteError` matches them, so a handler that returned `ErrNoProc`'s
  error was `noproc`. `ErrTooLarge`'s text is still `too_large`: proc
  answers with it a reply too large to carry.
- `braid.mailbox.wait`, and the handling span's `braid.mailbox.wait`,
  recorded a wait of 0 for every `Down` and `Exited`, whose wait proc
  does not measure: they record a message's and a call's wait only.
- The descriptions of `braid.messages.sent` and
  `braid.messages.received` say what they count: sends and calls made,
  failed ones included, as proc runs `OnSend` before a call whose ctx is
  done fails; and every item taken from a mailbox, `Down`s and `Exited`s
  included.
