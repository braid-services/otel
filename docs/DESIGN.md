# Design

Why procotel is as it is.

## A module of its own

proc imports no metrics or tracing library: its `Hooks` are the one tap.
procotel is the OpenTelemetry side of that tap, in a module of its own, so
that only an application that wants OpenTelemetry compiles it. It needs
OpenTelemetry's API; the SDK and the exporters are the application's
choice.

## The chain forms without a context

A process's handler takes messages from `Receive`, not a
`context.Context` from a caller, so there is no context to thread a span
through. proc carries metadata instead: a message's metadata, as
`OnReceive` returned it, is what the process's own sends inherit while it
handles the message. procotel's `onReceive` puts the handling span
there, and its `onSend` takes its parent from there, so a send made while handling a
message is a child of its handling span, on any node. A handler that
wants spans of its own starts them from the message's context,
`Msg.Context`, which braid.services/actor hands its handlers: the hooks'
`OnContext` is `Extract`, so that context's span is the handling span
(I16). `Extract` does the same for code that has only the metadata.

## Link counters add up links

A node's snapshot gives each link's messages and bytes since it came up,
and a link's counts go when it does, so reporting them as they are would
make a counter fall at every reconnect. `Observe` keeps, per peer and
direction, the link it counted last and its counts then, and adds what
each link carried since. Two links can come up at the same instant.
A change of peer incarnation or session distinguishes them, as does a
new outbound dial even if the inbound link kept the session alive.
A fall in either count also marks a new link. What a link carries
between the last collection and its break is not counted.

A peer's counters stay for as long as the registration: dropping a peer
and taking it up again at 0 would make them go back. With a cardinality
limit the SDK reserves one slot for `otel.metric.overflow` and fills the
others in observation order at each collection. Reporting in first-seen
order keeps a new peer from displacing an old one. Otherwise, even with
no traffic, a series could move in or out of overflow and the SDK would
report a positive or negative delta.

## A handling span's status

A handling span ends with an error status when the process exits other
than normally, its description the reason: a node's `shutdown` too, and a
reason a supervisor or a scheduler gives, as the message's handling did
not finish. The reason class (`ReasonClass`), which tells a dashboard a
`shutdown` from an error, is on `braid.processes.exited`, as the trace
of one message is no place to count exits.

## OpenTelemetry's messaging conventions

The spans follow OpenTelemetry's semantic conventions for messaging where
they apply. `messaging.operation.type` is one the conventions define:
`send` for a send and a call, `process` for handling a message.
`messaging.operation.name` says which proc's operation it was, `send`,
`call` or `process`, and the span's kind tells a call, a client span,
from a send, a producer span. `messaging.destination.name` is where the
message went, a name as `{name@node}`, else the PID. What the conventions
have no attribute for is under `braid.`: the label, the PID, whether the
target is remote, how long a message waited in the mailbox, which is
`ReceiveInfo.Waited`: the wait of the batch the process took it in, exact
for the batch's first message.

## Names say braid

Span and metric names, and attributes the conventions do not define,
start with `braid.`, and spans say `messaging.system=braid`. On a
dashboard beside other libraries' metrics it reads as this project, where
`proc.` would read as the host's processes. The span of a `Down` or an
`Exited`, which no protobuf type names, is `process proc.Down` or
`process proc.Exited`, after the Go type a handler sees.

## What is exported, and why

- **`Hooks`, `New`, `WithMeterProvider`, `WithTracerProvider`,
  `WithPropagator`.** The instrumentation, made once with the providers
  and propagator it uses, the global ones by default, as OpenTelemetry's
  instrumentation libraries are. `Hooks.Hooks` returns proc's `Hooks`
  with a func of its own in each field, which a node's `Config.Hooks`
  lists beside any other taps. The funcs are unexported: a node calls
  them, not the application. A hook proc adds later is a field procotel
  leaves nil until it uses it.
- **`Extract` and `Inject`.** The trace context crosses processes in
  metadata, and only the hooks know the propagator that wrote it.
  `Extract` reads a message's handling span, for a handler's own spans.
  `Inject` merges what the propagator writes for a ctx, its span's trace
  context, over the metadata sends made with ctx carry, from a node or
  from a process, so that a send is a child of a request's span, or of a
  handler's own. It merges, as proc does, and does not replace: a merge
  cannot remove a key, so replacing meant writing every field of the
  propagator, blank where it wrote nothing, and dropping the blanks from
  what a send carries. That lost the baggage a process inherited when ctx
  had none, covered only the fields a propagator lists, and worked around
  proc here. What a merge leaves is a field the propagator writes nothing
  for, kept as ctx or the process carried it: with a span started from
  `Extract`'s ctx it agrees with the span, but a new root keeps the older
  trace's `tracestate`, and baggage taken out of ctx still leaves as the
  process inherited it. If that matters, a merge that can
  remove a key is proc's to give. The carrier they use, proc's metadata
  as a `propagation.TextMapCarrier`, is not exported: an application that
  needs it uses these two, or OpenTelemetry's `propagation.MapCarrier`
  over a fresh `proc.Metadata` it passes to `proc.WithMetadata`, never
  over `MetadataFrom`'s, which proc may share.
- **`Observe`.** The gauges read from a node's snapshots, which the hooks
  cannot count, and the link counters, whose bookkeeping is easy to get
  wrong. It is apart from `New`, as the hooks are made before the node,
  which takes them in its `Config`.
- **`ScopeName` and the `Attr` keys.** The names a View or a test refers
  to from Go: to drop an attribute, say `braid.peer`, or rename an
  instrument.
- **`ReasonClass` and `ErrorType`.** The bounded classes the metrics use,
  for an application's own metrics of the same exits and errors.

## The label is the unit

A process is spawned and exits all the time, so a metric keyed by PID
would grow with every process ever run. Metrics are keyed by label
(`proc.WithLabel`, by default the Go type of its messages), and every other
attribute is bounded: a peer's name, a reason or error class, a message
type. Spans, which a backend samples and stores per trace, carry the PID.

## What went

- **`Carrier`**, proc's metadata as a `propagation.TextMapCarrier`, which
  an application used with a propagator of its own choosing. `Extract`
  and `Inject` use the hooks' propagator, which wrote the metadata, and
  `Inject` writes into a fresh map that proc merges, never into metadata
  proc may share.
- **`ObserveLeader`**, v0.17.0's gauges of grpcproc/leader's elections,
  with `AttrCluster` and `AttrRole`. braid has no leader module yet; its
  gauges come with it, here or in leader, starting from v0.17.0's
  `otel/leader.go` and `otel/leader_test.go`, and the "Leader elections"
  of its `otel/README.md`.
