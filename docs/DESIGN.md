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
handles the message. `OnReceive` puts the handling span there, and
`OnSend` takes its parent from there, so a send made while handling a
message is a child of its handling span, on any node, and a handler that
wants spans of its own takes the handling span from the message with
`Extract`.

## The label is the unit

A process is spawned and exits all the time, so a metric keyed by PID
would grow with every process ever run. Metrics are keyed by label
(`proc.WithLabel`, by default the message type), and every other
attribute is bounded: a peer's name, a reason or error class, a message
type. Spans, which a backend samples and stores per trace, carry the PID.
