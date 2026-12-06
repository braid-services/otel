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

## Link counters add up links

A node's snapshot gives each link's messages and bytes since it came up,
and a link's counts go when it does, so reporting them as they are would
make a counter fall at every reconnect. `Observe` keeps, per peer and
direction, the link it counted last and its counts then, and adds what
each link carried since: a new link is one that came up at another time,
or whose counts are below the last one's, as a link that came up at the
same instant, in a synctest bubble or on a coarse clock, can only tell
that way. What a link carries between the last collection and its break
is not counted, and a new link come up at the same instant that has
carried more than the last one by the next collection is taken for it:
only what it carried beyond the last one's counts is added. A peer's
counters stay for as long as the registration, as a counter that dropped
a peer, and took it up again at 0, would have gone back too; they are as
many as the peers ever linked to, as the hooks' counters by peer are.

## The label is the unit

A process is spawned and exits all the time, so a metric keyed by PID
would grow with every process ever run. Metrics are keyed by label
(`proc.WithLabel`, by default the message type), and every other
attribute is bounded: a peer's name, a reason or error class, a message
type. Spans, which a backend samples and stores per trace, carry the PID.
