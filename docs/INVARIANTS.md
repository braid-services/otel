# Invariants

What `procotel` promises, a section each, as the code keeps it now. Each
says where the code keeps the promise and which tests fail when it does
not: every test named under **Guards** failed when the invariant was
broken on purpose (the edit is under **Broken on purpose**), and says so
in the line above its func (`// Guards I07.`). `scripts/invariants.sh`
fails CI when an invariant has no guard, a guard names none, two sections
share an ID, a `Guards` line is not right above a test, or a section's
**Guards** item and the tests marked for it differ.

IDs are stable: an invariant that goes keeps its number retired, and a new
one takes the next.

The first breaks were made on 2026-12-06, each edit run with `go test -race`
over the whole suite and undone. Where nothing failed, the test named was
written or changed then, and fails with the edit.

- [I01](#i01-a-sends-span-is-the-parent-of-the-span-that-handles-the-message): A send's span is the parent of the span that handles the message
- [I02](#i02-what-a-process-sends-while-handling-a-message-is-a-child-of-its-handling-span): What a process sends while handling a message is a child of its handling span
- [I03](#i03-a-handling-span-ends-at-the-next-receive-or-at-the-exit): A handling span ends at the next Receive, or at the exit
- [I04](#i04-a-failed-send-or-call-says-how-it-failed): A failed send or call says how it failed
- [I05](#i05-a-down-and-an-exited-are-traced): A Down and an Exited are traced
- [I06](#i06-the-hooks-never-modify-the-metadata-they-are-given): The hooks never modify the metadata they are given
- [I07](#i07-no-metric-carries-a-pid): No metric carries a PID
- [I08](#i08-the-counters-count-what-the-hooks-are-told): The counters count what the hooks are told
- [I09](#i09-observes-gauges-read-the-nodes-processes-by-label): Observe's gauges read the node's processes, by label
- [I10](#i10-the-link-counters-never-go-back): The link counters never go back
- [I11](#i11-new-takes-the-providers-and-the-propagator-once): New takes the providers and the propagator once
- [I12](#i12-an-instrument-that-cannot-be-made-fails-new-or-observe): An instrument that cannot be made fails New or Observe
- [I13](#i13-spans-name-what-they-are-about): Spans name what they are about
- [I14](#i14-the-carrier-is-procs-metadata): The carrier is proc's metadata
- [I15](#i15-inject-makes-the-sends-made-with-a-ctx-children-of-its-span): Inject makes the sends made with a ctx children of its span
- [I16](#i16-a-messages-context-carries-the-span-handling-it): A message's context carries the span handling it

## I01 A send's span is the parent of the span that handles the message

`onSend` starts a span for each send and call, a producer span for a send
and a client span for a call, and returns a copy of the metadata with its
context, which is what leaves. `onReceive` starts the span of handling the
message, a consumer span and a server span for a call, from the metadata
the message arrived with: its parent is the sender's span, in the same
trace, on another node too.

- **Enforced by:** `onSend`'s `inject`, `onReceive`'s `Extract` of the
  metadata it is given, and the span kinds each picks
- **Guards:** TestTraceChainsAcrossProcessesAndNodes,
  TestCallSpansAndDuration
- **Broken on purpose:** `onReceive` started its span with no parent:
  TestTraceChainsAcrossProcessesAndNodes. `onSend` returned the metadata
  it was given: TestTraceChainsAcrossProcessesAndNodes and 2 others. A
  handling span was internal: TestTraceChainsAcrossProcessesAndNodes; a
  call's handling span a consumer: TestCallSpansAndDuration. A send's span
  was internal: TestTraceChainsAcrossProcessesAndNodes; a call's:
  TestCallSpansAndDuration.

## I02 What a process sends while handling a message is a child of its handling span

`onReceive` returns a copy of the metadata carrying the handling span,
which proc hands to the process's sends while it handles the message, and
`onSend` starts each span from the metadata it is given: a send made while
handling a message is a child of the handling span. `Extract`, given a
message's `Metadata`, is a context whose span is the handling span.

- **Enforced by:** `onReceive`'s `inject`, `onSend`'s `Extract`, and
  `Extract` over the propagator
- **Guards:** TestTraceChainsAcrossProcessesAndNodes,
  TestHooksCopyMetadata
- **Broken on purpose:** `onReceive` returned the metadata it was given:
  TestTraceChainsAcrossProcessesAndNodes, TestHooksCopyMetadata. `onSend`
  started its span with no parent, and `Extract` returned its ctx as it
  was: TestTraceChainsAcrossProcessesAndNodes.

## I03 A handling span ends at the next Receive, or at the exit

`onReceive`'s `Done`, which proc calls when the process next calls
`Receive` or exits, ends the handling span, and records how long the
process spent on the message in `braid.process.duration`. Timing starts
after injection and stops on entry to `Done`. An abnormal exit gives the
span an error status, its description the reason; a `Receive`, or a
normal exit, none.

- **Enforced by:** `onReceive`'s `Done`
- **Guards:** TestHandlingSpanEnds, TestDownIsTraced,
  TestDurationsExcludeSpanProcessing
- **Broken on purpose:** the span never ended: TestHandlingSpanEnds and 4
  others. An abnormal exit set no status: TestHandlingSpanEnds,
  TestDownIsTraced. Every span ended with an error status, and
  `braid.process.duration` was not recorded: TestHandlingSpanEnds. The
  duration included the span processors: TestDurationsExcludeSpanProcessing.

## I04 A failed send or call says how it failed

A send or call that fails ends its span with an error status, the error
as an event, and `error.type`, its class (`ErrorType`). A call, and a call
only, records its duration in `braid.call.duration`, with `error.type`
when it failed. Timing starts after injection and stops on entry to
`Done`. A reply of the wrong type is a failure with `error.type=type`.

- **Enforced by:** proc's reply check before `Done`, `onSend`'s `Done`
- **Guards:** TestCallSpansAndDuration, TestMetrics, TestWrongReplyType,
  TestDurationsExcludeSpanProcessing
- **Broken on purpose:** a failed call recorded no error event, set no
  status, or had no `error.type`, on its span or its duration:
  TestCallSpansAndDuration. A send recorded a call's duration:
  TestMetrics. A call recorded none: TestCallSpansAndDuration,
  TestMetrics. proc v0.5.0 checked the reply type after `Done`:
  TestWrongReplyType. The duration included the span processors:
  TestDurationsExcludeSpanProcessing.

## I05 A Down and an Exited are traced

A `Down` or an `Exited` taken from the mailbox has a handling span,
`process proc.Down` or `process proc.Exited`, with the reason
(`braid.reason`) and the PID that exited (`braid.down.pid`,
`braid.exited.pid`). proc measures no wait for it, its `Waited` 0, so
neither its span nor `braid.mailbox.wait` records one.

- **Enforced by:** `onReceive`'s cases for `r.Down` and `r.Exited`, and
  its default, a message's, which alone records the wait
- **Guards:** TestDownIsTraced, TestExitedIsTraced
- **Broken on purpose:** a `Down` was named by its body's type, had no
  reason, or its span a wait: TestDownIsTraced. An `Exited` was named by
  its body's type, or had no PID: TestExitedIsTraced. Both recorded a
  wait in `braid.mailbox.wait`, as v0.17.0 did: TestDownIsTraced,
  TestExitedIsTraced.

## I06 The hooks never modify the metadata they are given

proc's `Hooks` may share the metadata they hand a hook. `inject` copies
it, with all it carried, and adds the trace context to the copy.

- **Enforced by:** `inject`
- **Guards:** TestHooksCopyMetadata
- **Broken on purpose:** `inject` wrote into the metadata it was given, or
  dropped what it carried: TestHooksCopyMetadata.

## I07 No metric carries a PID

Every metric attribute is bounded: a label, whether a call, whether
remote, an exit's reason class, a dead letter's reason as proc gives it, a
message type, a peer's name, a direction, an error class. `ReasonClass`
maps an exit reason onto the well-known reasons, `panic` or `error`;
`ErrorType` maps an error onto its fixed set, a busy link as `busy`
though it is a lost connection too, a stopped node's as `stopped`, a link
failed by it too, and a handler's error as `remote`, whatever its text,
though proc's `RemoteError` matches any error of the same text: all but
`ErrTooLarge`'s, which proc answers a reply too large to carry with, and
which is `too_large`.

- **Enforced by:** the attributes each hook and `Observe` give,
  `ReasonClass` and `ErrorType`
- **Guards:** TestMetrics, TestClassification, TestCallSpansAndDuration
- **Broken on purpose:** exits were counted by their raw reason:
  TestMetrics. Received messages, or sent ones, were counted by PID too:
  TestMetrics, TestCallSpansAndDuration. A panic or an error was its own
  class: TestClassification, TestMetrics. A busy link was `noconnection`,
  or a stopped node's error `other`, as v0.17.0 had it:
  TestClassification. A handler's error was `other`: TestClassification,
  TestCallSpansAndDuration. A handler's error with a sentinel's text was
  classed by the sentinel, as v0.17.0 had it, or a reply too large to
  carry `remote`: TestClassification.

## I08 The counters count what the hooks are told

Each hook adds to its counter: `braid.processes.spawned` by label,
`braid.processes.exited` by label and reason class, `braid.dead_letters`
by reason and message type, `braid.messages.sent` by the sender's label,
whether a call and whether remote, failed ones included,
`braid.messages.received`, every item taken from a mailbox, by label, a
message's or a call's wait in `braid.mailbox.wait`, `braid.links.up` and
`braid.links.down`, the sessions with a peer begun and ended, by peer,
`braid.members.up` and `braid.members.down` by name.

- **Enforced by:** each hook
- **Guards:** TestMetrics
- **Broken on purpose:** each counter in turn counted nothing, the mailbox
  wait was not recorded, a dead letter had no message type, or a call
  counted as a send: TestMetrics.

## I09 Observe's gauges read the node's processes, by label

At each collection `Observe` reads `Node.Processes` and reports per label
the processes (`braid.processes`), their mailboxes' depth summed
(`braid.mailbox.depth`), and the age of the oldest message waiting in
any of them (`braid.mailbox.oldest`).

- **Enforced by:** `Observe`'s callback
- **Guards:** TestMetrics
- **Broken on purpose:** processes were not counted, a label's depth or
  oldest was its last process's, or oldest was not observed: TestMetrics.

## I10 The link counters never go back

`braid.link.messages` and `braid.link.bytes`, per peer and direction, add
up what each link carried at the collections that saw it: a collection
with nothing carried since adds nothing, a link that breaks keeps what it
added, a peer that `Node.Info` lists no more keeps its counters, and a new
link to the peer adds from 0. A new link is known by when it came up,
the peer's incarnation, the session count, the outbound reconnect count,
or fewer messages or bytes than the last. A peer backed off from, with no
link, is skipped: it has no counters of its own, and the peers after it
are counted. The counters are observed in first-seen order so new series
do not displace old ones into the SDK's overflow.

- **Enforced by:** `Observe`'s `totals` and `order`, never pruned, and
  `traffic.add`
- **Guards:** TestLinkCountersNeverGoBack,
  TestLinkCountersKeepAPeerNoLongerListed,
  TestLinkCountersSkipAPeerWithNoLink,
  TestLinkCountersNoticeANewLinkAtTheSameInstant, TestLinkChangeSignals,
  TestLinkCounterOverflow
- **Broken on purpose:** each collection counted each link from 0:
  TestLinkCountersNeverGoBack, TestLinkCountersSkipAPeerWithNoLink. The
  counters were the current link's counts: TestLinkCountersNeverGoBack,
  TestLinkCountersKeepAPeerNoLongerListed,
  TestLinkCountersNoticeANewLinkAtTheSameInstant. A peer `Node.Info`
  listed no more was forgotten, as v0.17.0 did:
  TestLinkCountersKeepAPeerNoLongerListed. A new link with more traffic
  than the old was taken for it: TestLinkCountersNeverGoBack. Every link
  counted as inbound: the first four and TestMetrics. A peer backed off
  from was counted, or ended the count of the links after it:
  TestLinkCountersSkipAPeerWithNoLink. Only the time and falling counts
  distinguished links: TestLinkCountersNoticeANewLinkAtTheSameInstant,
  TestLinkChangeSignals. Ignoring any one signal of a new link:
  TestLinkChangeSignals. Counters were observed in map order:
  TestLinkCounterOverflow.

## I11 New takes the providers and the propagator once

With no options, `New` reads the global meter and tracer providers and the
global propagator, once: globals set later do not reach the hooks it
made, but for the first ones set, to which OpenTelemetry's defaults
forward. `WithMeterProvider`, `WithTracerProvider` and `WithPropagator` take
their place.

- **Enforced by:** `New`, and `Hooks`' `meter`, `tracer` and `prop`,
  which every hook uses
- **Guards:** TestDefaultsUseGlobals,
  TestTraceChainsAcrossProcessesAndNodes, TestMetrics
- **Broken on purpose:** `WithPropagator` was ignored:
  TestTraceChainsAcrossProcessesAndNodes, TestHooksCopyMetadata. `inject`
  read the global propagator at each send: TestDefaultsUseGlobals and 2
  others; `onSend` the global tracer provider: TestDefaultsUseGlobals and
  4 others.
  `WithTracerProvider` was ignored: TestTraceChainsAcrossProcessesAndNodes
  and 6 others. `WithMeterProvider` was ignored: TestMetrics and 4 others.

## I12 An instrument that cannot be made fails New or Observe

`New` and `Observe` try every instrument, and return the error of each
that failed, joined, and no hooks or registration.

- **Enforced by:** `New`'s and `Observe`'s `errs`
- **Guards:** TestInstrumentErrors
- **Broken on purpose:** `New`, or `Observe`, ignored the errors, or
  dropped a histogram's, or a link counter's: TestInstrumentErrors.

## I13 Spans name what they are about

A send's span is `send <type>`, a call's `call <type>`, a handling span
`process <type>`, the type the message's full protobuf name. Each carries
`messaging.system=braid`, `messaging.operation.type`, `send` for a send
and a call, as OpenTelemetry's messaging conventions define no call, and
`process` for a handling span, `messaging.operation.name`, `send`, `call`
or `process`, `braid.message.type`, `braid.label`, and `braid.pid`, a
send's the sender's. A send's carries `braid.remote` and
`messaging.destination.name`, a name as `{name@node}` for a send to a
name, else the PID; a message's or a call's handling span, how long it
waited in the mailbox, `braid.mailbox.wait`. A send with no body, of a nil
`proto.Message` interface, names no type.

- **Enforced by:** `onSend`, `onReceive`, `typeOf`, `destination`
- **Guards:** TestTraceChainsAcrossProcessesAndNodes,
  TestDestinationByName, TestCallSpansAndDuration, TestNilBody
- **Broken on purpose:** a send to a name named the PID:
  TestDestinationByName. A span's name had no type:
  TestTraceChainsAcrossProcessesAndNodes and 3 others. A send's span
  carried the target's PID, or `messaging.system=grpcproc`, or a handling
  span no `messaging.operation.name`:
  TestTraceChainsAcrossProcessesAndNodes. A call said
  `messaging.operation.type=call`, as v0.17.0 did:
  TestCallSpansAndDuration. A nil body panicked: TestNilBody. A message's
  handling span had no wait: TestTraceChainsAcrossProcessesAndNodes.

## I14 The carrier is proc's metadata

`carrier`, unexported, reads and writes proc's metadata as
OpenTelemetry's propagators read and write a carrier, and lists its keys
sorted.

- **Enforced by:** `carrier`'s `Get`, `Set` and `Keys`
- **Guards:** TestCarrier
- **Broken on purpose:** `Get` read nothing: TestCarrier and 2 others.
  `Keys` was unsorted: TestCarrier.

## I15 Inject makes the sends made with a ctx children of its span

`Inject` returns ctx with what the hooks' propagator writes for it, the
trace context of its span, merged over the metadata ctx carries: a send
or call made with it, from a node or from a process, over the metadata
the process inherited, is a child of that span. A field the propagator
writes nothing for keeps the value ctx or the process carried, as
inherited baggage when ctx has none, and as an older trace's
`tracestate` under a new root, which this map promises nothing against.
A ctx with no span is returned as it is.

- **Enforced by:** `Inject`, over `proc.WithMetadata`
- **Guards:** TestInject, TestInjectKeepsWhatItDoesNotWrite
- **Broken on purpose:** `Inject` returned ctx as it was, dropped what ctx
  carried, or changed a ctx with no span: TestInject. It wrote the
  propagator's other fields blank, as v0.1.0 did:
  TestInjectKeepsWhatItDoesNotWrite.

## I16 A message's context carries the span handling it

`Msg.Context` of a message, which an actor hands its handler, is a context
whose span is the one handling the message, through the `OnContext` hook,
so a span the handler starts from it is that span's child.

- **Enforced by:** `Hooks.Hooks` (`OnContext`, `Extract`)
- **Guards:** TestAMessagesContextCarriesItsSpan
- **Broken on purpose:** `Hooks` without `OnContext`:
  TestAMessagesContextCarriesItsSpan.
