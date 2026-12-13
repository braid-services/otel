<p align="center"><img src="https://raw.githubusercontent.com/braid-services/.github/main/braid.svg" alt="" width="100%"></p>

# otel

[![CI](https://github.com/braid-services/otel/actions/workflows/ci.yml/badge.svg)](https://github.com/braid-services/otel/actions/workflows/ci.yml)
[![Coverage: 100%](https://img.shields.io/badge/coverage-100%25-brightgreen)](https://github.com/braid-services/otel/actions/workflows/ci.yml)

OpenTelemetry for [braid.services/proc](https://github.com/braid-services/proc),
package `procotel`: a span for every send, call and handled message,
chained across processes and nodes through the messages' metadata, and
metrics keyed by process label, with gauges read from a node's snapshots.

```sh
go get braid.services/otel
```

Go 1.27.1 or later, as for proc. procotel needs OpenTelemetry's API; the
SDK and the exporters are the application's choice.

**Pre-1.0.** Until 1.0 a minor release may change the API and the names
of spans and metrics; [CHANGES.md](CHANGES.md) says what changed and how
to move, from floatdrop/grpcproc v0.17.0's `otel` module included.

## Use

```go
otel.SetTracerProvider(tp) // the application's SDK and exporters
otel.SetMeterProvider(mp)
otel.SetTextMapPropagator(propagation.TraceContext{}) // the global one carries nothing until set

hooks, err := procotel.New() // the global providers and propagator
node, err := proc.NewNode(proc.Config{…, Hooks: []proc.Hooks{hooks.Hooks()}})
reg, err := hooks.Observe(node) // gauges read from the node's snapshots
defer reg.Unregister()

// In an HTTP handler whose r.Context() carries the request's span: the call is its child.
reply, err := greeter.Call[*wrapperspb.StringValue](hooks.Inject(r.Context()), node, req)
```

A node takes the hooks in its `Config`, and `Observe` reads its snapshots
at each collection. A send's span is a child of the span in the sender's
metadata, and a process's sends while it handles a message carry that
message's handling span, so a trace follows a message across processes
and nodes with no context threaded through handlers. `Inject` puts a span
of the application's own, as the request's here, in the metadata a send
carries. `New`'s options give it providers and a propagator of its own in
place of the global ones. A message's context, `m.Context(p.Context())`,
the `ctx` an actor's handler is handed, carries the span handling `m`, so
the handler's own spans nest under it; `Extract(ctx, m.Metadata)` is the
same from a message's metadata.

## Spans

| Span | Kind | From, until |
|---|---|---|
| `send <type>` | producer | a `Send`, until the message is handed to delivery or the send fails |
| `call <type>` | client | a `Call`, until it returns |
| `process <type>` | consumer; server for a call | a process's `Receive` of a message, until its next `Receive` or its exit |
| `process proc.Down`, `process proc.Exited` | consumer | the same, of a `Down` or an `Exited` |

`<type>` is the message's full protobuf name. Every span carries
`messaging.system=braid`, `messaging.operation.type` (`send` or
`process`), `messaging.operation.name` (`send`, `call` or `process`),
`braid.label`, `braid.pid` and `braid.message.type`. A send's and a
call's carry `messaging.destination.name`, a name as `{name@node}` or a
PID, and `braid.remote`; a message's handling span how long it waited in
the mailbox, `braid.mailbox.wait`, which proc measures for the first of a
batch and gives to each; a `Down`'s or an `Exited`'s the reason,
`braid.reason`, and the PID that ended. A send or call that fails ends
with an error status and `error.type`; a handling span ends with an error
status when its process exits other than normally.

## Metrics

| Metric | Instrument | Attributes |
|---|---|---|
| `braid.messages.sent` | counter | `braid.label`, `braid.call`, `braid.remote` |
| `braid.messages.received` | counter | `braid.label` |
| `braid.mailbox.wait` | histogram, s | `braid.label` |
| `braid.process.duration` | histogram, s | `braid.label` |
| `braid.call.duration` | histogram, s | `braid.label`, `braid.remote`, `error.type` |
| `braid.processes.spawned` | counter | `braid.label` |
| `braid.processes.exited` | counter | `braid.label`, `braid.reason` |
| `braid.dead_letters` | counter | `braid.reason`, `braid.message.type` |
| `braid.links.up`, `braid.links.down` | counter, sessions | `braid.peer` |
| `braid.members.up`, `braid.members.down` | counter | `braid.peer` |
| `braid.processes` | gauge, `Observe` | `braid.label` |
| `braid.mailbox.depth` | gauge, `Observe` | `braid.label` |
| `braid.mailbox.oldest` | gauge, s, `Observe` | `braid.label` |
| `braid.link.messages`, `braid.link.bytes` | counter, `Observe` | `braid.peer`, `braid.direction` |

No metric carries a PID: a process's label, `proc.WithLabel`, the Go type
of its messages by default, names a kind of process, and every attribute
is bounded. An exit's reason is classed by `ReasonClass`, an error by
`ErrorType`, for an application's own metrics too. Each instrument's
description says what it counts.

## Documentation

- The guide on braid.services:
  [OpenTelemetry](https://braid.services/docs/opentelemetry).
- [pkg.go.dev/braid.services/otel](https://pkg.go.dev/braid.services/otel):
  the API, each identifier with its contract.
- [docs/DESIGN.md](docs/DESIGN.md): why each part is as it is.
- [docs/INVARIANTS.md](docs/INVARIANTS.md): every promise, where the code
  keeps it, and the tests that fail when it breaks.
- [CHANGES.md](CHANGES.md): what changed, release by release.

## License

MIT: see [LICENSE](LICENSE).
