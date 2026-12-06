# otel

OpenTelemetry for [braid.services/proc](https://github.com/braid-services/proc),
package `procotel`: a span for every send, call and handled message,
chained across processes and nodes through the messages' metadata, and
metrics keyed by process label.

It is moving here from
[floatdrop/grpcproc](https://github.com/floatdrop/grpcproc)'s otel module,
onto proc's API. Nothing here is usable yet; [PLAN.md](PLAN.md) says what
comes and in what order.
