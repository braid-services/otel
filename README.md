# otel

OpenTelemetry for [braid.services/proc](https://github.com/braid-services/proc),
package `procotel`: a span for every send, call and handled message,
chained across processes and nodes through the messages' metadata, and
metrics keyed by process label.

It came from [floatdrop/grpcproc](https://github.com/floatdrop/grpcproc)'s
otel module, and runs on proc's API. No version is tagged, and the API and
the names of its spans and metrics may change before v0.1.0;
[PLAN.md](PLAN.md) says what comes and in what order.
