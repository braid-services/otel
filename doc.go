// Package procotel records braid.services/proc activity with OpenTelemetry:
// a span for every send, call and handled message, chained across
// processes and nodes through the messages' metadata, and metrics keyed by
// process label.
//
// The code is moving here from floatdrop/grpcproc's otel module, and
// nothing is usable yet.
package procotel
