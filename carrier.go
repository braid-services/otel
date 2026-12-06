package procotel

import (
	"maps"
	"slices"

	"go.opentelemetry.io/otel/propagation"

	"braid.services/proc"
)

// carrier adapts proc.Metadata to OpenTelemetry propagation, the way
// propagation.HeaderCarrier adapts HTTP headers.
type carrier proc.Metadata

var _ propagation.TextMapCarrier = carrier(nil)

func (c carrier) Get(key string) string { return c[key] }
func (c carrier) Set(key, value string) { c[key] = value }
func (c carrier) Keys() []string        { return slices.Sorted(maps.Keys(c)) }
