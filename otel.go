// Package procotel records braid.services/proc activity with OpenTelemetry:
// a span for every send, call and handled message, chained across
// processes and nodes through proc.Metadata, and metrics keyed by process
// label.
//
//	h, err := procotel.New()   // global providers and propagator
//	node, err := proc.NewNode(proc.Config{…, Hooks: []proc.Hooks{h.Hooks()}})
//	reg, err := h.Observe(node) // gauges from snapshots
//	defer reg.Unregister()
//
// A send's span is a child of the span in the sender's metadata, and the
// span of handling a message is in what the process's own sends inherit
// while it handles it, so a trace follows a message across processes and
// nodes with no context threaded through handlers. A message's context,
// proc.Msg.Context, which braid.services/actor hands its handlers, carries
// the span handling the message, so the handler's own spans (a database
// call, an HTTP request) nest under it; h.Extract(ctx, m.Metadata) is that
// context from a message's metadata. h.Inject(ctx) makes the sends made
// with ctx children of its span, from a node or from a process.
//
// The spans are send <type>, call <type> and process <type>, <type> the
// message's full protobuf name, and process proc.Down and process
// proc.Exited. The metrics are named braid.*, and none carries a PID.
//
// OpenTelemetry's global propagator carries nothing until one is set with
// otel.SetTextMapPropagator: with it unset, and no WithPropagator, no span
// has a parent across a send.
package procotel

import (
	"context"
	"errors"
	"maps"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	"braid.services/proc"
)

// ScopeName is the instrumentation scope of the meter and tracer.
const ScopeName = "braid.services/otel"

// Attribute keys. Metrics never carry a PID: the label is the unit of
// aggregation, and everything else is bounded.
const (
	AttrLabel       = attribute.Key("braid.label")
	AttrCall        = attribute.Key("braid.call")
	AttrRemote      = attribute.Key("braid.remote")
	AttrReason      = attribute.Key("braid.reason")
	AttrMessageType = attribute.Key("braid.message.type")
	AttrPeer        = attribute.Key("braid.peer")
	AttrDirection   = attribute.Key("braid.direction")
	AttrPID         = attribute.Key("braid.pid") // spans only
	AttrErrorType   = attribute.Key("error.type")
)

// Option configures New.
type Option func(*config)

type config struct {
	meters  metric.MeterProvider
	tracers trace.TracerProvider
	prop    propagation.TextMapPropagator
}

// WithMeterProvider records metrics with mp instead of the global provider.
func WithMeterProvider(mp metric.MeterProvider) Option { return func(c *config) { c.meters = mp } }

// WithTracerProvider records spans with tp instead of the global provider.
func WithTracerProvider(tp trace.TracerProvider) Option { return func(c *config) { c.tracers = tp } }

// WithPropagator carries trace context with p instead of the global propagator.
func WithPropagator(p propagation.TextMapPropagator) Option { return func(c *config) { c.prop = p } }

// Hooks records a node's activity with OpenTelemetry, through the hooks
// that its Hooks method returns.
type Hooks struct {
	meter  metric.Meter
	tracer trace.Tracer
	prop   propagation.TextMapPropagator

	sent, received, spawned, exited, deadLetters, linksUp, linksDown, membersUp, membersDown metric.Int64Counter
	mailboxWait, handling, callDuration                                                      metric.Float64Histogram
}

// New creates the instruments. With no options it uses the global meter and
// tracer providers and the global propagator as they are when it is called;
// OpenTelemetry's defaults forward to the first ones set, so a later
// otel.Set* reaches the hooks only if it is the first.
func New(opts ...Option) (*Hooks, error) {
	c := config{meters: otel.GetMeterProvider(), tracers: otel.GetTracerProvider(), prop: otel.GetTextMapPropagator()}
	for _, o := range opts {
		o(&c)
	}
	h := &Hooks{
		meter:  c.meters.Meter(ScopeName),
		tracer: c.tracers.Tracer(ScopeName),
		prop:   c.prop,
	}
	var errs []error
	counter := func(name, desc, unit string) metric.Int64Counter {
		m, err := h.meter.Int64Counter(name, metric.WithDescription(desc), metric.WithUnit(unit))
		errs = append(errs, err)
		return m
	}
	seconds := func(name, desc string) metric.Float64Histogram {
		m, err := h.meter.Float64Histogram(name, metric.WithDescription(desc), metric.WithUnit("s"),
			metric.WithExplicitBucketBoundaries(0.00001, 0.00005, 0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 10))
		errs = append(errs, err)
		return m
	}
	h.sent = counter("braid.messages.sent", "Sends and calls made, failed ones included, by the sender's label.", "{message}")
	h.received = counter("braid.messages.received", "Messages, calls, Downs and Exiteds taken from mailboxes, by the receiver's label.", "{message}")
	h.spawned = counter("braid.processes.spawned", "Processes started, by label.", "{process}")
	h.exited = counter("braid.processes.exited", "Processes ended, by label and reason class.", "{process}")
	h.deadLetters = counter("braid.dead_letters", "Messages that could not be delivered, by reason and message type.", "{message}")
	h.linksUp = counter("braid.links.up", "Sessions begun with a peer, its first link either way up, by peer.", "{session}")
	h.linksDown = counter("braid.links.down", "Sessions ended with a peer, declared down, by peer.", "{session}")
	h.membersUp = counter("braid.members.up", "Members listed anew or changed, by name.", "{member}")
	h.membersDown = counter("braid.members.down", "Members listed no more, by name.", "{member}")
	h.mailboxWait = seconds("braid.mailbox.wait", "How long a message or call waited in the mailbox, by the receiver's label.")
	h.handling = seconds("braid.process.duration", "How long a process spent on one message, until its next Receive.")
	h.callDuration = seconds("braid.call.duration", "Call latency seen by the caller, with error.type on failure.")
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return h, nil
}

// Extract returns ctx carrying the trace context in md. With a Msg's
// Metadata it is the span handling that message.
func (h *Hooks) Extract(ctx context.Context, md proc.Metadata) context.Context {
	return h.prop.Extract(ctx, propagation.MapCarrier(md))
}

// Inject returns ctx with what the hooks' propagator writes for it, the
// trace context of its span, merged over the metadata ctx carries, as proc
// merges that over what a process inherited: a send or call made with it,
// from a node or from a process, is a child of that span. A field the
// propagator writes nothing for keeps the value ctx or the process carried:
// a new root keeps an older trace's tracestate, and baggage taken out of ctx
// still leaves as the process inherited it. A ctx with no span is returned
// as it is; a process's sends are children of the span handling its message
// without Inject.
func (h *Hooks) Inject(ctx context.Context) context.Context {
	if !trace.SpanContextFromContext(ctx).IsValid() {
		return ctx
	}
	return proc.WithMetadata(ctx, h.inject(ctx, nil))
}

// inject returns a copy of md with the span context of ctx added.
func (h *Hooks) inject(ctx context.Context, md proc.Metadata) proc.Metadata {
	out := make(proc.Metadata, len(md)+2) //nomutant:arithmetic-base a capacity hint: a map grows as it needs
	maps.Copy(out, md)
	h.prop.Inject(ctx, propagation.MapCarrier(out))
	return out
}

func destination(s proc.SendInfo) string {
	if s.ToName != "" {
		return proc.Name{Node: s.To.Node, Name: s.ToName}.String()
	}
	return s.To.String()
}

// Hooks are the hooks that record with h, for a node's Config.Hooks.
func (h *Hooks) Hooks() proc.Hooks {
	return proc.Hooks{
		OnSpawn: h.onSpawn, OnExit: h.onExit, OnSend: h.onSend, OnReceive: h.onReceive,
		OnDeadLetter: h.onDeadLetter, OnLinkUp: h.onLinkUp, OnLinkDown: h.onLinkDown,
		OnMemberUp: h.onMemberUp, OnMemberDown: h.onMemberDown,
		OnContext: h.Extract,
	}
}

// onSend starts a producer span for a send, a client span for a call, and
// injects it into what leaves.
func (h *Hooks) onSend(s proc.SendInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
	label, remote := AttrLabel.String(s.FromLabel), AttrRemote.Bool(s.Remote)
	h.sent.Add(context.Background(), 1, metric.WithAttributes(label, AttrCall.Bool(s.Call), remote))

	op, kind := "send", trace.SpanKindProducer
	if s.Call {
		op, kind = "call", trace.SpanKindClient
	}
	typ := string(proto.MessageName(s.Body))
	ctx, span := h.tracer.Start(h.Extract(context.Background(), md), op+" "+typ,
		trace.WithSpanKind(kind),
		trace.WithAttributes(
			attribute.String("messaging.system", "braid"),
			attribute.String("messaging.operation.type", "send"),
			attribute.String("messaging.operation.name", op),
			attribute.String("messaging.destination.name", destination(s)),
			AttrMessageType.String(typ), label, remote,
			AttrPID.String(s.From.String()),
		))
	out := h.inject(ctx, md)
	if !s.Call {
		return out, func(err error) { endSend(span, err) }
	}
	start := time.Now()
	return out, func(err error) {
		elapsed := time.Since(start)
		failure := endSend(span, err)
		attrs := []attribute.KeyValue{label, remote}
		if err != nil {
			attrs = append(attrs, failure)
		}
		h.callDuration.Record(context.Background(), elapsed.Seconds(), metric.WithAttributes(attrs...))
	}
}

// endSend returns the span's error.type for the call duration.
func endSend(span trace.Span, err error) attribute.KeyValue {
	var failure attribute.KeyValue
	if err != nil {
		failure = AttrErrorType.String(ErrorType(err))
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		span.SetAttributes(failure)
	}
	span.End()
	return failure
}

// onReceive starts the span that covers handling the message, a consumer
// span (a server span for a call) whose parent is the sender's span, and
// makes it what the process's own sends inherit.
func (h *Hooks) onReceive(r proc.ReceiveInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
	label := metric.WithAttributes(AttrLabel.String(r.Label))
	h.received.Add(context.Background(), 1, label)

	var typ string
	var about []attribute.KeyValue // what the span says of a Down, an Exited or a message
	kind := trace.SpanKindConsumer
	switch {
	case r.Down != nil:
		typ = "proc.Down"
		about = []attribute.KeyValue{AttrReason.String(r.Down.Reason), attribute.String("braid.down.pid", r.Down.PID.String())}
	case r.Exited != nil:
		typ = "proc.Exited"
		about = []attribute.KeyValue{AttrReason.String(r.Exited.Reason), attribute.String("braid.exited.pid", r.Exited.PID.String())}
	default: // a message or a call, which waited in the mailbox
		typ = string(proto.MessageName(r.Body))
		h.mailboxWait.Record(context.Background(), r.Waited.Seconds(), label)
		about = []attribute.KeyValue{attribute.Float64("braid.mailbox.wait", r.Waited.Seconds())}
		if r.Call {
			kind = trace.SpanKindServer
		}
	}
	ctx, span := h.tracer.Start(h.Extract(context.Background(), md), "process "+typ,
		trace.WithSpanKind(kind),
		trace.WithAttributes(
			attribute.String("messaging.system", "braid"),
			attribute.String("messaging.operation.type", "process"),
			attribute.String("messaging.operation.name", "process"),
			AttrMessageType.String(typ), AttrLabel.String(r.Label),
			AttrPID.String(r.PID.String()),
		),
		trace.WithAttributes(about...))
	out := h.inject(ctx, md)
	start := time.Now()
	return out, func(err error) {
		elapsed := time.Since(start)
		if err != nil {
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
		h.handling.Record(context.Background(), elapsed.Seconds(), label)
	}
}

func (h *Hooks) onSpawn(p proc.Info) {
	h.spawned.Add(context.Background(), 1, metric.WithAttributes(AttrLabel.String(p.Label)))
}

func (h *Hooks) onExit(p proc.Info, reason string) {
	h.exited.Add(context.Background(), 1, metric.WithAttributes(AttrLabel.String(p.Label), AttrReason.String(ReasonClass(reason))))
}

func (h *Hooks) onDeadLetter(_, _ proc.PID, body proto.Message, reason string) {
	typ := string(proto.MessageName(body))
	h.deadLetters.Add(context.Background(), 1, metric.WithAttributes(AttrReason.String(reason), AttrMessageType.String(typ)))
}

func (h *Hooks) onLinkUp(peer proc.NodeID) {
	h.linksUp.Add(context.Background(), 1, metric.WithAttributes(AttrPeer.String(peer.Name)))
}

func (h *Hooks) onLinkDown(peer proc.NodeID, _ error) {
	h.linksDown.Add(context.Background(), 1, metric.WithAttributes(AttrPeer.String(peer.Name)))
}

func (h *Hooks) onMemberUp(m proc.Member) {
	h.membersUp.Add(context.Background(), 1, metric.WithAttributes(AttrPeer.String(m.Name)))
}

func (h *Hooks) onMemberDown(m proc.Member) {
	h.membersDown.Add(context.Background(), 1, metric.WithAttributes(AttrPeer.String(m.Name)))
}

// ReasonClass maps an exit reason to a bounded set, for metrics: the
// well-known reasons, braid's modules' own included, "panic", or "error"
// for anything else a process returned. A leader's singleton demoted, or a
// cron run replaced, is then no error on a dashboard.
func ReasonClass(reason string) string {
	switch reason {
	case proc.ReasonNormal, proc.ReasonShutdown, proc.ReasonNoProc, proc.ReasonNoConnection, proc.ReasonType, proc.ReasonGoexit,
		"max restarts",        // actor.ReasonMaxRestarts: a module otel does not require
		"timeout", "replaced", // cron's, likewise
		"demoted": // leader's, likewise
		return reason
	}
	if strings.HasPrefix(reason, "panic:") {
		return "panic"
	}
	return "error"
}

// ErrorType maps a send or call error to a bounded set, for error.type. A
// handler's error is remote, whatever its text, but for ErrTooLarge's, which
// proc answers a reply too large to carry with.
func ErrorType(err error) string {
	// First: a RemoteError's Is matches any error of its text.
	if _, ok := errors.AsType[*proc.RemoteError](err); ok && !errors.Is(err, proc.ErrTooLarge) {
		return "remote"
	}
	switch {
	case errors.Is(err, proc.ErrNodeStopped):
		return "stopped"
	case errors.Is(err, proc.ErrNoProc):
		return "noproc"
	case errors.Is(err, proc.ErrType):
		return "type"
	case errors.Is(err, proc.ErrMailboxFull):
		return "mailbox_full"
	case errors.Is(err, proc.ErrTooLarge):
		return "too_large"
	case errors.Is(err, proc.ErrLinkBusy): // before noconnection, which it also is
		return "busy"
	case errors.Is(err, proc.ErrNoConnection):
		return "noconnection"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	}
	return "other"
}
