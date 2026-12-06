package procotel_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/otel"
	"braid.services/proc"
	"braid.services/proc/proctest"
)

type env struct {
	hooks  *procotel.Hooks
	spans  *tracetest.SpanRecorder
	reader *sdkmetric.ManualReader
}

func setup(t *testing.T) env {
	t.Helper()
	spans := tracetest.NewSpanRecorder()
	reader := sdkmetric.NewManualReader()
	h, err := procotel.New(
		procotel.WithTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))),
		procotel.WithMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))),
		procotel.WithPropagator(propagation.TraceContext{}),
	)
	if err != nil {
		t.Fatal(err)
	}
	return env{hooks: h, spans: spans, reader: reader}
}

// echo replies N+1 to calls of N, errors on N < 0, returns "boom" on
// N == -100 and panics on N == -200.
func echo(p *proc.Process[*wrapperspb.Int64Value]) error {
	for {
		m, err := p.Receive()
		if err != nil {
			return err
		}
		switch n := m.Body.GetValue(); {
		case n == -100:
			return errors.New("boom")
		case n == -200:
			panic("kaboom")
		case n < 0:
			_ = m.Reply(nil, errors.New("negative"))
		case m.IsCall():
			_ = m.Reply(wrapperspb.Int64(n+1), nil)
		}
	}
}

func span(t *testing.T, spans []sdktrace.ReadOnlySpan, name, label string) sdktrace.ReadOnlySpan {
	t.Helper()
	for _, s := range spans {
		if s.Name() != name {
			continue
		}
		for _, a := range s.Attributes() {
			if a.Key == procotel.AttrLabel && a.Value.AsString() == label {
				return s
			}
		}
	}
	var names []string
	for _, s := range spans {
		names = append(names, s.Name())
	}
	t.Fatalf("no span %q with label %q among %v", name, label, names)
	return nil
}

func TestTraceChainsAcrossProcessesAndNodes(t *testing.T) {
	e := setup(t)
	c := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(e.hooks)}, "a", "b")
	a, b := c.Node("a"), c.Node("b")

	handlerSpan := make(chan trace.SpanContext, 1)
	sink, _ := b.Spawn[*wrapperspb.Int64Value](func(p *proc.Process[*wrapperspb.Int64Value]) error {
		m, err := p.Receive()
		if err != nil {
			return err
		}
		// A handler's own work nests under the span handling the message.
		handlerSpan <- trace.SpanContextFromContext(e.hooks.Extract(t.Context(), m.Metadata))
		return nil
	}, proc.WithLabel("sink"))
	relay, _ := a.Spawn[*wrapperspb.Int64Value](func(p *proc.Process[*wrapperspb.Int64Value]) error {
		m, err := p.Receive()
		if err != nil {
			return err
		}
		return sink.Send(p.Context(), p, m.Body)
	}, proc.WithLabel("relay"))

	if err := relay.Send(t.Context(), a, wrapperspb.Int64(1)); err != nil {
		t.Fatal(err)
	}
	var fromHandler trace.SpanContext
	select {
	case fromHandler = <-handlerSpan:
	case <-time.After(5 * time.Second):
		t.Fatal("sink never ran")
	}
	// Both processes have exited, so their handling spans have ended.
	time.Sleep(50 * time.Millisecond)
	ended := e.spans.Ended()

	send1 := span(t, ended, "send google.protobuf.Int64Value", "")
	proc1 := span(t, ended, "process google.protobuf.Int64Value", "relay")
	send2 := span(t, ended, "send google.protobuf.Int64Value", "relay")
	proc2 := span(t, ended, "process google.protobuf.Int64Value", "sink")

	traceID := send1.SpanContext().TraceID()
	for _, s := range []sdktrace.ReadOnlySpan{proc1, send2, proc2} {
		if s.SpanContext().TraceID() != traceID {
			t.Fatalf("%s is in another trace", s.Name())
		}
	}
	chain := []struct{ child, parent sdktrace.ReadOnlySpan }{{proc1, send1}, {send2, proc1}, {proc2, send2}}
	for _, l := range chain {
		if l.child.Parent().SpanID() != l.parent.SpanContext().SpanID() {
			t.Errorf("%s (%s) is not a child of %s", l.child.Name(), l.child.SpanKind(), l.parent.Name())
		}
	}
	if send1.SpanKind() != trace.SpanKindProducer || proc2.SpanKind() != trace.SpanKindConsumer {
		t.Fatalf("kinds %v %v", send1.SpanKind(), proc2.SpanKind())
	}
	if fromHandler.SpanID() != proc2.SpanContext().SpanID() {
		t.Fatalf("Extract gave %v, want the handling span %v", fromHandler.SpanID(), proc2.SpanContext().SpanID())
	}
	if attr(send2, "messaging.destination.name") != sink.String() || attr(send2, "braid.remote") != "true" {
		t.Fatalf("attrs %v", send2.Attributes())
	}
}

func attr(s sdktrace.ReadOnlySpan, key string) string {
	for _, a := range s.Attributes() {
		if string(a.Key) == key {
			return a.Value.String()
		}
	}
	return ""
}

func TestCallSpansAndDuration(t *testing.T) {
	e := setup(t)
	c := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(e.hooks)}, "a")
	a := c.Node("a")
	ep, _ := a.Spawn(echo, proc.WithLabel("echo"))
	_, _ = a.Spawn[proto.Message](func(p *proc.Process[proto.Message]) error {
		if _, err := ep.Call[*wrapperspb.Int64Value](t.Context(), p, wrapperspb.Int64(1)); err != nil {
			return err
		}
		_, err := ep.Call[*wrapperspb.Int64Value](t.Context(), p, wrapperspb.Int64(-1))
		if err == nil {
			return errors.New("expected an error")
		}
		return nil
	}, proc.WithLabel("caller"))
	time.Sleep(100 * time.Millisecond)
	c.Stop("a") // ends the echo's last handling span

	var ok, failed sdktrace.ReadOnlySpan
	for _, s := range e.spans.Ended() {
		if s.Name() == "call google.protobuf.Int64Value" {
			if s.Status().Code == codes.Error {
				failed = s
			} else {
				ok = s
			}
		}
	}
	if ok == nil || failed == nil {
		t.Fatal("missing call spans")
	}
	if ok.SpanKind() != trace.SpanKindClient || attr(failed, "error.type") != "remote" || len(failed.Events()) == 0 {
		t.Fatalf("ok=%v failed=%v %v", ok.SpanKind(), failed.Attributes(), failed.Events())
	}
	server := span(t, e.spans.Ended(), "process google.protobuf.Int64Value", "echo")
	if server.SpanKind() != trace.SpanKindServer {
		t.Fatalf("callee kind %v", server.SpanKind())
	}

	rm := collect(t, e.reader)
	if n := histCount(rm, "braid.call.duration", procotel.AttrLabel.String("caller"), procotel.AttrErrorType.String("remote")); n != 1 {
		t.Fatalf("failed call durations: %d", n)
	}
	if n := histCount(rm, "braid.call.duration", procotel.AttrLabel.String("caller")); n != 2 {
		t.Fatalf("all call durations: %d", n)
	}
}

func TestMetrics(t *testing.T) {
	e := setup(t)
	c := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(e.hooks)}, "a", "b")
	a := c.Node("a")
	reg, err := e.hooks.Observe(a)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reg.Unregister() }()

	// Exits: normal, error and panic.
	for _, n := range []int64{0, -100, -200} {
		ep, _ := a.Spawn(echo, proc.WithLabel("echo"))
		if n == 0 {
			_ = a.Exit(t.Context(), ep, proc.ReasonNormal)
			continue
		}
		_ = ep.Send(t.Context(), a, wrapperspb.Int64(n))
	}
	// A dead letter of the wrong type.
	ep, _ := a.Spawn(echo, proc.WithLabel("echo"))
	_ = proc.AddrOf[*wrapperspb.StringValue](ep.PID()).Send(t.Context(), a, wrapperspb.String(""))
	// A backlog: a blocked process with two waiting messages.
	release := make(chan struct{})
	defer close(release)
	busy, _ := a.Spawn[*wrapperspb.Int64Value](func(p *proc.Process[*wrapperspb.Int64Value]) error {
		for {
			if _, err := p.Receive(); err != nil {
				return err
			}
			<-release
		}
	}, proc.WithLabel("busy"))
	for range 3 {
		_ = busy.Send(t.Context(), a, wrapperspb.Int64(0))
	}
	// A link to b, then its loss.
	remote, _ := c.Node("b").Spawn(echo, proc.WithLabel("echo"))
	if _, err := remote.Call[*wrapperspb.Int64Value](t.Context(), a, wrapperspb.Int64(1)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)

	rm := collect(t, e.reader)
	checks := []struct {
		name  string
		attrs []attribute.KeyValue
		want  int64
	}{
		// Both nodes share these hooks: four echoes on a, one on b.
		{"braid.processes.spawned", []attribute.KeyValue{procotel.AttrLabel.String("echo")}, 5},
		{"braid.processes.exited", []attribute.KeyValue{procotel.AttrReason.String("normal")}, 1},
		{"braid.processes.exited", []attribute.KeyValue{procotel.AttrReason.String("error")}, 1},
		{"braid.processes.exited", []attribute.KeyValue{procotel.AttrReason.String("panic")}, 1},
		{"braid.dead_letters", []attribute.KeyValue{procotel.AttrReason.String("type"), procotel.AttrMessageType.String("google.protobuf.StringValue")}, 1},
		{"braid.messages.sent", []attribute.KeyValue{procotel.AttrLabel.String(""), procotel.AttrCall.Bool(true), procotel.AttrRemote.Bool(true)}, 1},
		{"braid.messages.received", []attribute.KeyValue{procotel.AttrLabel.String("busy")}, 1},
		{"braid.processes", []attribute.KeyValue{procotel.AttrLabel.String("busy")}, 1},
		{"braid.mailbox.depth", []attribute.KeyValue{procotel.AttrLabel.String("busy")}, 2},
	}
	for _, ch := range checks {
		if got := intValue(rm, ch.name, ch.attrs...); got != ch.want {
			t.Errorf("%s%v = %d, want %d", ch.name, ch.attrs, got, ch.want)
		}
	}
	// How many link-ups a session makes is the core's to say; one at least.
	if got := intValue(rm, "braid.links.up", procotel.AttrPeer.String("b")); got < 1 {
		t.Errorf("links up = %d", got)
	}
	if got := floatValue(rm, "braid.mailbox.oldest", procotel.AttrLabel.String("busy")); got <= 0 {
		t.Errorf("oldest = %v", got)
	}
	if got := intValue(rm, "braid.link.messages", procotel.AttrPeer.String("b"), procotel.AttrDirection.String("out")); got == 0 {
		t.Error("no outbound link messages")
	}
	if got := intValue(rm, "braid.link.bytes", procotel.AttrPeer.String("b"), procotel.AttrDirection.String("in")); got == 0 {
		t.Error("no inbound link bytes")
	}
	if histCount(rm, "braid.mailbox.wait", procotel.AttrLabel.String("busy")) != 1 {
		t.Error("no mailbox wait recorded")
	}

	c.Kill("b")
	time.Sleep(20 * time.Millisecond)
	if got := intValue(collect(t, e.reader), "braid.links.down", procotel.AttrPeer.String("b")); got < 1 {
		t.Errorf("links down = %d", got)
	}
	// Members come and go as the node's Membership says; the test cluster
	// has none, so the hooks are told as it would.
	e.hooks.OnMemberUp(proc.Member{Name: "m", Incarnation: 1})
	e.hooks.OnMemberDown(proc.Member{Name: "m", Incarnation: 1})
	rm = collect(t, e.reader)
	if up, down := intValue(rm, "braid.members.up", procotel.AttrPeer.String("m")), intValue(rm, "braid.members.down", procotel.AttrPeer.String("m")); up != 1 || down != 1 {
		t.Errorf("members up = %d, down = %d", up, down)
	}
}

// The link counters add up the traffic of every link to a peer: a link that
// breaks does not take its counts with it, and a new one adds to them.
func TestLinkCountersNeverGoBack(t *testing.T) {
	e := setup(t)
	backoff := proctest.WithConfig(func(name string, cfg *proc.Config) {
		if name == "a" {
			cfg.DialBackoff = time.Second // a peer it cannot dial shows in Info with no link
		}
	})
	c := proctest.NewWith(t, []proctest.Option{backoff}, "a", "b")
	a := c.Node("a")
	reg, err := e.hooks.Observe(a)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reg.Unregister() }()
	sent := func() int64 {
		return intValue(collect(t, e.reader), "braid.link.messages", procotel.AttrPeer.String("b"), procotel.AttrDirection.String("out"))
	}
	call := func() {
		t.Helper()
		remote, _ := c.Node("b").Spawn(echo)
		if _, err := remote.Call[*wrapperspb.Int64Value](t.Context(), a, wrapperspb.Int64(1)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	call()
	call()
	before := sent()
	c.Kill("b")
	time.Sleep(20 * time.Millisecond)
	if err := proc.Named[*wrapperspb.Int64Value]("b", "x").Send(t.Context(), a, wrapperspb.Int64(0)); err == nil {
		t.Fatal("sent to a node that is gone")
	}
	if gone := sent(); gone != before {
		t.Fatalf("with the link gone, %d messages, want %d", gone, before)
	}
	c.Restart("b")
	time.Sleep(100 * time.Millisecond) // past the backoff
	call()
	if after := sent(); after <= before {
		t.Fatalf("after a new link, %d messages, want more than %d", after, before)
	}
}

func TestDownIsTraced(t *testing.T) {
	e := setup(t)
	c := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(e.hooks)}, "a")
	a := c.Node("a")
	ep, _ := a.Spawn(echo)
	got := make(chan struct{})
	_, _ = a.Spawn[proto.Message](func(p *proc.Process[proto.Message]) error {
		p.Monitor(ep)
		_ = p.Exit(ep, "stop")
		if _, err := p.Receive(); err != nil {
			return err
		}
		close(got)
		return errors.New("done") // abnormal exit ends the handling span with an error
	}, proc.WithLabel("watcher"))
	<-got
	time.Sleep(20 * time.Millisecond)
	s := span(t, e.spans.Ended(), "process proc.Down", "watcher")
	if attr(s, "braid.reason") != "stop" || s.Status().Code != codes.Error {
		t.Fatalf("%v %v", s.Attributes(), s.Status())
	}
}

func TestExitedIsTraced(t *testing.T) {
	e := setup(t)
	c := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(e.hooks)}, "a")
	a := c.Node("a")
	ep, _ := a.Spawn(echo)
	got := make(chan struct{})
	_, _ = a.Spawn[proto.Message](func(p *proc.Process[proto.Message]) error {
		p.SetTrapExit(true)
		p.Link(ep)
		_ = p.Exit(ep, "stop")
		if _, err := p.Receive(); err != nil {
			return err
		}
		close(got)
		_, err := p.Receive()
		return err
	}, proc.WithLabel("linker"))
	<-got
	time.Sleep(20 * time.Millisecond)
	s := span(t, e.spans.Ended(), "process proc.Exited", "linker")
	if attr(s, "braid.reason") != "stop" || attr(s, "braid.exited.pid") != ep.PID().String() {
		t.Fatalf("%v", s.Attributes())
	}
}

func TestClassification(t *testing.T) {
	reasons := map[string]string{
		proc.ReasonNormal: "normal", proc.ReasonShutdown: "shutdown",
		proc.ReasonNoProc: "noproc", proc.ReasonNoConnection: "noconnection", proc.ReasonType: "type", proc.ReasonGoexit: "goexit",
		"max restarts": "max restarts", "timeout": "timeout", "replaced": "replaced", "demoted": "demoted",
		"panic: x": "panic", "db timeout for user 42": "error",
	}
	for in, want := range reasons {
		if got := procotel.ReasonClass(in); got != want {
			t.Errorf("ReasonClass(%q) = %q", in, got)
		}
	}
	errs := map[error]string{
		proc.ErrNoProc: "noproc", proc.ErrType: "type", proc.ErrMailboxFull: "mailbox_full", proc.ErrTooLarge: "too_large",
		&proc.LinkError{Peer: "b", Err: errors.New("x")}:                "noconnection",
		&proc.LinkError{Peer: "b", Err: proc.ErrLinkBusy, Unsent: true}: "busy",
		context.DeadlineExceeded:                                        "timeout", context.Canceled: "canceled",
		fmt.Errorf("wrapped: %w", &proc.RemoteError{Msg: "m"}): "remote",
		errors.New("encode"): "other",
	}
	for in, want := range errs {
		if got := procotel.ErrorType(in); got != want {
			t.Errorf("ErrorType(%v) = %q, want %q", in, got, want)
		}
	}
}

func TestCarrier(t *testing.T) {
	c := procotel.Carrier{}
	c.Set("b", "2")
	c.Set("a", "1")
	if c.Get("a") != "1" || c.Get("zz") != "" || fmt.Sprint(c.Keys()) != "[a b]" {
		t.Fatalf("%v", c)
	}
}

func TestDefaultsUseGlobals(t *testing.T) {
	if _, err := procotel.New(); err != nil {
		t.Fatal(err)
	}
}

// failingProvider makes every instrument fail to be created.
type failingProvider struct{ noop.MeterProvider }

func (failingProvider) Meter(string, ...metric.MeterOption) metric.Meter { return failingMeter{} }

type failingMeter struct{ noop.Meter }

var errNoInstruments = errors.New("no instruments")

func (failingMeter) Int64Counter(string, ...metric.Int64CounterOption) (metric.Int64Counter, error) {
	return nil, errNoInstruments
}

func (failingMeter) Int64ObservableGauge(string, ...metric.Int64ObservableGaugeOption) (metric.Int64ObservableGauge, error) {
	return nil, errNoInstruments
}

func TestInstrumentErrors(t *testing.T) {
	if _, err := procotel.New(procotel.WithMeterProvider(failingProvider{})); !errors.Is(err, errNoInstruments) {
		t.Fatalf("New: %v", err)
	}
	// Observe fails on its own instruments even when New's succeeded.
	h, err := procotel.New(procotel.WithMeterProvider(observeFailing{}))
	if err != nil {
		t.Fatal(err)
	}
	c := proctest.New(t, "a")
	if _, err := h.Observe(c.Node("a")); !errors.Is(err, errNoInstruments) {
		t.Fatalf("Observe: %v", err)
	}
}

type observeFailing struct{ noop.MeterProvider }

func (observeFailing) Meter(string, ...metric.MeterOption) metric.Meter { return observeFailingMeter{} }

type observeFailingMeter struct{ noop.Meter }

func (observeFailingMeter) Int64ObservableGauge(string, ...metric.Int64ObservableGaugeOption) (metric.Int64ObservableGauge, error) {
	return nil, errNoInstruments
}

// ---------- metric helpers ----------

func collect(t *testing.T, r *sdkmetric.ManualReader) metricdata.ResourceMetrics {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := r.Collect(t.Context(), &rm); err != nil {
		t.Fatal(err)
	}
	return rm
}

func find(rm metricdata.ResourceMetrics, name string) metricdata.Aggregation {
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == name {
				return m.Data
			}
		}
	}
	return nil
}

func has(set attribute.Set, attrs []attribute.KeyValue) bool {
	for _, a := range attrs {
		if v, ok := set.Value(a.Key); !ok || v != a.Value {
			return false
		}
	}
	return true
}

// intValue sums an int sum or gauge over the data points matching attrs.
func intValue(rm metricdata.ResourceMetrics, name string, attrs ...attribute.KeyValue) int64 {
	var total int64
	switch d := find(rm, name).(type) {
	case metricdata.Sum[int64]:
		for _, p := range d.DataPoints {
			if has(p.Attributes, attrs) {
				total += p.Value
			}
		}
	case metricdata.Gauge[int64]:
		for _, p := range d.DataPoints {
			if has(p.Attributes, attrs) {
				total += p.Value
			}
		}
	}
	return total
}

func floatValue(rm metricdata.ResourceMetrics, name string, attrs ...attribute.KeyValue) float64 {
	var total float64
	if d, ok := find(rm, name).(metricdata.Gauge[float64]); ok {
		for _, p := range d.DataPoints {
			if has(p.Attributes, attrs) {
				total += p.Value
			}
		}
	}
	return total
}

func histCount(rm metricdata.ResourceMetrics, name string, attrs ...attribute.KeyValue) uint64 {
	var total uint64
	if d, ok := find(rm, name).(metricdata.Histogram[float64]); ok {
		for _, p := range d.DataPoints {
			if has(p.Attributes, attrs) {
				total += p.Count
			}
		}
	}
	return total
}

func TestDestinationByName(t *testing.T) {
	e := setup(t)
	c := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(e.hooks)}, "a")
	a := c.Node("a")
	_, _ = a.Spawn(echo, proc.WithName("svc"))
	if _, err := proc.Named[*wrapperspb.Int64Value]("a", "svc").Call[*wrapperspb.Int64Value](t.Context(), a, wrapperspb.Int64(1)); err != nil {
		t.Fatal(err)
	}
	for _, s := range e.spans.Ended() {
		if s.Name() == "call google.protobuf.Int64Value" {
			if got := attr(s, "messaging.destination.name"); got != "{svc@a}" {
				t.Fatalf("destination %q", got)
			}
			return
		}
	}
	t.Fatal("no call span")
}
