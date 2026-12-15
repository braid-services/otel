package procotel_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel"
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
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/otel"
	"braid.services/proc"
	"braid.services/proc/proctest"
)

type env struct {
	hooks  *procotel.Hooks
	tp     *sdktrace.TracerProvider // for a test's own spans
	spans  *tracetest.SpanRecorder
	reader *sdkmetric.ManualReader
}

func setup(t *testing.T) env {
	t.Helper()
	spans := tracetest.NewSpanRecorder()
	reader := sdkmetric.NewManualReader()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	h, err := procotel.New(
		procotel.WithTracerProvider(tp),
		procotel.WithMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))),
		procotel.WithPropagator(propagation.TraceContext{}),
	)
	if err != nil {
		t.Fatal(err)
	}
	return env{hooks: h, tp: tp, spans: spans, reader: reader}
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

// Guards I01, I02, I11, I13.
func TestTraceChainsAcrossProcessesAndNodes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := setup(t)
		c := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(e.hooks.Hooks())}, "a", "b")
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
		synctest.Wait() // both processes have run and exited, which ends their handling spans
		var fromHandler trace.SpanContext
		select {
		case fromHandler = <-handlerSpan:
		default:
			t.Fatal("sink never ran")
		}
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
		want := []struct {
			s          sdktrace.ReadOnlySpan
			key, value string
		}{
			{send1, "messaging.system", "braid"}, {proc2, "messaging.system", "braid"},
			{send2, "messaging.operation.type", "send"}, {proc2, "messaging.operation.type", "process"},
			{send2, "messaging.operation.name", "send"}, {proc2, "messaging.operation.name", "process"},
			{send2, "braid.message.type", "google.protobuf.Int64Value"}, {proc2, "braid.message.type", "google.protobuf.Int64Value"},
			{send2, "braid.pid", relay.PID().String()}, {proc2, "braid.pid", sink.PID().String()},
			{proc1, "braid.remote", ""}, {send1, "braid.remote", "false"},
			{proc2, "braid.mailbox.wait", "0"}, // the bubble's clock stands still
		}
		for _, w := range want {
			if got := attr(w.s, w.key); got != w.value {
				t.Errorf("%s: %s = %q, want %q", w.s.Name(), w.key, got, w.value)
			}
		}
	})
}

// A message's context is a context of the span handling it, so a span a
// handler starts from it is that span's child.
// Guards I16.
func TestAMessagesContextCarriesItsSpan(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := setup(t)
		c := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(e.hooks.Hooks())}, "a")
		a := c.Node("a")
		handled := make(chan trace.SpanContext, 1)
		sink, _ := a.Spawn(func(p *proc.Process[*wrapperspb.Int64Value]) error {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			ctx, cancel := m.Context(p.Context())
			defer cancel()
			handled <- trace.SpanContextFromContext(ctx)
			_, own := e.tp.Tracer("test").Start(ctx, "own")
			own.End()
			return nil
		}, proc.WithLabel("sink"))
		if err := sink.Send(t.Context(), a, wrapperspb.Int64(1)); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		ended := e.spans.Ended()
		handling := span(t, ended, "process google.protobuf.Int64Value", "sink")
		if got := <-handled; got.SpanID() != handling.SpanContext().SpanID() {
			t.Fatalf("the message's context has span %v, want the handling span %v", got.SpanID(), handling.SpanContext().SpanID())
		}
		i := slices.IndexFunc(ended, func(s sdktrace.ReadOnlySpan) bool { return s.Name() == "own" })
		if i < 0 || ended[i].Parent().SpanID() != handling.SpanContext().SpanID() {
			t.Fatalf("the handler's own span is not a child of the handling span: %v", ended)
		}
	})
}

func attr(s sdktrace.ReadOnlySpan, key string) string {
	for _, a := range s.Attributes() {
		if string(a.Key) == key {
			return a.Value.String()
		}
	}
	return ""
}

// Guards I01, I04, I07, I13.
func TestCallSpansAndDuration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := setup(t)
		c := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(e.hooks.Hooks())}, "a")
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
		synctest.Wait()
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
		// A call is a send to OpenTelemetry's messaging conventions, which
		// name no call.
		if attr(ok, "messaging.operation.type") != "send" || attr(ok, "messaging.operation.name") != "call" {
			t.Fatalf("call attrs %v", ok.Attributes())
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
		bounded(t, rm)
	})
}

// Guards I04.
func TestFailedSend(t *testing.T) {
	e := setup(t)
	_, done := e.hooks.Hooks().OnSend(proc.SendInfo{Body: wrapperspb.Int64(1)}, nil)
	done(proc.ErrNoConnection)
	s := span(t, e.spans.Ended(), "send google.protobuf.Int64Value", "")
	if s.Status().Code != codes.Error || attr(s, "error.type") != "noconnection" || len(s.Events()) == 0 {
		t.Fatalf("send status %v, attributes %v, events %v", s.Status(), s.Attributes(), s.Events())
	}
	if n := histCount(collect(t, e.reader), "braid.call.duration"); n != 0 {
		t.Fatalf("failed send recorded %d call durations", n)
	}
}

// Guards I04.
func TestWrongReplyType(t *testing.T) {
	for _, target := range []string{"a", "b"} {
		t.Run(target, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := setup(t)
				c := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(e.hooks.Hooks())}, "a", "b")
				ep, err := c.Node(target).Spawn(echo)
				if err != nil {
					t.Fatal(err)
				}
				_, err = ep.Call[*wrapperspb.StringValue](t.Context(), c.Node("a"), wrapperspb.Int64(1))
				if !errors.Is(err, proc.ErrType) {
					t.Fatalf("call: %v, want ErrType", err)
				}
				s := span(t, e.spans.Ended(), "call google.protobuf.Int64Value", "")
				if s.Status().Code != codes.Error || attr(s, "error.type") != "type" {
					t.Errorf("call status %v, attributes %v", s.Status(), s.Attributes())
				}
				if n := histCount(collect(t, e.reader), "braid.call.duration", procotel.AttrErrorType.String("type")); n != 1 {
					t.Errorf("%d call durations with error.type=type, want 1", n)
				}
			})
		})
	}
}

type slowProcessor struct{ tracetest.SpanRecorder }

func (*slowProcessor) OnStart(context.Context, sdktrace.ReadWriteSpan) { time.Sleep(time.Second) }
func (*slowProcessor) OnEnd(sdktrace.ReadOnlySpan)                     { time.Sleep(time.Second) }

// Guards I03, I04.
func TestDurationsExcludeSpanProcessing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := setup(t)
		e.tp.RegisterSpanProcessor(&slowProcessor{})
		h := e.hooks.Hooks()
		_, call := h.OnSend(proc.SendInfo{Call: true}, nil)
		time.Sleep(7 * time.Millisecond)
		call(nil)
		_, handle := h.OnReceive(proc.ReceiveInfo{}, nil)
		time.Sleep(5 * time.Millisecond)
		handle(nil)

		rm := collect(t, e.reader)
		for name, want := range map[string]float64{"braid.call.duration": 0.007, "braid.process.duration": 0.005} {
			d := find(rm, name).(metricdata.Histogram[float64])
			if len(d.DataPoints) != 1 || d.DataPoints[0].Count != 1 {
				t.Fatalf("%s: want one duration, got %v", name, d.DataPoints)
			}
			if got := d.DataPoints[0].Sum; got != want {
				t.Errorf("%s: %g s, want %g s", name, got, want)
			}
		}
	})
}

// Guards I04, I07, I08, I09, I11.
func TestMetrics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := setup(t)
		c := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(e.hooks.Hooks())}, "a", "b")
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
		// A backlog: two blocked processes of one label, the first with two
		// messages waiting, the second, a second later, with one.
		release := make(chan struct{})
		defer close(release)
		blocked := func(p *proc.Process[*wrapperspb.Int64Value]) error {
			for {
				if _, err := p.Receive(); err != nil {
					return err
				}
				<-release
			}
		}
		for _, sends := range []int{3, 2} {
			busy, _ := a.Spawn(blocked, proc.WithLabel("busy"))
			for range sends {
				_ = busy.Send(t.Context(), a, wrapperspb.Int64(0))
			}
			synctest.Wait()
			time.Sleep(time.Second)
		}
		// A link to b, then its loss.
		remote, _ := c.Node("b").Spawn(echo, proc.WithLabel("echo"))
		if _, err := remote.Call[*wrapperspb.Int64Value](t.Context(), a, wrapperspb.Int64(1)); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()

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
			{"braid.messages.received", []attribute.KeyValue{procotel.AttrLabel.String("busy")}, 2},
			{"braid.processes", []attribute.KeyValue{procotel.AttrLabel.String("busy")}, 2},
			{"braid.mailbox.depth", []attribute.KeyValue{procotel.AttrLabel.String("busy")}, 3},
			{"braid.links.up", []attribute.KeyValue{procotel.AttrPeer.String("b")}, 1},
		}
		for _, ch := range checks {
			if got := intValue(rm, ch.name, ch.attrs...); got != ch.want {
				t.Errorf("%s%v = %d, want %d", ch.name, ch.attrs, got, ch.want)
			}
		}
		if got := floatValue(rm, "braid.mailbox.oldest", procotel.AttrLabel.String("busy")); got != 2 {
			t.Errorf("oldest = %v, want 2", got)
		}
		if got := intValue(rm, "braid.link.messages", procotel.AttrPeer.String("b"), procotel.AttrDirection.String("out")); got == 0 {
			t.Error("no outbound link messages")
		}
		if got := intValue(rm, "braid.link.bytes", procotel.AttrPeer.String("b"), procotel.AttrDirection.String("in")); got == 0 {
			t.Error("no inbound link bytes")
		}
		if n := histCount(rm, "braid.mailbox.wait", procotel.AttrLabel.String("busy")); n != 2 {
			t.Errorf("%d mailbox waits recorded, want 2", n)
		}
		if n := histCount(rm, "braid.call.duration"); n != 1 {
			t.Errorf("%d call durations recorded, want the one call's", n)
		}

		c.Kill("b")
		synctest.Wait()
		if got := intValue(collect(t, e.reader), "braid.links.down", procotel.AttrPeer.String("b")); got != 1 {
			t.Errorf("links down = %d, want 1", got)
		}
		// Members come and go as the node's Membership says; the test cluster
		// has none, so the hooks are told as it would.
		e.hooks.Hooks().OnMemberUp(proc.Member{Name: "m", Incarnation: 1})
		e.hooks.Hooks().OnMemberDown(proc.Member{Name: "m", Incarnation: 1})
		rm = collect(t, e.reader)
		if up, down := intValue(rm, "braid.members.up", procotel.AttrPeer.String("m")), intValue(rm, "braid.members.down", procotel.AttrPeer.String("m")); up != 1 || down != 1 {
			t.Errorf("members up = %d, down = %d", up, down)
		}
		bounded(t, rm)
	})
}

// bounded fails t for a data point of rm with an attribute that is not one
// of the bounded keys: no metric carries a PID.
func bounded(t *testing.T, rm metricdata.ResourceMetrics) {
	t.Helper()
	keys := []attribute.Key{
		procotel.AttrLabel, procotel.AttrCall, procotel.AttrRemote, procotel.AttrReason,
		procotel.AttrMessageType, procotel.AttrPeer, procotel.AttrDirection, procotel.AttrErrorType,
	}
	check := func(name string, set attribute.Set) {
		for _, kv := range set.ToSlice() {
			if !slices.Contains(keys, kv.Key) {
				t.Errorf("%s carries %s", name, kv.Key)
			}
		}
	}
	points := 0
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			switch d := m.Data.(type) {
			case metricdata.Sum[int64]:
				for _, p := range d.DataPoints {
					check(m.Name, p.Attributes)
					points++
				}
			case metricdata.Gauge[int64]:
				for _, p := range d.DataPoints {
					check(m.Name, p.Attributes)
					points++
				}
			case metricdata.Gauge[float64]:
				for _, p := range d.DataPoints {
					check(m.Name, p.Attributes)
					points++
				}
			case metricdata.Histogram[float64]:
				for _, p := range d.DataPoints {
					check(m.Name, p.Attributes)
					points++
				}
			default:
				t.Errorf("%s: an aggregation bounded does not read, %T", m.Name, m.Data)
			}
		}
	}
	if points == 0 {
		t.Error("no data points")
	}
}

// traffic is what links to a peer carried one way.
type traffic struct{ messages, bytes int64 }

// counted is the link counters' traffic to peer, and points how many data
// points they have for it.
func counted(t *testing.T, r *sdkmetric.ManualReader, peer string) (tr traffic, points int) {
	t.Helper()
	rm := collect(t, r)
	out := []attribute.KeyValue{procotel.AttrPeer.String(peer), procotel.AttrDirection.String("out")}
	for _, name := range []string{"braid.link.messages", "braid.link.bytes"} {
		if d, ok := find(rm, name).(metricdata.Sum[int64]); ok {
			for _, p := range d.DataPoints {
				if has(p.Attributes, out[:1]) {
					points++
				}
			}
		}
	}
	return traffic{intValue(rm, "braid.link.messages", out...), intValue(rm, "braid.link.bytes", out...)}, points
}

// carried is what n's outbound link to peer carried, as n's snapshot says.
func carried(t *testing.T, n *proc.Node, peer string) (traffic, time.Time) {
	t.Helper()
	for _, l := range n.Info().Links {
		if l.Peer.Name == peer && l.Outbound && l.State == proc.LinkUp {
			return traffic{int64(l.Messages), int64(l.Bytes)}, l.EstablishedAt
		}
	}
	t.Fatalf("no link to %s", peer)
	return traffic{}, time.Time{}
}

// anything answers every call with 0.
func anything(p *proc.Process[proto.Message]) error {
	for {
		m, err := p.Receive()
		if err != nil {
			return err
		}
		if m.IsCall() {
			_ = m.Reply(wrapperspb.Int64(0), nil)
		}
	}
}

// The link counters add up the traffic of every link to a peer: a link that
// breaks does not take its counts with it, and a new one adds to them.
//
// Guards I10.
func TestLinkCountersNeverGoBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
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
		sent := func() traffic {
			tr, _ := counted(t, e.reader, "b")
			return tr
		}
		call := func() {
			t.Helper()
			remote, err := c.Node("b").Spawn(echo)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := remote.Call[*wrapperspb.Int64Value](t.Context(), a, wrapperspb.Int64(1)); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
		}
		call()
		call()
		before := sent()
		if want, _ := carried(t, a, "b"); before != want {
			t.Fatalf("%v, want the link's %v", before, want)
		}
		if again := sent(); again != before {
			t.Fatalf("collected again with nothing sent, %v, want %v", again, before)
		}
		c.Kill("b")
		synctest.Wait()
		if err := proc.Named[*wrapperspb.Int64Value]("b", "x").Send(t.Context(), a, wrapperspb.Int64(0)); err == nil {
			t.Fatal("sent to a node that is gone")
		}
		if gone := sent(); gone != before {
			t.Fatalf("with the link gone, %v, want %v", gone, before)
		}
		c.Restart("b")
		time.Sleep(100 * time.Millisecond) // past the backoff
		for range 3 {                      // the new link carries more than the old one did
			call()
		}
		now, _ := carried(t, a, "b")
		if after, want := sent(), (traffic{before.messages + now.messages, before.bytes + now.bytes}); after != want {
			t.Fatalf("after a new link, %v, want %v: %v before, and the new link's", after, want, before)
		}
	})
}

// A peer whose link broke, which a node that does not back off from it
// lists no more, keeps its counters, and a new link adds to them.
//
// Guards I10.
func TestLinkCountersKeepAPeerNoLongerListed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := setup(t)
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		reg, err := e.hooks.Observe(a)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = reg.Unregister() }()
		call := func() {
			t.Helper()
			remote, err := c.Node("b").Spawn(anything)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := remote.Call[*wrapperspb.Int64Value](t.Context(), a, wrapperspb.Int64(1)); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
		}
		call()
		call()
		before, _ := counted(t, e.reader, "b")
		c.Kill("b")
		synctest.Wait()
		if links := a.Info().Links; len(links) != 0 {
			t.Fatalf("links %+v, want none", links)
		}
		if gone, _ := counted(t, e.reader, "b"); gone != before {
			t.Fatalf("with b listed no more, %v, want %v", gone, before)
		}
		time.Sleep(time.Second) // the next link comes up at another instant
		c.Restart("b")
		call()
		now, _ := carried(t, a, "b")
		want := traffic{before.messages + now.messages, before.bytes + now.bytes}
		if after, _ := counted(t, e.reader, "b"); after != want {
			t.Fatalf("after a new link, %v, want %v: %v before, and the new link's %v", after, want, before, now)
		}
	})
}

// A peer with no link, backed off from, has no link counters, and the
// peers after it in the node's snapshot are counted all the same.
//
// Guards I10.
func TestLinkCountersSkipAPeerWithNoLink(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := setup(t)
		backoff := proctest.WithConfig(func(name string, cfg *proc.Config) {
			if name == "a" {
				cfg.DialBackoff = time.Second
			}
		})
		c := proctest.NewWith(t, []proctest.Option{backoff}, "a", "b", "c")
		a := c.Node("a")
		reg, err := e.hooks.Observe(a)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = reg.Unregister() }()
		c.Kill("b")
		if err := proc.Named[*wrapperspb.Int64Value]("b", "x").Send(t.Context(), a, wrapperspb.Int64(0)); err == nil {
			t.Fatal("sent to a node that is gone")
		}
		if links := a.Info().Links; len(links) != 1 || links[0].Peer.Name != "b" || links[0].State != proc.LinkDown {
			t.Fatalf("links %+v, want b's, backed off from", links)
		}
		remote, err := c.Node("c").Spawn(anything)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := remote.Call[*wrapperspb.Int64Value](t.Context(), a, wrapperspb.Int64(1)); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if _, points := counted(t, e.reader, "b"); points != 0 {
			t.Errorf("%d link counters for b, which a never had a link to", points)
		}
		want, _ := carried(t, a, "c")
		if got, _ := counted(t, e.reader, "c"); got != want {
			t.Errorf("c: %v, want the link's %v", got, want)
		}
	})
}

// A peer seen later must not displace an earlier one into the SDK's overflow.
//
// Guards I10.
func TestLinkCounterOverflow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := sdkmetric.NewManualReader(sdkmetric.WithTemporalitySelector(sdkmetric.DeltaTemporalitySelector))
		mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(r), sdkmetric.WithCardinalityLimit(2))
		h, err := procotel.New(procotel.WithMeterProvider(mp))
		if err != nil {
			t.Fatal(err)
		}
		c := proctest.New(t, "a", "b", "c")
		a := c.Node("a")
		reg, err := h.Observe(a)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = reg.Unregister() }()
		send := func(peer string, body proto.Message) {
			t.Helper()
			remote, err := c.Node(peer).Spawn(anything)
			if err != nil {
				t.Fatal(err)
			}
			if err := remote.Send(t.Context(), a, body); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
		}
		send("c", wrapperspb.Int64(1))
		collect(t, r)
		send("b", wrapperspb.Bytes(make([]byte, 1000))) // sorts before c in Node.Info
		want, _ := carried(t, a, "b")
		rm := collect(t, r)
		overflow := attribute.Bool("otel.metric.overflow", true)
		if got := intValue(rm, "braid.link.bytes", overflow); got != want.bytes {
			t.Fatalf("overflow: %d bytes, want b's %d", got, want.bytes)
		}
		for range 64 {
			rm := collect(t, r)
			for _, name := range []string{"braid.link.messages", "braid.link.bytes"} {
				for _, p := range find(rm, name).(metricdata.Sum[int64]).DataPoints {
					if p.Value != 0 {
						t.Fatalf("%s %v changed by %d without traffic", name, p.Attributes, p.Value)
					}
				}
			}
		}
	})
}

// A new link can come up at the same instant even with higher counts.
//
// Guards I10.
func TestLinkCountersNoticeANewLinkAtTheSameInstant(t *testing.T) {
	small, big := wrapperspb.Int64(1), wrapperspb.Bytes(make([]byte, 1000))
	cases := []struct {
		name     string
		old, new []proto.Message
	}{
		{"more messages and bytes", []proto.Message{small}, []proto.Message{small, small}},
		{"fewer messages, more bytes", []proto.Message{small, small, small}, []proto.Message{big}},
		{"more messages, fewer bytes", []proto.Message{big}, []proto.Message{small, small, small}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := setup(t)
				c := proctest.New(t, "a", "b")
				a := c.Node("a")
				reg, err := e.hooks.Observe(a)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = reg.Unregister() }()
				calls := func(bodies []proto.Message) {
					t.Helper()
					remote, err := c.Node("b").Spawn(anything)
					if err != nil {
						t.Fatal(err)
					}
					for _, body := range bodies {
						if _, err := remote.Call[*wrapperspb.Int64Value](t.Context(), a, body); err != nil {
							t.Fatal(err)
						}
					}
					synctest.Wait()
				}
				calls(tc.old)
				before, _ := counted(t, e.reader, "b")
				old, oldAt := carried(t, a, "b")
				if before != old {
					t.Fatalf("%v, want the link's %v", before, old)
				}
				c.Kill("b")
				c.Restart("b")
				calls(tc.new)
				now, nowAt := carried(t, a, "b")
				if !nowAt.Equal(oldAt) {
					t.Fatalf("the new link came up at %v, the old at %v", nowAt, oldAt)
				}
				want := traffic{before.messages + now.messages, before.bytes + now.bytes}
				if after, _ := counted(t, e.reader, "b"); after != want {
					t.Fatalf("after a new link, %v, want %v: %v before, and the new link's %v", after, want, before, now)
				}
			})
		})
	}
}

// Guards I03, I05.
func TestDownIsTraced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := setup(t)
		c := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(e.hooks.Hooks())}, "a")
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
		synctest.Wait()
		s := span(t, e.spans.Ended(), "process proc.Down", "watcher")
		if attr(s, "braid.reason") != "stop" || s.Status().Code != codes.Error {
			t.Fatalf("%v %v", s.Attributes(), s.Status())
		}
		// proc measures no wait for a Down: its Waited is 0.
		rm := collect(t, e.reader)
		if attr(s, "braid.mailbox.wait") != "" || histCount(rm, "braid.mailbox.wait", procotel.AttrLabel.String("watcher")) != 0 {
			t.Fatalf("a Down's mailbox wait recorded: %v", s.Attributes())
		}
		if n := intValue(rm, "braid.messages.received", procotel.AttrLabel.String("watcher")); n != 1 {
			t.Fatalf("%d taken from the watcher's mailbox, want the Down", n)
		}
	})
}

// Guards I05.
func TestExitedIsTraced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := setup(t)
		c := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(e.hooks.Hooks())}, "a")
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
		synctest.Wait()
		s := span(t, e.spans.Ended(), "process proc.Exited", "linker")
		if attr(s, "braid.reason") != "stop" || attr(s, "braid.exited.pid") != ep.PID().String() || attr(s, "braid.mailbox.wait") != "" {
			t.Fatalf("%v", s.Attributes())
		}
		if n := histCount(collect(t, e.reader), "braid.mailbox.wait", procotel.AttrLabel.String("linker")); n != 0 {
			t.Fatalf("an Exited's mailbox wait recorded, %d", n)
		}
	})
}

// Guards I07.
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
		fmt.Errorf("sending: %w", proc.ErrNodeStopped):                  "stopped",
		&proc.LinkError{Peer: "b", Err: errors.New("x")}:                "noconnection",
		&proc.LinkError{Peer: "b", Err: proc.ErrLinkBusy, Unsent: true}: "busy",
		context.DeadlineExceeded:                                        "timeout", context.Canceled: "canceled",
		fmt.Errorf("wrapped: %w", &proc.RemoteError{Msg: "m"}): "remote",
		// A handler's error is remote, though it has a sentinel's text.
		&proc.RemoteError{Msg: proc.ErrNodeStopped.Error()}: "remote",
		&proc.RemoteError{Msg: proc.ErrNoProc.Error()}:      "remote",
		// proc answers a reply too large to carry so.
		&proc.RemoteError{Msg: proc.ErrTooLarge.Error()}: "too_large",
		// A link failed by the local node stopping is stopped.
		&proc.LinkError{Peer: "b", Err: proc.ErrNodeStopped}: "stopped",
		errors.New("encode"): "other",
	}
	for in, want := range errs {
		if got := procotel.ErrorType(in); got != want {
			t.Errorf("ErrorType(%v) = %q, want %q", in, got, want)
		}
	}
}

// New with no options takes the global providers and propagator, once:
// globals set later do not reach the hooks it made.
// Guards I11.
func TestDefaultsUseGlobals(t *testing.T) {
	tp, mp, prop := otel.GetTracerProvider(), otel.GetMeterProvider(), otel.GetTextMapPropagator()
	t.Cleanup(func() {
		otel.SetTracerProvider(tp)
		otel.SetMeterProvider(mp)
		otel.SetTextMapPropagator(prop)
	})
	spans := tracetest.NewSpanRecorder()
	reader := sdkmetric.NewManualReader()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)))
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	h, err := procotel.New()
	if err != nil {
		t.Fatal(err)
	}
	otel.SetTracerProvider(tracenoop.NewTracerProvider())
	otel.SetMeterProvider(noop.NewMeterProvider())
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator())

	md, done := h.Hooks().OnSend(proc.SendInfo{Body: wrapperspb.Int64(1)}, nil)
	done(nil)
	if n := len(spans.Ended()); n != 1 {
		t.Errorf("%d spans with the global tracer provider New saw, want 1", n)
	}
	if md["traceparent"] == "" {
		t.Errorf("no trace context with the global propagator New saw: %v", md)
	}
	if n := intValue(collect(t, reader), "braid.messages.sent"); n != 1 {
		t.Errorf("%d sends with the global meter provider New saw, want 1", n)
	}
}

// The hooks return copies: the metadata they are given may be shared.
// Guards I02, I06.
func TestHooksCopyMetadata(t *testing.T) {
	e := setup(t)
	md := proc.Metadata{"k": "v"}
	sent, done := e.hooks.Hooks().OnSend(proc.SendInfo{Body: wrapperspb.Int64(1)}, md)
	done(nil)
	before := maps.Clone(sent)
	got, end := e.hooks.Hooks().OnReceive(proc.ReceiveInfo{Body: wrapperspb.Int64(1)}, sent)
	end(nil)
	if !maps.Equal(md, proc.Metadata{"k": "v"}) {
		t.Errorf("OnSend changed what it was given: %v", md)
	}
	if !maps.Equal(sent, before) {
		t.Errorf("OnReceive changed what it was given: %v, was %v", sent, before)
	}
	if sent["k"] != "v" || sent["traceparent"] == "" || got["k"] != "v" || got["traceparent"] == "" || got["traceparent"] == sent["traceparent"] {
		t.Errorf("sent %v, received %v", sent, got)
	}
}

// A send of a nil proto.Message interface reaches OnSend with no body: its
// span names no type, and the hook does not panic.
//
// Guards I13.
func TestNilBody(t *testing.T) {
	e := setup(t)
	_, done := e.hooks.Hooks().OnSend(proc.SendInfo{}, nil)
	done(nil)
	if s := span(t, e.spans.Ended(), "send ", ""); attr(s, "braid.message.type") != "" {
		t.Fatalf("%v", s.Attributes())
	}
}

// Inject makes the sends made with a ctx children of its span: from a node,
// and from a process, over the span handling its message.
//
// Guards I15.
func TestInject(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := setup(t)
		c := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(e.hooks.Hooks())}, "a")
		a := c.Node("a")
		tracer := e.tp.Tracer("test")
		var sunk proc.Metadata // what the relay's send carried
		sink, _ := a.Spawn(func(p *proc.Process[*wrapperspb.Int64Value]) error {
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				sunk = m.Metadata
			}
		}, proc.WithLabel("sink"))
		var got proc.Metadata // what the relay's message carried
		relay, _ := a.Spawn(func(p *proc.Process[*wrapperspb.Int64Value]) error {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			got = m.Metadata
			ctx, load := tracer.Start(e.hooks.Extract(p.Context(), m.Metadata), "load")
			defer load.End()
			return sink.Send(e.hooks.Inject(ctx), p, m.Body)
		}, proc.WithLabel("relay"))

		ctx, request := tracer.Start(proc.WithMetadata(t.Context(), proc.Metadata{"k": "v"}), "request")
		ctx = e.hooks.Inject(ctx)
		if md := proc.MetadataFrom(ctx); md["k"] != "v" || md["traceparent"] == "" {
			t.Fatalf("metadata %v, want k and the request's trace context", md)
		}
		if err := relay.Send(ctx, a, wrapperspb.Int64(1)); err != nil {
			t.Fatal(err)
		}
		request.End()
		synctest.Wait()
		// Inject merges: the relay's send keeps what the relay inherited.
		if got["k"] != "v" || sunk["k"] != "v" {
			t.Errorf("the relay's message carried %v, its send %v, want k in both", got, sunk)
		}

		ended := e.spans.Ended()
		var load sdktrace.ReadOnlySpan
		for _, s := range ended {
			if s.Name() == "load" {
				load = s
			}
		}
		if load == nil {
			t.Fatal("the relay's own span never ended")
		}
		if s := span(t, ended, "send google.protobuf.Int64Value", ""); s.Parent().SpanID() != request.SpanContext().SpanID() {
			t.Errorf("the node's send is not a child of the request")
		}
		if s := span(t, ended, "send google.protobuf.Int64Value", "relay"); s.Parent().SpanID() != load.SpanContext().SpanID() {
			t.Errorf("the relay's send is not a child of its own span")
		}
		// A ctx with no span is returned as it is.
		bare := proc.WithMetadata(t.Context(), proc.Metadata{"k": "v"})
		if e.hooks.Inject(bare) != bare {
			t.Errorf("a ctx with no span changed: %v", proc.MetadataFrom(e.hooks.Inject(bare)))
		}
	})
}

// Inject merges: a field the propagator writes nothing for keeps what the
// process inherited, as baggage when the handler's span has none.
//
// Guards I15.
func TestInjectKeepsWhatItDoesNotWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := setup(t)
		h, err := procotel.New(
			procotel.WithTracerProvider(e.tp),
			procotel.WithPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{})),
		)
		if err != nil {
			t.Fatal(err)
		}
		a := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(h.Hooks())}, "a").Node("a")
		var sunk proc.Metadata // what the relay's send carried
		sink, _ := a.Spawn(func(p *proc.Process[*wrapperspb.Int64Value]) error {
			m, err := p.Receive()
			sunk = m.Metadata
			return err
		})
		var own trace.TraceID // a new root's: Start had no span to go under
		relay, _ := a.Spawn(func(p *proc.Process[*wrapperspb.Int64Value]) error {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			ctx, span := e.tp.Tracer("test").Start(p.Context(), "own") // not from Extract: no baggage
			defer span.End()
			own = span.SpanContext().TraceID()
			return sink.Send(h.Inject(ctx), p, m.Body)
		})
		if err := relay.Send(proc.WithMetadata(t.Context(), proc.Metadata{"baggage": "k=v"}), a, wrapperspb.Int64(1)); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if sunk["baggage"] != "k=v" || !strings.Contains(sunk["traceparent"], own.String()) {
			t.Fatalf("the relay's send carried %v, want its own span's trace and the baggage it inherited", sunk)
		}
	})
}

// A handling span ends when the process calls Receive again, with no error,
// or exits, with an error status if it exits abnormally.
// Guards I03.
func TestHandlingSpanEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := setup(t)
		c := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(e.hooks.Hooks())}, "a")
		a := c.Node("a")
		handled := func(label string) []sdktrace.ReadOnlySpan {
			var out []sdktrace.ReadOnlySpan
			for _, s := range e.spans.Ended() {
				if s.Name() == "process google.protobuf.Int64Value" && attr(s, "braid.label") == label {
					out = append(out, s)
				}
			}
			return out
		}
		ep, _ := a.Spawn(echo, proc.WithLabel("echo"))
		_ = ep.Send(t.Context(), a, wrapperspb.Int64(1))
		synctest.Wait()
		if got := handled("echo"); len(got) != 1 || got[0].Status().Code != codes.Unset {
			t.Fatalf("waiting in Receive again, ended %d, want 1 with no status", len(got))
		}
		_ = ep.Send(t.Context(), a, wrapperspb.Int64(-100)) // echo returns "boom"
		synctest.Wait()
		got := handled("echo")
		if len(got) != 2 || got[1].Status() != (sdktrace.Status{Code: codes.Error, Description: "boom"}) {
			t.Fatalf("after an abnormal exit, ended %d, want 2, the last with the error", len(got))
		}
		once, _ := a.Spawn(func(p *proc.Process[*wrapperspb.Int64Value]) error {
			_, err := p.Receive()
			return err
		}, proc.WithLabel("once"))
		_ = once.Send(t.Context(), a, wrapperspb.Int64(1))
		synctest.Wait()
		if got := handled("once"); len(got) != 1 || got[0].Status().Code != codes.Unset {
			t.Fatalf("after a normal exit, ended %d, want 1 with no status", len(got))
		}
		if n := histCount(collect(t, e.reader), "braid.process.duration", procotel.AttrLabel.String("echo")); n != 2 {
			t.Fatalf("%d handling durations of echo, want 2", n)
		}
	})
}

var errNoInstruments = errors.New("no instruments")

// failing is a meter provider whose meter fails to make New's instruments,
// or with gauges set Observe's, each error naming its instrument.
type failing struct {
	noop.MeterProvider
	gauges bool
}

func (f failing) Meter(string, ...metric.MeterOption) metric.Meter {
	return failingMeter{gauges: f.gauges}
}

type failingMeter struct {
	noop.Meter
	gauges bool
}

func (m failingMeter) Int64Counter(name string, opts ...metric.Int64CounterOption) (metric.Int64Counter, error) {
	if m.gauges {
		return m.Meter.Int64Counter(name, opts...)
	}
	return nil, fmt.Errorf("%w: %s", errNoInstruments, name)
}

func (m failingMeter) Float64Histogram(name string, opts ...metric.Float64HistogramOption) (metric.Float64Histogram, error) {
	if m.gauges {
		return m.Meter.Float64Histogram(name, opts...)
	}
	return nil, fmt.Errorf("%w: %s", errNoInstruments, name)
}

func (m failingMeter) Int64ObservableGauge(name string, opts ...metric.Int64ObservableGaugeOption) (metric.Int64ObservableGauge, error) {
	if !m.gauges {
		return m.Meter.Int64ObservableGauge(name, opts...)
	}
	return nil, fmt.Errorf("%w: %s", errNoInstruments, name)
}

func (m failingMeter) Float64ObservableGauge(name string, opts ...metric.Float64ObservableGaugeOption) (metric.Float64ObservableGauge, error) {
	if !m.gauges {
		return m.Meter.Float64ObservableGauge(name, opts...)
	}
	return nil, fmt.Errorf("%w: %s", errNoInstruments, name)
}

func (m failingMeter) Int64ObservableCounter(name string, opts ...metric.Int64ObservableCounterOption) (metric.Int64ObservableCounter, error) {
	if !m.gauges {
		return m.Meter.Int64ObservableCounter(name, opts...)
	}
	return nil, fmt.Errorf("%w: %s", errNoInstruments, name)
}

// Guards I12.
func TestInstrumentErrors(t *testing.T) {
	every := func(what string, err error, names ...string) {
		t.Helper()
		var want []string
		for _, n := range names {
			want = append(want, "no instruments: "+n)
		}
		if err == nil {
			t.Fatalf("%s: no error", what)
		}
		if got := strings.Split(err.Error(), "\n"); !slices.Equal(slices.Sorted(slices.Values(got)), slices.Sorted(slices.Values(want))) {
			t.Fatalf("%s: %q, want every instrument's error, %q", what, got, want)
		}
	}
	_, err := procotel.New(procotel.WithMeterProvider(failing{}))
	every("New", err, "braid.messages.sent", "braid.messages.received", "braid.processes.spawned", "braid.processes.exited",
		"braid.dead_letters", "braid.links.up", "braid.links.down", "braid.members.up", "braid.members.down",
		"braid.mailbox.wait", "braid.process.duration", "braid.call.duration")
	// Observe fails on its own instruments even when New's succeeded.
	h, err := procotel.New(procotel.WithMeterProvider(failing{gauges: true}))
	if err != nil {
		t.Fatal(err)
	}
	c := proctest.New(t, "a")
	_, err = h.Observe(c.Node("a"))
	every("Observe", err, "braid.processes", "braid.mailbox.depth", "braid.mailbox.oldest", "braid.link.messages", "braid.link.bytes")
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

// Guards I13.
func TestDestinationByName(t *testing.T) {
	e := setup(t)
	c := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(e.hooks.Hooks())}, "a")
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
