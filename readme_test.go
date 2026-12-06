package procotel_test

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"slices"
	"strings"
	"time"

	procotel "braid.services/otel"
	"braid.services/proc"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func Example() {
	if err := run(context.Background(), os.Stdout); err != nil {
		log.Fatal(err)
	}
	// It prints:
	// request
	//   call google.protobuf.StringValue
	//     process google.protobuf.StringValue
	// braid.messages.received{braid.label=greeter} 1
	// braid.processes{braid.label=greeter} 1
}

// run starts two nodes, a and b, in one program for the example, with
// procotel's hooks, and calls b's greeter from a while handling a request:
// it prints the request's trace and some of what b's metrics recorded.
func run(ctx context.Context, out io.Writer) error {
	// An application exports its spans and metrics, with OTLP for
	// instance; here they stay in memory, for the program to print. With
	// no options, New uses OpenTelemetry's global providers and
	// propagator, and the global propagator carries nothing until set.
	spans := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(spans))
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	hooks, err := procotel.New(
		procotel.WithTracerProvider(tp),
		procotel.WithMeterProvider(mp),
		procotel.WithPropagator(propagation.TraceContext{}),
	)
	if err != nil {
		return err
	}

	nodes, stop, err := start(ctx, hooks, "a", "b")
	if err != nil {
		return err
	}
	a, b := nodes[0], nodes[1]
	stopped := false
	defer func() {
		if !stopped {
			stop()
		}
	}()
	// b's processes, mailboxes and links, read at each collection.
	reg, err := hooks.Observe(b)
	if err != nil {
		return err
	}
	defer func() { _ = reg.Unregister() }()
	if _, err := b.Spawn(greet, proc.WithName("greeter"), proc.WithLabel("greeter")); err != nil {
		return err
	}

	// The request's span is the call's parent: Inject puts it in the
	// metadata the call carries.
	reqCtx, request := tp.Tracer("example").Start(ctx, "request")
	_, err = proc.Named[*wrapperspb.StringValue]("b", "greeter").Call[*wrapperspb.StringValue](hooks.Inject(reqCtx), a, wrapperspb.String("a"))
	request.End()
	if err != nil {
		return err
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &rm); err != nil {
		return err
	}
	// Stopping the nodes ends the greeter's span, if its next Receive has not.
	stop()
	stopped = true

	_, err = fmt.Fprint(out, traceText(spans.GetSpans()), metricsText(rm, "braid.messages.received", "braid.processes"))
	return err
}

// start starts a node for each name, each serving gRPC on a port of its own
// and finding the others there, and returns what stops them.
func start(ctx context.Context, hooks *procotel.Hooks, names ...string) ([]*proc.Node, func(), error) {
	listeners, addrs := map[string]net.Listener{}, proc.StaticResolver{}
	var nodes []*proc.Node
	var servers []*grpc.Server
	stop := func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		for i, node := range nodes {
			_ = node.Stop(ctx)
			servers[i].Stop()
		}
		for _, ln := range listeners {
			_ = ln.Close()
		}
	}
	for _, name := range names {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			stop()
			return nil, nil, err
		}
		listeners[name], addrs[name] = ln, ln.Addr().String()
	}
	for _, name := range names {
		node, err := proc.NewNode(proc.Config{
			Name:     name,
			Resolver: addrs,
			Admit:    proc.AdmitAll, // any peer: no credentials in this example
			DialOptions: func(string) []grpc.DialOption {
				return []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
			},
			Hooks: hooks,
		})
		if err != nil {
			stop()
			return nil, nil, err
		}
		srv := grpc.NewServer()
		node.Register(srv)
		go func() { _ = srv.Serve(listeners[name]) }()
		nodes, servers = append(nodes, node), append(servers, srv)
		if err := node.Start(ctx); err != nil {
			stop()
			return nil, nil, err
		}
	}
	return nodes, stop, nil
}

// greet answers each call with a greeting.
func greet(p *proc.Process[*wrapperspb.StringValue]) error {
	for {
		m, err := p.Receive()
		if err != nil {
			return err
		}
		_ = m.Reply(wrapperspb.String("hello, "+m.Body.GetValue()), nil)
	}
}

// traceText lists each span under its parent, a line each.
func traceText(spans tracetest.SpanStubs) string {
	var b strings.Builder
	var walk func(parent string, depth int)
	walk = func(parent string, depth int) {
		for _, s := range spans {
			id := ""
			if s.Parent.HasSpanID() {
				id = s.Parent.SpanID().String()
			}
			if id == parent {
				b.WriteString(strings.Repeat("  ", depth) + s.Name + "\n")
				walk(s.SpanContext.SpanID().String(), depth+1)
			}
		}
	}
	walk("", 0)
	return b.String()
}

// metricsText lists the named counters and gauges, a line for each data
// point, sorted.
func metricsText(rm metricdata.ResourceMetrics, names ...string) string {
	var lines []string
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if !slices.Contains(names, m.Name) {
				continue
			}
			var points []metricdata.DataPoint[int64]
			switch d := m.Data.(type) {
			case metricdata.Sum[int64]:
				points = d.DataPoints
			case metricdata.Gauge[int64]:
				points = d.DataPoints
			}
			for _, p := range points {
				lines = append(lines, fmt.Sprintf("%s{%s} %d\n", m.Name, p.Attributes.Encoded(attribute.DefaultEncoder()), p.Value))
			}
		}
	}
	slices.Sort(lines)
	return strings.Join(lines, "")
}
