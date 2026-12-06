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

## Example

Two nodes in one program for the example, each serving gRPC on a port of
its own, with procotel's hooks: a calls b's greeter while handling a
request, and the program prints the request's trace and two of b's
metrics.

```go
package main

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

func main() {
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
```

A node takes the hooks in its `Config`, and `Observe` reads its snapshots
at each collection. A send's span is a child of the span in the sender's
metadata, and a process's sends while it handles a message carry that
message's handling span, so a trace follows a message across processes
and nodes with no context threaded through handlers. `Inject` puts a span
of the application's own, as the request's here, in the metadata a send
carries. Inside a handler, `Extract(ctx, m.Metadata)` is a context whose
span is the one handling `m`, for the handler's own spans.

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
the mailbox, `braid.mailbox.wait`; a `Down`'s or an `Exited`'s the reason,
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

- [pkg.go.dev/braid.services/otel](https://pkg.go.dev/braid.services/otel):
  the API, each identifier with its contract.
- [docs/DESIGN.md](docs/DESIGN.md): why each part is as it is.
- [docs/INVARIANTS.md](docs/INVARIANTS.md): every promise, where the code
  keeps it, and the tests that fail when it breaks.
- [CHANGES.md](CHANGES.md): what changed, release by release.

## License

MIT: see [LICENSE](LICENSE).
