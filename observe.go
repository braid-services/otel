package procotel

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.opentelemetry.io/otel/metric"

	"braid.services/proc"
)

// Observe registers gauges read from node's snapshots at each collection:
// processes, mailbox depth and oldest message age per label, and counters of
// traffic per peer and direction. Those add up what each link to the peer
// had carried at the collections that saw it, so they never go back, though
// links break; what a link carries after the last collection before it
// breaks is not counted, and a peer's counters stay for as long as the
// registration, one series each way for every peer ever linked to.
// Unregister the returned registration when the node stops. Observe one
// node per meter provider: two nodes' gauges of a label, or link counters
// of a peer, would be one series.
func (h *Hooks) Observe(node *proc.Node) (metric.Registration, error) {
	var errs []error
	processes := h.gauge(&errs, "braid.processes", "Live processes, by label.", "{process}")
	depth := h.gauge(&errs, "braid.mailbox.depth", "Messages waiting in mailboxes, summed by label.", "{message}")
	oldest, err := h.meter.Float64ObservableGauge("braid.mailbox.oldest",
		metric.WithDescription("Age of the oldest waiting message, the maximum by label."), metric.WithUnit("s"))
	errs = append(errs, err)
	linkMessages, err := h.meter.Int64ObservableCounter("braid.link.messages",
		metric.WithDescription("Envelopes over links, by peer and direction."), metric.WithUnit("{message}"))
	errs = append(errs, err)
	linkBytes, err := h.meter.Int64ObservableCounter("braid.link.bytes",
		metric.WithDescription("Bytes over links, by peer and direction."), metric.WithUnit("By"))
	errs = append(errs, err)
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}

	type agg struct {
		count, depth int64
		oldest       float64
	}
	type way struct{ peer, dir string }
	var mu sync.Mutex
	totals := map[way]*traffic{}
	var order []*traffic // first seen first, so the SDK overflows the same series each time
	return h.meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		byLabel := map[string]*agg{}
		for _, p := range node.Processes() {
			a := byLabel[p.Label]
			if a == nil {
				a = &agg{}
				byLabel[p.Label] = a
			}
			a.count++
			a.depth += int64(p.Mailbox.Depth)
			a.oldest = max(a.oldest, p.Mailbox.OldestAge.Seconds())
		}
		for label, a := range byLabel {
			attrs := metric.WithAttributes(AttrLabel.String(label))
			o.ObserveInt64(processes, a.count, attrs)
			o.ObserveInt64(depth, a.depth, attrs)
			o.ObserveFloat64(oldest, a.oldest, attrs)
		}
		mu.Lock()
		defer mu.Unlock()
		for _, l := range node.Info().Links {
			if l.State != proc.LinkUp {
				continue // a peer backed off from: no link, no traffic
			}
			w := way{l.Peer.Name, "in"}
			if l.Outbound {
				w.dir = "out"
			}
			t := totals[w]
			if t == nil {
				t = &traffic{attrs: metric.WithAttributes(AttrPeer.String(w.peer), AttrDirection.String(w.dir))}
				totals[w] = t
				order = append(order, t)
			}
			t.add(l)
		}
		for _, t := range order {
			o.ObserveInt64(linkMessages, int64(t.sumMsgs), t.attrs)
			o.ObserveInt64(linkBytes, int64(t.sumBytes), t.attrs)
		}
		return nil
	}, processes, depth, oldest, linkMessages, linkBytes)
}

// traffic accumulates one direction of a peer's traffic across links.
type traffic struct {
	attrs             metric.ObserveOption
	link              linkID
	messages, bytes   uint64 // the link's counts at the last collection
	sumMsgs, sumBytes uint64
}

type linkID struct {
	established                       time.Time
	incarnation, sessions, reconnects uint64
}

func (t *traffic) add(l proc.LinkInfo) {
	id := linkID{l.EstablishedAt, l.Peer.Incarnation, l.Sessions, l.Reconnects}
	if id != t.link || l.Messages < t.messages || l.Bytes < t.bytes {
		t.link, t.messages, t.bytes = id, 0, 0
	}
	t.sumMsgs += l.Messages - t.messages
	t.sumBytes += l.Bytes - t.bytes
	t.messages, t.bytes = l.Messages, l.Bytes
}

// gauge makes an int64 gauge, adding its error to errs.
func (h *Hooks) gauge(errs *[]error, name, desc, unit string) metric.Int64ObservableGauge {
	g, err := h.meter.Int64ObservableGauge(name, metric.WithDescription(desc), metric.WithUnit(unit))
	*errs = append(*errs, err)
	return g
}
