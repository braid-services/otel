package procotel

import (
	"testing"
	"time"

	"braid.services/proc"
)

// Change one signal at a time; a real reconnect can change several.
//
// Guards I10.
func TestLinkChangeSignals(t *testing.T) {
	for name, next := range map[string]proc.LinkInfo{
		"established": {EstablishedAt: time.Unix(1, 0), Messages: 3, Bytes: 30},
		"restart":     {Peer: proc.NodeID{Incarnation: 1}, Messages: 3, Bytes: 30},
		"session":     {Sessions: 1, Messages: 3, Bytes: 30},
		"redial":      {Reconnects: 1, Messages: 3, Bytes: 30},
		"messages":    {Messages: 1, Bytes: 30},
		"bytes":       {Messages: 3, Bytes: 10},
	} {
		var tr traffic
		tr.add(proc.LinkInfo{Messages: 2, Bytes: 20})
		tr.add(next)
		next.Messages++
		next.Bytes += 10
		tr.add(next) // the same link, with more traffic
		msgs, bytes := 2+next.Messages, 20+next.Bytes
		if tr.sumMsgs != msgs || tr.sumBytes != bytes {
			t.Errorf("%s: got %d messages and %d bytes, want %d and %d", name, tr.sumMsgs, tr.sumBytes, msgs, bytes)
		}
	}
}
