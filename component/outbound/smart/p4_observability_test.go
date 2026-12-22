// SPDX-License-Identifier: AGPL-3.0-only
package smart

import (
	"testing"
	"time"
)

func TestSlowWindowDiagnostics(t *testing.T) {
	e, n := clockEngine()
	*n = n.Add(10 * time.Second)
	_, page := e.Pick("www.youtube.com", 1, candidates())
	page.Response(50 * time.Millisecond)
	var media []*Ticket
	for range 9 {
		_, x := e.Pick("cdn.googlevideo.com", 1, candidates())
		media = append(media, x)
	}
	for _, x := range media {
		x.Response(1500 * time.Millisecond)
	}
	b := e.Decisions(1, 10, 10).Sites[0].Buckets[1]
	if b.SlowSamples != 10 || b.SlowCount != 9 || b.SlowRatio != 0.9 || b.SlowP50Ms != 1500 || b.SlowP95Ms != 1500 {
		t.Fatalf("slow window diagnostics = %+v", b)
	}
}

func TestSelectionReasonCounters(t *testing.T) {
	e, _ := clockEngine()
	c := candidates()
	e.Pick("example.com", 0, c[:1])
	stats := e.Stats()
	if stats["selection_reason_initial"] != 1 {
		t.Fatalf("initial reason = %d", stats["selection_reason_initial"])
	}
	e.Pick("example.com", 0, c[:1])
	if got := e.Stats()["selection_reason_sticky"]; got != 1 {
		t.Fatalf("sticky reason = %d", got)
	}
	pinned := []Candidate{{ID: "a", Index: 0, Priority: 1, Pinned: true}}
	e.Pick("example.com", 0, pinned)
	if got := e.Stats()["selection_reason_pinned"]; got != 1 {
		t.Fatalf("pinned reason = %d", got)
	}
}
