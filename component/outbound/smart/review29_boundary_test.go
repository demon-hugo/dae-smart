// SPDX-License-Identifier: AGPL-3.0-only
package smart

import (
	"fmt"
	"testing"
	"time"
)

func TestReview29ClockBoundaryContracts(t *testing.T) {
	const t0n = int64(1800000000)
	t0 := time.Unix(t0n, 0)

	var a average
	a.add(100, t0)
	if !a.fresh(t0) || !a.fresh(t0.Add(freshTTL-time.Nanosecond)) {
		t.Fatal("average expired before freshTTL")
	}
	if a.fresh(t0.Add(freshTTL)) || a.fresh(t0.Add(freshTTL+time.Nanosecond)) {
		t.Fatal("average fresh past freshTTL boundary")
	}
	if a.fresh(t0.Add(-time.Nanosecond)) {
		t.Fatal("future average sample considered fresh")
	}

	if got := decayPenalty(500, failurePenaltyWindow-time.Nanosecond, failurePenaltyWindow); got <= 0 {
		t.Fatalf("penalty decayed before boundary: %v", got)
	}
	if got := decayPenalty(500, failurePenaltyWindow, failurePenaltyWindow); got != 0 {
		t.Fatalf("penalty survived exact window: %v", got)
	}
	if got := decayPenalty(500, -time.Nanosecond, failurePenaltyWindow); got != 0 {
		t.Fatalf("negative-age penalty = %v", got)
	}

	r := &record{}
	r.Fails[0] = 2
	r.FailureAt[0] = t0
	if !r.cooling(0, t0) || !r.cooling(0, t0.Add(time.Minute-time.Nanosecond)) {
		t.Fatal("cooling ended at or before one minute")
	}
	if r.cooling(0, t0.Add(time.Minute)) {
		t.Fatal("cooling survived exact one-minute boundary")
	}
	r.TrialUntil[0] = t0.Add(2 * time.Minute)
	if !r.cooling(0, t0.Add(time.Minute)) || !r.cooling(0, t0.Add(2*time.Minute-time.Nanosecond)) {
		t.Fatal("trial-limited candidate left cooling early")
	}
	if r.cooling(0, t0.Add(2*time.Minute)) {
		t.Fatal("trial-limited candidate cooled past deadline")
	}

	var h speedHistory
	h.add(t0, 100*time.Millisecond)
	h.expire(t0.Add(24*time.Hour - time.Nanosecond))
	if len(h.Minima) != 1 {
		t.Fatal("speed point expired before 24h boundary")
	}
	h.expire(t0.Add(24 * time.Hour))
	if len(h.Minima) != 0 {
		t.Fatal("speed point survived exact 24h boundary")
	}

	e, now := clockEngine()
	_, tk := e.Pick("boundary.example", 0, candidates())
	tk.Response(time.Millisecond)
	s := e.sites[tk.site]
	if s == nil {
		t.Fatal("missing site")
	}
	until := s.Until
	e.prune(until.Add(-time.Nanosecond))
	if e.sites[tk.site] == nil {
		t.Fatal("site expired before lease deadline")
	}
	e.prune(until)
	if e.sites[tk.site] != nil {
		t.Fatal("site survived exact lease deadline")
	}
	_ = now
}

func TestReview29CapacityAdjacentContracts(t *testing.T) {
	e, _ := clockEngine()
	cs := candidates()
	// Site capacity: 4095 stays below the limit; 4096 fills it; 4097 evicts LRU.
	for i := 0; i < maxSites-1; i++ {
		e.Pick(fmt.Sprintf("site%d.example", i), 0, cs)
	}
	if len(e.sites) >= maxSites {
		t.Fatalf("pre-capacity sites=%d", len(e.sites))
	}
	for i := len(e.sites); i < maxSites; i++ {
		e.Pick(fmt.Sprintf("site%d.example", i), 0, cs)
	}
	if len(e.sites) != maxSites || e.recency.Len() != maxSites {
		t.Fatalf("full capacity sites=%d recency=%d", len(e.sites), e.recency.Len())
	}
	e.Pick("overflow.example", 0, cs)
	if len(e.sites) != maxSites || e.stats["evictions"] == 0 {
		t.Fatalf("overflow sites=%d evictions=%d", len(e.sites), e.stats["evictions"])
	}
	// Node capacity: 8191 nodes stays below; 8192 fills; 8193 evicts.
	n := New()
	now := time.Unix(1800000000, 0)
	for i := 0; i < maxNodes-1; i++ {
		n.node(fmt.Sprintf("node%d", i), now)
	}
	if len(n.nodes) != maxNodes-1 {
		t.Fatalf("pre-capacity nodes=%d", len(n.nodes))
	}
	n.node("nodefill", now)
	if len(n.nodes) != maxNodes {
		t.Fatalf("full nodes=%d", len(n.nodes))
	}
	n.node("nodeoverflow", now)
	if len(n.nodes) != maxNodes || n.stats["evictions"] == 0 {
		t.Fatalf("node overflow nodes=%d evictions=%d", len(n.nodes), n.stats["evictions"])
	}
}
