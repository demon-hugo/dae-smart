// SPDX-License-Identifier: AGPL-3.0-only
package smart

import (
	"fmt"
	"testing"
	"time"
)

func TestDecisionsSiteSnapshotAndFailureEvent(t *testing.T) {
	e, _ := clockEngine()
	cs := candidates()
	_, tk := e.Pick("www.example.com", 0, cs)
	tk.Response(100 * time.Millisecond)
	if got := e.NodeTag("a"); got != tk.node {
		t.Fatalf("NodeTag = %q, ticket node = %q", got, tk.node)
	}

	snap := e.Decisions(-1, 10, 10)
	if len(snap.Sites) != 1 {
		t.Fatalf("sites = %d", len(snap.Sites))
	}
	site := snap.Sites[0]
	if site.Label != "example.com" || site.SiteID == "" {
		t.Fatalf("site identity = %+v", site)
	}
	b := site.Buckets[0]
	if !b.Present || b.Node != tk.node || b.Samples != 1 || b.AverageMs <= 0 || !b.Confirmed {
		t.Fatalf("tcp4 bucket = %+v", b)
	}
	if site.Buckets[1].Present {
		t.Fatalf("unused bucket reported: %+v", site.Buckets[1])
	}

	idx, retry := e.Pick("www.example.com", 0, cs[1:])
	if idx != 1 {
		t.Fatalf("retry index = %d", idx)
	}
	retry.Response(50 * time.Millisecond)
	snap = e.Decisions(-1, 10, 10)
	if len(snap.Events) != 1 {
		t.Fatalf("events = %+v", snap.Events)
	}
	ev := snap.Events[0]
	if ev.Reason != ReasonConnectionFailure || ev.Bucket != 0 || ev.From != e.NodeTag("a") || ev.To != e.NodeTag("b") || ev.SiteID != site.SiteID || ev.SiteLabel != "example.com" {
		t.Fatalf("failure event = %+v", ev)
	}
	if got := snap.Sites[0].Buckets[0]; got.Node != e.NodeTag("b") || got.Samples != 1 {
		t.Fatalf("bucket after switch = %+v", got)
	}
}

func TestHardFailureAddsDecayedNodeFlakePenalty(t *testing.T) {
	e, now := clockEngine()
	id := "a"
	cs := []Candidate{{ID: id, Index: 0, Probe: 100 * time.Millisecond}}
	_, tk := e.Pick("site-one.example.com", 0, cs)
	before := e.score(e.NodeTag(id), 0, nil, *now, 300, 1)
	tk.Failure()
	n := e.nodes[e.NodeTag(id)]
	if n.flake[0] != 200 || n.flakeAt[0].IsZero() {
		t.Fatalf("flake = %v at %v", n.flake[0], n.flakeAt[0])
	}
	after := e.score(e.NodeTag(id), 0, nil, *now, 300, 1)
	if after <= before {
		t.Fatalf("failure did not worsen score: before %v after %v", before, after)
	}
	*now = now.Add(2 * time.Minute)
	if got := e.score(e.NodeTag(id), 0, nil, *now, 300, 1); got >= after {
		t.Fatalf("flake did not decay: after %v later %v", after, got)
	}
	*now = now.Add(4 * time.Minute)
	n = e.nodes[e.NodeTag(id)]
	if penalty := decayPenalty(n.flake[0], now.Sub(n.flakeAt[0]), failurePenaltyWindow); penalty != 0 {
		t.Fatalf("flake penalty survived window: %v", penalty)
	}
}

func TestSwitchResetsSlowEvidence(t *testing.T) {
	e, now := clockEngine()
	cs := candidates()
	_, tk := e.Pick("example.com", 0, cs)
	tk.Response(100 * time.Millisecond)
	s := e.sites[tk.site]
	s.Slow[0] = 2
	s.slowAt[0] = *now
	if idx, _ := e.Pick("example.com", 0, cs[1:]); idx != 1 {
		t.Fatal("hard switch failed")
	}
	if s.Slow[0] != 0 || !s.slowAt[0].IsZero() {
		t.Fatalf("hard switch kept old slow evidence: %d %v", s.Slow[0], s.slowAt[0])
	}
}

func TestSparseSlowWindowsAccumulate(t *testing.T) {
	e, n := clockEngine()
	cs := candidates()
	cs[1].Probe = 250 * time.Millisecond
	_, tk := e.Pick("example.com", 0, cs)
	tk.Response(100 * time.Millisecond)
	for j := 0; j < 3; j++ {
		*n = n.Add(60 * time.Second)
		idx, reply := e.Pick("example.com", 0, cs)
		if idx != 0 {
			t.Fatalf("early switch on sparse sample %d: %d", j, idx)
		}
		reply.Response(5 * time.Second)
	}
	*n = n.Add(10 * time.Second)
	if idx, _ := e.Pick("example.com", 0, cs); idx != 1 {
		t.Fatalf("sparse slow samples did not switch: %d", idx)
	}
}

func TestFasterMemberDecisionEvent(t *testing.T) {
	e, n := clockEngine()
	cs := candidates()
	cs[1].Probe = 250 * time.Millisecond
	_, tk := e.Pick("example.com", 0, cs)
	tk.Response(100 * time.Millisecond)
	for j := 0; j < 3; j++ {
		*n = n.Add(10 * time.Second)
		idx, tt := e.Pick("example.com", 0, cs)
		if idx != 0 {
			t.Fatalf("switched early in window %d: %d", j, idx)
		}
		tt.Response(5 * time.Second)
	}
	*n = n.Add(10 * time.Second)
	idx, _ := e.Pick("example.com", 0, cs)
	if idx != 1 {
		t.Fatalf("soft switch index = %d", idx)
	}
	events := e.Decisions(-1, 10, 10).Events
	if len(events) != 1 || events[0].Reason != ReasonFasterMember || events[0].From != e.NodeTag("a") || events[0].To != e.NodeTag("b") || events[0].SlowWindows != 3 || events[0].BestMs <= 0 || events[0].LatencyMs <= events[0].BestMs {
		t.Fatalf("events = %+v", events)
	}
}

func TestDecisionRingBoundsAndLimits(t *testing.T) {
	e, n := clockEngine()
	for i := 0; i < maxDecisionEvents+5; i++ {
		e.recordDecision(Decision{At: time.Unix(int64(i), 0), SiteID: "s", Bucket: 0, Reason: ReasonConnectionFailure})
	}
	snap := e.Decisions(-1, 10, maxDecisionEvents+100)
	if len(snap.Events) != maxDecisionEvents {
		t.Fatalf("events = %d", len(snap.Events))
	}
	if snap.Events[0].At.Unix() != int64(maxDecisionEvents+4) || snap.Events[len(snap.Events)-1].At.Unix() != 5 {
		t.Fatalf("ring order: first %d last %d", snap.Events[0].At.Unix(), snap.Events[len(snap.Events)-1].At.Unix())
	}
	if got := len(e.Decisions(-1, 10, 5).Events); got != 5 {
		t.Fatalf("event limit = %d", got)
	}

	for i := 0; i < 5; i++ {
		host := fmt.Sprintf("site%d.com", i)
		_, tk := e.Pick(host, 0, candidates())
		tk.Response(time.Millisecond)
		*n = n.Add(time.Second)
	}
	snap = e.Decisions(-1, 2, 10)
	if len(snap.Sites) != 2 || snap.Sites[0].Label != "site4.com" || snap.Sites[1].Label != "site3.com" {
		t.Fatalf("site order/limit = %+v", snap.Sites)
	}
	snap = e.Decisions(0, 10, 10)
	for _, ev := range snap.Events {
		if ev.Bucket != 0 {
			t.Fatalf("bucket filter leaked %+v", ev)
		}
	}
}

func TestIPLiteralSiteStickinessAndLabel(t *testing.T) {
	e, _ := clockEngine()
	cs := []Candidate{{Index: 0, ID: "a", Probe: 100 * time.Millisecond}, {Index: 1, ID: "b", Probe: 100 * time.Millisecond}}
	first, tk := e.Pick("ip:203.0.113.7", 0, cs)
	tk.Response(50 * time.Millisecond)
	for i := 0; i < 5; i++ {
		idx, reply := e.Pick("ip:203.0.113.7", 0, cs)
		if idx != first {
			t.Fatalf("IP site rotated on pick %d: first %d got %d", i, first, idx)
		}
		reply.Response(50 * time.Millisecond)
	}
	snap := e.Decisions(-1, 10, 10)
	if len(snap.Sites) != 1 || snap.Sites[0].Label != "203.0.113.7" {
		t.Fatalf("IP decision site = %+v", snap.Sites)
	}
	if reg, svc := Site("203.0.113.7"); reg != "" || svc != "" {
		t.Fatalf("Site changed IP semantics: %q %q", reg, svc)
	}
	// Invalid IP hints do not create a site.
	if _, tk := e.Pick("ip:not-an-ip", 0, cs); tk == nil {
		t.Fatal("selection failed")
	}
	if got := len(e.Decisions(-1, 10, 10).Sites); got != 1 {
		t.Fatalf("invalid ip created site: %d", got)
	}
}

func TestSiteRecordEvictionKeepsRecent(t *testing.T) {
	e, now := clockEngine()
	nodes := make([]Candidate, 9)
	for i := range nodes {
		nodes[i] = Candidate{Index: i, ID: fmt.Sprintf("n%d", i), Probe: 100 * time.Millisecond}
	}
	_, tk := e.Pick("example.com", 0, nodes[:1])
	tk.Response(10 * time.Millisecond)
	// Keep the original preference live in another bucket while TCP4 rotates.
	_, udp := e.Pick("example.com", 2, nodes[:1])
	udp.Response(10 * time.Millisecond)
	for i := 1; i < len(nodes); i++ {
		*now = now.Add(time.Second)
		_, tk := e.Pick("example.com", 0, nodes[i:i+1])
		tk.Response(10 * time.Millisecond)
		*now = now.Add(time.Second)
	}
	s := e.sites[e.hash("site", "example.com")]
	if len(s.Nodes) != 8 {
		t.Fatalf("records = %d", len(s.Nodes))
	}
	if _, ok := s.Nodes[e.NodeTag("n0")]; !ok {
		t.Fatal("preferred record evicted")
	}
	if _, ok := s.Nodes[e.NodeTag("n1")]; ok {
		t.Fatal("oldest non-preferred record retained")
	}
	if _, ok := s.Nodes[e.NodeTag("n8")]; !ok {
		t.Fatal("new record missing")
	}
}

func TestJitterPenaltyFavorsStableLine(t *testing.T) {
	e, now := clockEngine()
	fill := func(id string, samples ...time.Duration) string {
		var node string
		for _, d := range samples {
			_, tk := e.Pick("host-"+id+".com", 0, []Candidate{{ID: id, Probe: 100 * time.Millisecond}})
			tk.Response(d)
			node = tk.node
		}
		return node
	}
	stable := fill("stable", 120*time.Millisecond, 120*time.Millisecond)
	unstable := fill("unstable", 20*time.Millisecond, 180*time.Millisecond)
	if got := e.nodes[unstable].Jitter[0].Value; got != 160 {
		t.Fatalf("jitter = %v", got)
	}
	stableScore := e.score(stable, 0, nil, *now, 300, 1)
	unstableScore := e.score(unstable, 0, nil, *now, 300, 1)
	if stableScore >= unstableScore {
		t.Fatalf("unstable line won: stable=%v unstable=%v", stableScore, unstableScore)
	}
	if stableScore >= 117.001 || unstableScore <= 100 {
		t.Fatalf("unexpected scores: stable=%v unstable=%v", stableScore, unstableScore)
	}
}

func TestFailurePenaltyDecaysSmoothly(t *testing.T) {
	e, now := clockEngine()
	_, tk := e.Pick("", 0, candidates()[:1])
	base := e.score(tk.node, 0, nil, *now, 300, 1)
	n := e.nodes[tk.node]
	n.Failure[0] = 1000
	n.FailureAt[0] = *now
	full := e.score(tk.node, 0, nil, *now, 300, 1)
	*now = now.Add(150 * time.Second)
	half := e.score(tk.node, 0, nil, *now, 300, 1)
	*now = now.Add(160 * time.Second)
	gone := e.score(tk.node, 0, nil, *now, 300, 1)
	if !(full > half && half > gone) || gone != base || full-base != 1000 {
		t.Fatalf("decay full=%v half=%v gone=%v base=%v", full, half, gone, base)
	}
	// Site failure penalty follows the same smooth decay and can drop to zero.
	e2, now2 := clockEngine()
	_, first := e2.Pick("example.com", 0, candidates()[:1])
	first.Response(100 * time.Millisecond)
	s := e2.sites[first.site]
	r := s.Nodes[first.node]
	r.Fails[0] = 2
	r.FailureAt[0] = *now2
	base2 := e2.score(first.node, 0, s, *now2, 300, 1)
	r.Fails[0] = 0
	r.FailureAt[0] = time.Time{}
	without := e2.score(first.node, 0, s, *now2, 300, 1)
	if base2-without != 1000 {
		t.Fatalf("site penalty = %v want 1000", base2-without)
	}
	*now2 = now2.Add(4 * time.Minute)
	r.Fails[0] = 2
	r.FailureAt[0] = now2.Add(-4 * time.Minute)
	late := e2.score(first.node, 0, s, *now2, 300, 1)
	if diff := late - without; diff < 199.999 || diff > 200.001 {
		t.Fatalf("decayed site penalty = %v want 200", diff)
	}
}

func TestSettledSpeedPreferenceYieldsToSiteSwitch(t *testing.T) {
	e, now := clockEngine()
	ids := []string{e.NodeTag("a"), e.NodeTag("b")}
	scores := []float64{100, 200}
	st := &speedState{bucket: 0, source: ids[0], alternate: ids[1], settled: true, preferUntil: now.Add(time.Minute)}
	e.speeds["k"] = st
	got, _ := e.speedPick("k", *now, ids, scores, 0, false, "sid", "label", 0)
	if got != 0 {
		t.Fatalf("settled trial overrode site switch: %d", got)
	}
	if !st.preferUntil.IsZero() || st.settled || st.alternate != "" {
		t.Fatalf("settled state not cleared: %+v", st)
	}
}

func TestDecisionSiteLimitedAndSlowTransferEvents(t *testing.T) {
	e, now := clockEngine()
	const host = "video.youtube.com"
	for range 3 {
		measure(t, e, host, 0, 100*time.Millisecond, 0)
	}
	for range 3 {
		measure(t, e, host, 0, time.Second, 0)
	}
	for range 2 {
		measure(t, e, host, 0, 150*time.Millisecond, 1)
	}
	measure(t, e, host, 0, 150*time.Millisecond, 1)
	events := e.Decisions(-1, 10, 10).Events
	foundSlow := false
	for _, ev := range events {
		if ev.Reason == ReasonSlowTransfer && ev.From != "" && ev.To != "" && ev.From != ev.To {
			foundSlow = true
		}
	}
	if !foundSlow {
		t.Fatalf("missing slow_transfer event: %+v", events)
	}
	// Re-run the site-limited path on a fresh engine and check its event.
	e2, _ := clockEngine()
	for range 3 {
		measure(t, e2, host, 0, 100*time.Millisecond, 0)
	}
	for range 3 {
		measure(t, e2, host, 0, time.Second, 0)
	}
	for range 2 {
		measure(t, e2, host, 0, time.Second, 1)
	}
	measure(t, e2, host, 0, time.Second, 0)
	foundLimited := false
	for _, ev := range e2.Decisions(-1, 10, 10).Events {
		if ev.Reason == ReasonSiteLimited && ev.SiteLabel == "Google" && ev.Bucket == 0 {
			foundLimited = true
		}
	}
	if !foundLimited {
		t.Fatalf("missing site_limited event: %+v", e2.Decisions(-1, 10, 10).Events)
	}
	_ = now
}
