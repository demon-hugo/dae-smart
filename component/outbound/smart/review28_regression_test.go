// SPDX-License-Identifier: AGPL-3.0-only

package smart

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func review28MediaWindow(e *Engine, pageDelay, mediaDelay time.Duration) {
	type reply struct {
		t     *Ticket
		delay time.Duration
	}
	replies := make([]reply, 0, 22)
	for range 20 {
		_, x := e.Pick("www.youtube.com", 1, candidates())
		replies = append(replies, reply{x, pageDelay})
	}
	for range 2 {
		_, x := e.Pick("cdn.googlevideo.com", 1, candidates())
		replies = append(replies, reply{x, mediaDelay})
	}
	for _, r := range replies {
		r.t.Response(r.delay)
	}
}

func TestReview28MediaScoringSelectsFasterMediaAlternative(t *testing.T) {
	e, n := clockEngine()
	for range 4 {
		*n = n.Add(10 * time.Second)
		review28MediaWindow(e, 50*time.Millisecond, 650*time.Millisecond)
	}
	if idx, _ := e.Pick("cdn.googlevideo.com", 1, candidates()); idx != 1 {
		t.Fatalf("media request after sustained slow media windows chose %d, want alternative", idx)
	}
}

func TestReview28MediaScoringUsesSeededMediaHistory(t *testing.T) {
	e, n := clockEngine()
	for range 5 {
		_, x := e.Pick("cdn.googlevideo.com", 1, candidates()[1:])
		x.Response(200 * time.Millisecond)
		*n = n.Add(time.Second)
	}
	_, x := e.Pick("www.youtube.com", 1, candidates()[:1])
	x.Response(50 * time.Millisecond)
	for range 4 {
		*n = n.Add(10 * time.Second)
		review28MediaWindow(e, 50*time.Millisecond, 650*time.Millisecond)
	}
	if idx, _ := e.Pick("cdn.googlevideo.com", 1, candidates()); idx != 1 {
		t.Fatalf("seeded fast media alternative not selected, got %d", idx)
	}
}

func TestReview28MediaScoringReverseMixedKeepsFastMedia(t *testing.T) {
	e, n := clockEngine()
	for range 3 {
		*n = n.Add(10 * time.Second)
		review28MediaWindow(e, 1500*time.Millisecond, 50*time.Millisecond)
	}
	if idx, _ := e.Pick("cdn.googlevideo.com", 1, candidates()); idx != 0 {
		t.Fatalf("fast media was switched because aggregate page samples were slow: %d", idx)
	}
}

func TestReview28MediaScoringBothSlowDoesNotSwitch(t *testing.T) {
	e, n := clockEngine()
	for range 5 {
		_, x := e.Pick("cdn.googlevideo.com", 1, candidates()[1:])
		x.Response(650 * time.Millisecond)
		*n = n.Add(time.Second)
	}
	_, a := e.Pick("www.youtube.com", 1, candidates()[:1])
	a.Response(50 * time.Millisecond)
	for range 4 {
		*n = n.Add(10 * time.Second)
		review28MediaWindow(e, 50*time.Millisecond, 650*time.Millisecond)
	}
	if idx, _ := e.Pick("cdn.googlevideo.com", 1, candidates()); idx != 0 {
		t.Fatalf("both slow media alternatives caused a switch: %d", idx)
	}
}

func TestReview28MediaScoringAlternativeRecovery(t *testing.T) {
	e, n := clockEngine()
	for range 4 {
		*n = n.Add(10 * time.Second)
		review28MediaWindow(e, 50*time.Millisecond, 650*time.Millisecond)
	}
	if idx, _ := e.Pick("cdn.googlevideo.com", 1, candidates()); idx != 1 {
		t.Fatalf("precondition: media alternative not selected: %d", idx)
	}
	tagA := e.NodeTag("a")
	good := average{}
	good.add(150, *n)
	e.nodes[tagA].Media[1] = good
	for _, s := range e.sites {
		if r := s.Nodes[tagA]; r != nil {
			r.Media[1] = good
		}
	}
	// The selected media alternative B degrades for several windows while
	// original A has fresh good media measurements.
	for range 6 {
		*n = n.Add(10 * time.Second)
		for range 2 {
			_, x := e.Pick("cdn.googlevideo.com", 1, candidates())
			x.Response(650 * time.Millisecond)
		}
	}
	if idx, _ := e.Pick("cdn.googlevideo.com", 1, candidates()); idx != 0 {
		t.Fatalf("recovered media node was not selected: %d", idx)
	}
}

func TestReview28SlowWindowDoesNotCommitFirstIncompleteMediaSample(t *testing.T) {
	e, n := clockEngine()
	for range 2 {
		_, x := e.Pick("cdn.googlevideo.com", 1, candidates())
		x.Response(1500 * time.Millisecond)
		*n = n.Add(10 * time.Second)
	}
	_, x := e.Pick("cdn.googlevideo.com", 1, candidates())
	x.Response(1500 * time.Millisecond)
	if idx, _ := e.Pick("www.youtube.com", 1, candidates()); idx != 0 {
		t.Fatalf("first slow media reply of incomplete window committed switch: %d", idx)
	}
	// The rest of the same window is fast: the completed window must not
	// become the third slow window either.
	for range 2 {
		_, x := e.Pick("cdn.googlevideo.com", 1, candidates())
		x.Response(50 * time.Millisecond)
	}
	if s := e.sites[x.site]; s.Slow[1] >= 3 {
		t.Fatalf("incomplete window became third slow streak: %d", s.Slow[1])
	}
	*n = n.Add(10 * time.Second)
	if idx, _ := e.Pick("cdn.googlevideo.com", 1, candidates()); idx != 0 {
		t.Fatalf("fast rest of third window still committed switch: %d", idx)
	}
}

func TestReview28SlowWindowDefersMediaOrderWithTwoSamplesPerWindow(t *testing.T) {
	e, n := clockEngine()
	for range 2 {
		*n = n.Add(10 * time.Second)
		for range 2 {
			_, x := e.Pick("cdn.googlevideo.com", 1, candidates())
			x.Response(1500 * time.Millisecond)
		}
	}
	*n = n.Add(10 * time.Second)
	_, first := e.Pick("cdn.googlevideo.com", 1, candidates())
	first.Response(1500 * time.Millisecond)
	if idx, _ := e.Pick("cdn.googlevideo.com", 1, candidates()); idx != 0 {
		t.Fatalf("first slow media reply of third window switched: %d", idx)
	}
	for range 2 {
		_, fast := e.Pick("cdn.googlevideo.com", 1, candidates())
		fast.Response(50 * time.Millisecond)
	}
	if s := e.sites[first.site]; s.Slow[1] >= 3 {
		t.Fatalf("mixed third window counted as slow: %d", s.Slow[1])
	}
	if idx, _ := e.Pick("cdn.googlevideo.com", 1, candidates()); idx != 0 {
		t.Fatalf("third window order still switched: %d", idx)
	}
}

func TestReview28RollbackDoesNotReviveRevokedSilences(t *testing.T) {
	e, _ := clockEngine()
	p := func() *Ticket { _, x := e.Pick("www.youtube.com", 0, candidates()[:1]); return x }
	x, y, z := p(), p(), p()
	x.Silent()
	y.Silent()
	z.Failure()
	x.Response(4 * time.Second)
	y.Response(4 * time.Second)
	r := e.sites[x.site].Nodes[x.node]
	if r.Fails[0] != 1 {
		t.Fatal("precondition", r.Fails[0])
	}
	for i := range 7 {
		id := fmt.Sprintf("rx%d", i)
		_, q := e.Pick(id+".com", 0, []Candidate{{ID: id}})
		q.Failure()
	}
	if !e.frozen[0] {
		t.Fatal("precondition: not frozen")
	}
	if r.Fails[0] != 0 || !r.FailureAt[0].IsZero() {
		t.Fatalf("freeze restored revoked failures: %d at %v", r.Fails[0], r.FailureAt[0])
	}
	if r.cooling(0, e.now()) {
		t.Fatal("revoked failures left an erroneous cooldown")
	}
}

func TestReview28RollbackKeepsPreWindowFailure(t *testing.T) {
	e, n := clockEngine()
	_, old := e.Pick("kept.example", 0, candidates()[:1])
	old.Failure()
	oldAt := *n
	*n = n.Add(11 * time.Second)
	for range 7 {
		id := fmt.Sprintf("pre-window-%d", len(e.pending))
		_, q := e.Pick(id+".com", 0, []Candidate{{ID: id}})
		q.Failure()
	}
	if !e.frozen[0] {
		t.Fatal("precondition: not frozen")
	}
	r := e.sites[old.site].Nodes[old.node]
	if r.Fails[0] != 1 || !r.FailureAt[0].Equal(oldAt) {
		t.Fatalf("rollback lost pre-window failure: %d at %v want 1 at %v", r.Fails[0], r.FailureAt[0], oldAt)
	}
}

func TestReview28ColdFailureRetainsSiteAcrossLeaseExpiry(t *testing.T) {
	e, n := clockEngine()
	c := candidates()[:1]
	pick := func() (int, *Ticket) { return e.Pick("first.example", 0, c) }
	_, a := pick()
	_, b := pick()
	a.Failure()
	b.Failure()
	*n = n.Add(2 * time.Second)
	if i, _ := pick(); i != -1 {
		t.Fatalf("2s cooldown lost: %d", i)
	}
	*n = n.Add(9 * time.Second) // 11s
	if i, _ := pick(); i != -1 {
		t.Fatalf("11s cooldown lost after 10s lease expiry: %d", i)
	}
	*n = n.Add(48 * time.Second) // 59s
	if i, _ := pick(); i != -1 {
		t.Fatalf("59s cooldown lost: %d", i)
	}
	*n = n.Add(2 * time.Second) // 61s
	i, ok := pick()
	if i != 0 || ok == nil {
		t.Fatalf("61s cooldown did not expire: %d %v", i, ok)
	}
	ok.Response(time.Millisecond)
	if r := e.sites[ok.site].Nodes[ok.node]; r.Fails[0] != 0 {
		t.Fatalf("success did not clear cooldown/record: %d", r.Fails[0])
	}
}

func TestReview28ReuseBackupScansPastDeadCachedBackup(t *testing.T) {
	e, _ := clockEngine()
	scope := new(LeaseScope)
	c := append(candidates(), Candidate{Index: 2, ID: "c", Probe: 300 * time.Millisecond, Priority: 1})
	_, x := e.PickWithScope("www.youtube.com", 1, c, scope)
	x.Response(time.Millisecond)
	// Cache hint was created with B as backup. B dies now; C remains alive.
	_, z := e.Reuse("cdn.googlevideo.com", 1, scope, func(i int) (Candidate, bool) { return c[i], i != 1 })
	if z == nil {
		t.Fatal("expected cache hit")
	}
	if !z.HasBackup() {
		t.Fatal("cached hint failed to reselect live backup C when B died")
	}
}

func TestReview28GenerationIsolatesOldTickets(t *testing.T) {
	e, _ := clockEngine()
	const h = "video.youtube.com"
	for range 3 {
		measure(t, e, h, 0, 100*time.Millisecond, 0)
	}
	for range 3 {
		measure(t, e, h, 0, time.Second, 0)
	}
	measure(t, e, h, 0, 150*time.Millisecond, 1)
	_, x := e.Pick(h, 0, candidates())
	if i, _ := e.Pick(h, 0, candidates()); i != 1 {
		t.Fatalf("precondition: trial node %d", i)
	}
	x.Response(time.Millisecond)
	site := e.sites[x.site]
	confirmed := site.confirmed[0]
	e.ResetDecisionEvents()
	x.Transfer(150 * time.Millisecond)
	if site.selected(0) != confirmed || site.confirmed[0] != confirmed {
		t.Fatal("old ticket rewrote site binding after publish")
	}
	var olds [3]*Ticket
	for i, id := range []string{"oa", "ob", "oc"} {
		_, olds[i] = e.Pick(fmt.Sprintf("old%d.com", i), 0, []Candidate{{ID: id}})
	}
	e.ResetDecisionEvents()
	before := e.Stats()["failure_samples"]
	for _, tk := range olds {
		tk.Failure()
	}
	if e.frozen[0] || len(e.events.buckets[0].nodes) != 0 {
		t.Fatal("old generation failures triggered freeze")
	}
	if e.Stats()["failure_samples"] != before {
		t.Fatal("old generation failure was adopted")
	}
}

func TestReview28ReuseReasonAccounting(t *testing.T) {
	e, _ := clockEngine()
	scope := new(LeaseScope)
	c := candidates()
	_, x := e.PickWithScope("a.example", 0, c, scope)
	x.Response(time.Millisecond)
	for range 3 {
		_, z := e.Reuse("a.example", 0, scope, func(i int) (Candidate, bool) { return c[i], true })
		if z == nil {
			t.Fatal("precondition")
		}
		z.Response(time.Millisecond)
	}
	s := e.Stats()
	var reasons uint64
	for k, v := range s {
		if strings.HasPrefix(k, "selection_reason_") {
			reasons += v
		}
	}
	if s["selections"] != reasons {
		t.Fatalf("selections=%d reasons=%d stats=%v", s["selections"], reasons, s)
	}
	if s["selection_reason_reuse"] != s["lease_hits"] {
		t.Fatalf("lease reuse reason=%d lease_hits=%d", s["selection_reason_reuse"], s["lease_hits"])
	}
}

func TestReview28IdleFreezeIsDistinguishedFromActiveFreeze(t *testing.T) {
	e, n := clockEngine()
	// Actively fail two independent buckets to engage the global collateral
	// freeze; UDP buckets have no traffic and should be reported as idle.
	for bucket := 0; bucket < 2; bucket++ {
		for i := 0; i < 3; i++ {
			_, x := e.Pick(fmt.Sprintf("bad%d-%d.example", bucket, i), bucket, []Candidate{{ID: fmt.Sprintf("n%d-%d", bucket, i)}})
			x.Failure()
		}
	}
	s := e.Stats()
	if s["frozen_active_tcp4"] != 1 || s["frozen_tcp4"] != 1 {
		t.Fatalf("active tcp4 freeze not classified: %v", s)
	}
	if s["frozen_idle_udp4"] != 1 || s["frozen_udp4"] != 0 {
		t.Fatalf("idle udp4 freeze not classified: %v", s)
	}
	*n = n.Add(11 * time.Second)
	for window := 0; window < 2; window++ {
		for i := 0; i < 2; i++ {
			_, x := e.Pick(fmt.Sprintf("good%d-%d.example", window, i), 0, []Candidate{{ID: fmt.Sprintf("g%d-%d", window, i)}})
			x.Response(time.Millisecond)
		}
		*n = n.Add(10 * time.Second)
	}
	if got := e.Stats()["frozen_ms_tcp4"]; got != 21000 {
		t.Fatalf("legacy active freeze duration changed: %d", got)
	}
}
