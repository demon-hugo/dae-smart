// SPDX-License-Identifier: AGPL-3.0-only
package smart

import (
	"path/filepath"
	"testing"
	"time"
)

func TestReviewLease(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	e := New()
	if err := e.Open(dir, "g"); err != nil {
		t.Fatal(err)
	}
	c := candidates()
	_, a := e.Pick("example.com", 0, c[:1])
	a.Response(time.Millisecond * 10)
	_, b := e.Pick("example.com", 0, c[1:])
	b.Failure()
	if err := e.Save(); err != nil {
		t.Fatal(err)
	}
	f := New()
	if err := f.Open(dir, "g"); err != nil {
		t.Fatal(err)
	}
	i, _ := f.Pick("example.com", 0, c)
	if i != 0 {
		t.Errorf("reopened choice=%d, want confirmed A=0, B=1 never succeeded", i)
	}
}

func TestReviewFreeze(t *testing.T) {
	e, _ := clockEngine()
	for _, id := range []string{"a", "b", "c"} {
		_, x := e.Pick(id+".com", 0, []Candidate{{ID: id}})
		x.Failure()
	}
	if !e.frozen[0] {
		t.Fatal("precondition")
	}
	for _, id := range []string{"a", "b", "c"} {
		if n := e.nodes[e.NodeTag(id)]; n != nil {
			if n.flake[0] != 0 {
				t.Error("outage residual")
			}
		}
	}
}

func TestReviewSettle(t *testing.T) {
	for _, delay := range []int{10, 15, 3600} {
		e, n := clockEngine()
		start := *n
		for _, id := range []string{"a", "b"} {
			_, x := e.Pick(id+".com", 0, candidates()[:1])
			x.Failure()
			*n = n.Add(5 * time.Second)
		}
		*n = start.Add(time.Duration(delay) * time.Second)
		e.Pick("else.com", 0, candidates())
		if delay == 10 {
			*n = n.Add(5 * time.Second)
			e.Pick("else.com", 0, candidates())
		}
		x := e.nodes[e.NodeTag("a")]
		t.Log(delay, x.Failure[0], n.Sub(x.FailureAt[0]))
		if delay == 3600 && x.Failure[0] > 0 {
			t.Error("expired failure applied as new")
		}
	}
}

func TestReviewLate(t *testing.T) {
	e, n := clockEngine()
	c := candidates()[:1]
	_, a := e.Pick("example.com", 0, c)
	_, b := e.Pick("example.com", 0, c)
	*n = n.Add(11 * time.Second)
	_, fresh := e.Pick("example.com", 0, c)
	fresh.Response(time.Millisecond)
	if fresh.seq == a.seq {
		t.Fatal("precondition")
	}
	a.Failure()
	b.Failure()
	if i, _ := e.Pick("example.com", 0, c); i < 0 {
		t.Error("old tickets blocked fresh lease")
	}
}

func TestReviewExpiredSlow(t *testing.T) {
	e, n := clockEngine()
	c := candidates()
	c[1].Probe = 250 * time.Millisecond
	_, a := e.Pick("example.com", 0, c)
	a.Response(100 * time.Millisecond)
	for range 3 {
		*n = n.Add(time.Minute)
		_, b := e.Pick("example.com", 0, c)
		b.Response(5 * time.Second)
	}
	*n = n.Add(6 * time.Minute)
	if i, _ := e.Pick("example.com", 0, c); i != 0 {
		t.Errorf("expired slow windows caused switch to %d", i)
	}
}

func TestReviewUnconfirmedTransfer(t *testing.T) {
	e, _ := clockEngine()
	const h = "video.youtube.com"
	for range 3 {
		measure(t, e, h, 0, 100*time.Millisecond, 0)
	}
	for range 3 {
		measure(t, e, h, 0, time.Second, 0)
	}
	i, _ := e.Pick(h, 0, candidates())
	if i != 1 {
		t.Fatal("precondition")
	}
	for _, v := range e.Decisions(-1, 10, 10).Events {
		if v.Reason == ReasonSlowTransfer {
			t.Error("reported slow_transfer before alternate received any data")
		}
	}
}

func TestReviewCrossBucket(t *testing.T) {
	e, _ := clockEngine()
	c := candidates()
	_, a := e.Pick("example.com", 0, c[:1])
	_, b := e.Pick("example.com", 1, c[1:])
	a.Response(time.Millisecond)
	b.Failure()
	if !e.sites[a.site].Confirmed {
		t.Error("TCP6 reservation suppressed successful TCP4 confirmation")
	}
}

func TestReviewExpiredView(t *testing.T) {
	e, n := clockEngine()
	_, a := e.Pick("example.com", 0, candidates())
	a.Response(time.Millisecond)
	*n = n.Add(61 * time.Minute)
	if len(e.Decisions(-1, 10, 10).Sites) > 0 {
		t.Error("expired lease still listed after 61 minutes without traffic")
	}
}

func TestReviewFreezePreservesPriorHistory(t *testing.T) {
	e, n := clockEngine()
	const node = "a"
	_, first := e.Pick("old.example", 0, []Candidate{{ID: node}})
	first.Failure()
	prior := e.nodes[e.NodeTag(node)].flake[0]
	priorAt := e.nodes[e.NodeTag(node)].flakeAt[0]
	if prior == 0 {
		t.Fatal("precondition: prior flake missing")
	}
	*n = n.Add(11 * time.Second)
	for _, id := range []string{"a", "b", "c"} {
		_, tk := e.Pick(id+".example", 0, []Candidate{{ID: id}})
		tk.Failure()
	}
	if !e.frozen[0] {
		t.Fatal("precondition: outage did not freeze")
	}
	got := e.nodes[e.NodeTag(node)]
	if got.flake[0] != prior || !got.flakeAt[0].Equal(priorAt) {
		t.Fatalf("prior history changed: flake=%v at=%v want %v at=%v", got.flake[0], got.flakeAt[0], prior, priorAt)
	}
	if e.nodes[e.NodeTag("b")].flake[0] != 0 {
		t.Fatal("outage penalty survived rollback")
	}
}

func TestReviewSettleTimingInvariant(t *testing.T) {
	penalty := func(delay int, extraPick bool) float64 {
		e, n := clockEngine()
		start := *n
		for _, id := range []string{"a", "b"} {
			_, x := e.Pick(id+".com", 0, candidates()[:1])
			x.Failure()
			*n = n.Add(5 * time.Second)
		}
		*n = start.Add(time.Duration(delay) * time.Second)
		e.Pick("else.com", 0, candidates())
		if extraPick {
			*n = n.Add(5 * time.Second)
			e.Pick("else.com", 0, candidates())
		}
		return e.nodes[e.NodeTag("a")].Failure[0]
	}
	a, b := penalty(10, true), penalty(15, false)
	if a != b {
		t.Fatalf("settlement depends on query timing: %v vs %v", a, b)
	}
}

func TestReviewResetDecisionEvents(t *testing.T) {
	e, _ := clockEngine()
	queueDecision(t, e)
	if len(e.Decisions(-1, 10, 10).Events) == 0 {
		t.Fatal("precondition: missing event")
	}
	e.ResetDecisionEvents()
	snap := e.Decisions(-1, 10, 10)
	if len(snap.Events) != 0 {
		t.Fatal("events survived generation publication")
	}
	if len(snap.Sites) == 0 {
		t.Fatal("sites were cleared with events")
	}
}

func queueDecision(t *testing.T, e *Engine) {
	t.Helper()
	_, tk := e.Pick("www.example.com", 0, candidates())
	tk.Response(100 * time.Millisecond)
	_, retry := e.Pick("www.example.com", 0, candidates()[1:])
	retry.Response(50 * time.Millisecond)
}
