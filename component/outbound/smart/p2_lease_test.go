// SPDX-License-Identifier: AGPL-3.0-only

package smart

import (
	"testing"
	"time"
)

func TestLateSilenceKeepsConcurrentHardFailure(t *testing.T) {
	e, n := clockEngine()
	pick := func() *Ticket { _, x := e.Pick("www.youtube.com", 0, candidates()); return x }
	pick().Response(time.Millisecond)
	y, z := pick(), pick()
	y.Silent()
	*n = n.Add(time.Second)
	z.Failure()
	when := *n
	*n = n.Add(time.Second)
	y.Response(5 * time.Second)
	r := e.sites[y.site].Nodes[y.node]
	if r.Fails[0] != 1 || !r.FailureAt[0].Equal(when) {
		t.Fatalf("lost concurrent failure: %d at %v", r.Fails[0], r.FailureAt[0])
	}
	pick().Failure()
	if i, _ := e.Pick("www.youtube.com", 0, candidates()); i != 1 {
		t.Fatal("second hard failure did not cool the node")
	}
}

func TestLateSilenceCannotRevokeNewStreak(t *testing.T) {
	e, _ := clockEngine()
	pick := func() *Ticket { _, x := e.Pick("example.com", 0, candidates()[:1]); return x }
	a, b, c := pick(), pick(), pick()
	a.Silent()
	b.Response(time.Millisecond)
	c.Failure()
	a.Response(4 * time.Second)
	if e.sites[a.site].Nodes[a.node].Fails[0] != 1 {
		t.Fatal("old silence touched new streak")
	}
}

func TestSharedLeaseExpiresIndependently(t *testing.T) {
	e, n := clockEngine()
	c := candidates()
	_, a := e.Pick("example.com", 0, c[:1])
	a.Response(time.Millisecond)
	*n = n.Add(30 * time.Minute)
	_, b := e.Pick("example.com", 2, c[1:])
	b.Response(time.Millisecond)
	*n = n.Add(31 * time.Minute)
	if id := e.sites[a.site].selectedAt(0, *n); id != b.node {
		t.Fatal("stale shared preference in preview")
	}
	if i, _ := e.Pick("example.com", 0, c); i != 1 {
		t.Fatal("expired TCP4 A borrowed UDP4 B lifetime")
	}
}

func TestLeaseIndependentInitialReplies(t *testing.T) {
	e, _ := clockEngine()
	c := candidates()
	_, a := e.Pick("example.com", 0, c[:1])
	_, b := e.Pick("example.com", 1, c[1:])
	b.Response(time.Millisecond)
	a.Response(time.Millisecond)
	s := e.sites[a.site]
	if s.confirmed[0] != a.node || s.confirmed[1] != b.node {
		t.Fatal("reverse replies lost a confirmation")
	}
	_, x := e.Pick("example.com", 1, c[:1])
	x.Response(time.Millisecond)
	if i, _ := e.Pick("example.com", 2, c); i != 0 || s.Preferred != a.node {
		t.Fatal("replaced preference survived without a confirmation")
	}
}

func TestReplacementCandidateOwnDeadline(t *testing.T) {
	e, n := clockEngine()
	c := candidates()
	_, a := e.Pick("example.com", 0, c[:1])
	*n = n.Add(9 * time.Second)
	_, b := e.Pick("example.com", 0, c[1:])
	*n = n.Add(2 * time.Second)
	a.Response(time.Second)
	b.Response(time.Second)
	if e.sites[a.site].confirmed[0] != b.node {
		t.Fatal("first deadline expired the replacement")
	}
}
