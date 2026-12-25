// SPDX-License-Identifier: AGPL-3.0-only

package smart

import (
	"testing"
	"time"
)

func TestLeaseReuse(t *testing.T) {
	e, now := clockEngine()
	scope := new(LeaseScope)
	cs := candidates()
	admit := func(i int) (Candidate, bool) { return cs[i], true }
	const host = "www.youtube.com"
	const mediaHost = "media.googlevideo.com"
	i, first := e.PickWithScope(host, 0, cs, scope)
	if _, tk := e.Reuse(host, 0, scope, admit); tk != nil {
		t.Fatal("unconfirmed lease")
	}
	first.Response(80 * time.Millisecond)
	if _, cross := e.Reuse(mediaHost, 0, scope, admit); cross != nil {
		t.Fatal("cross-category reuse must fall back to full scoring")
	}
	j, next := e.PickWithScope(mediaHost, 0, cs, scope)
	if i != j || next == nil || next == first || first.speedKey == next.speedKey || next.seq != first.seq {
		t.Fatal("expected same service exit with independent per-domain feedback")
	}
	next.Response(90 * time.Millisecond)
	next.Transfer(time.Second)
	stats := e.Stats()
	if e.nodes[first.node].Real[0].Count != 2 || stats["selections_tcp4"] != 2 || stats["mib_samples"] != 1 {
		t.Fatal("missing independent observation")
	}
	checkMiss := func(reason string, b int, scope *LeaseScope, check func(int) (Candidate, bool)) {
		t.Helper()
		if idx, tk := e.Reuse(mediaHost, b, scope, check); idx != -1 || tk != nil {
			t.Fatal(reason)
		}
	}
	checkMiss("reload", 0, new(LeaseScope), admit)
	checkMiss("other family", 1, scope, admit)
	checkMiss("other transport", 2, scope, admit)
	checkMiss("unhealthy", 0, scope, func(i int) (Candidate, bool) { return cs[i], false })
	checkMiss("identity changed", 0, scope, func(i int) (Candidate, bool) { return Candidate{Index: i, ID: "different"}, true })
	s := e.sites[first.site]
	s.Slow[0] = 3
	checkMiss("slow windows", 0, scope, admit)
	s.Slow[0] = 0
	st := &speedState{source: first.node, verifyUntil: now.Add(time.Minute), revision: 9}
	e.speeds[next.speedKey] = st
	checkMiss("speed verification", 0, scope, admit)
	st.preferUntil, st.verifyUntil = st.verifyUntil, time.Time{}
	checkMiss("speed preference", 0, scope, admit)
	st.stop(*now, time.Minute)
	_, third := e.Reuse(mediaHost, 0, scope, admit)
	if third == nil || third.speedRevision != st.revision {
		t.Fatal("lost speed revision")
	}
	third.Failure()
	checkMiss("failure", 0, scope, admit)
	e.freeze(0)
	checkMiss("freeze", 0, scope, admit)
	*now = now.Add(time.Second)
	e.frozen[0] = false
	checkMiss("new second", 0, scope, admit)
}

func TestLeaseReuseRechecksSlowWindows(t *testing.T) {
	e, now := clockEngine()
	cs, scope := candidates(), new(LeaseScope)
	const host = "a.example.org"
	admit := func(i int) (Candidate, bool) { return cs[i], true }
	_, first := e.PickWithScope(host, 0, cs, scope)
	first.Response(1500 * time.Millisecond)
	for range 2 {
		*now = now.Add(10 * time.Second)
		if _, tk := e.Reuse(host, 0, scope, admit); tk != nil {
			t.Fatal("must rescore each new window")
		}
		_, tk := e.PickWithScope(host, 0, cs, scope)
		tk.Response(1500 * time.Millisecond)
	}
	*now = now.Add(10 * time.Second)
	if _, tk := e.Reuse(host, 0, scope, admit); tk != nil {
		t.Fatal("persistent degradation must trigger ranking")
	}
	if idx, _ := e.PickWithScope(host, 0, cs, scope); idx != 1 {
		t.Fatal("did not switch away from degraded node")
	}
}
