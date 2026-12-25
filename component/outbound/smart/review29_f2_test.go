// SPDX-License-Identifier: AGPL-3.0-only
package smart

import (
	"testing"
	"time"
)

func runSlowPattern(t *testing.T, pattern []bool) (int, int) {
	t.Helper()
	e, n := clockEngine()
	host := "cdn.googlevideo.com"
	var s *site
	for range 2 {
		for range 2 {
			_, x := e.Pick(host, 0, candidates())
			x.Response(900 * time.Millisecond)
			s = e.sites[x.site]
		}
		*n = n.Add(10 * time.Second)
	}
	for _, slow := range pattern {
		_, x := e.Pick(host, 0, candidates())
		d := 50 * time.Millisecond
		if slow {
			d = 900 * time.Millisecond
		}
		x.Response(d)
		s = e.sites[x.site]
	}
	*n = n.Add(10 * time.Second)
	s.rollSlowWindow(0, *n)
	count := s.Slow[0]
	idx, _ := e.Pick(host, 0, candidates())
	return count, idx
}

func TestReview29SlowWindowDoesNotDependOnResponseOrder(t *testing.T) {
	a, x := runSlowPattern(t, []bool{true, true, false})
	b, y := runSlowPattern(t, []bool{false, true, true})
	if a != 3 || b != 3 || x != y {
		t.Fatalf("two slow windows then SSF=%d exit=%d, FSS=%d exit=%d; want 3,3 and identical exit", a, x, b, y)
	}
}

func TestReview29SlowWindowAllPermutationsOneToEight(t *testing.T) {
	for n := 1; n <= 8; n++ {
		for mask := 0; mask < 1<<n; mask++ {
			pattern := make([]bool, n)
			slow := 0
			for i := range pattern {
				pattern[i] = mask&(1<<i) != 0
				if pattern[i] {
					slow++
				}
			}
			count, exit := runSlowPattern(t, pattern)
			wantCount, wantExit := 0, 0
			if slow > n-slow {
				wantCount, wantExit = 3, 1
			}
			if count != wantCount || exit != wantExit {
				t.Fatalf("pattern %v: count=%d exit=%d want %d,%d", pattern, count, exit, wantCount, wantExit)
			}
		}
	}
}

func TestReview29SlowWindowMixedClassesTiesAndEmpty(t *testing.T) {
	e, n := clockEngine()
	const siteHost = "www.youtube.com"
	const mediaHost = "cdn.googlevideo.com"
	pickResp := func(host string, d time.Duration) *site {
		_, x := e.Pick(host, 1, candidates())
		x.Response(d)
		return e.sites[x.site]
	}
	for range 2 {
		*n = n.Add(10 * time.Second)
		pickResp(mediaHost, 900*time.Millisecond)
		pickResp(mediaHost, 900*time.Millisecond)
	}
	// Mixed window: fast page majority resets page, tied media does not
	// become slow, so both categories settle to zero.
	*n = n.Add(10 * time.Second)
	for range 2 {
		pickResp(siteHost, 50*time.Millisecond)
		pickResp(mediaHost, 900*time.Millisecond)
		pickResp(mediaHost, 50*time.Millisecond)
	}
	*n = n.Add(10 * time.Second)
	s := pickResp(siteHost, time.Millisecond)
	s.rollSlowWindow(1, *n)
	if s.Slow[1] != 0 {
		t.Fatalf("mixed tie window kept streak %d", s.Slow[1])
	}
	// An empty window preserves an existing streak until the 5 minute
	// staleness boundary, and clears strictly after it.
	for range 2 {
		*n = n.Add(10 * time.Second)
		s = pickResp(siteHost, 900*time.Millisecond)
	}
	*n = n.Add(10 * time.Second)
	s.rollSlowWindow(1, *n)
	if s.Slow[1] != 2 {
		t.Fatalf("empty window did not settle previous streak: %d", s.Slow[1])
	}
	*n = n.Add(10 * time.Second)
	s.rollSlowWindow(1, *n)
	if s.Slow[1] != 2 {
		t.Fatalf("empty window changed streak: %d", s.Slow[1])
	}
	last := s.slowAt[1]
	if last.IsZero() {
		t.Fatal("missing slow timestamp")
	}
	*n = last.Add(siteSlowWindow)
	s.rollSlowWindow(1, *n)
	if s.Slow[1] != 2 {
		t.Fatalf("5 minute boundary cleared streak: %d", s.Slow[1])
	}
	*n = last.Add(siteSlowWindow + time.Nanosecond)
	s.rollSlowWindow(1, *n)
	if s.Slow[1] != 0 {
		t.Fatalf("stale streak survived past 5 minutes: %d", s.Slow[1])
	}
}

func TestReview29SlowWindowLateCallbacksUseArrivalWindow(t *testing.T) {
	e, n := clockEngine()
	const host = "cdn.googlevideo.com"
	_, seed := e.Pick(host, 0, candidates())
	seed.Response(time.Millisecond)
	_, early := e.Pick(host, 0, candidates())
	*n = n.Add(10 * time.Second)
	_, current := e.Pick(host, 0, candidates())
	early.Response(900 * time.Millisecond)
	current.Response(900 * time.Millisecond)
	s := e.sites[current.site]
	s.rollSlowWindow(0, *n)
	if s.Slow[0] != 0 || s.votes[0].classes[slowClassMedia].slow != 2 {
		t.Fatalf("late callbacks: slow=%d votes=%+v", s.Slow[0], s.votes[0])
	}
	*n = n.Add(10 * time.Second)
	if idx, _ := e.Pick(host, 0, candidates()); idx != 0 {
		t.Fatalf("late callbacks switched early: %d", idx)
	}
	if s.Slow[0] != 1 {
		t.Fatalf("late callbacks did not settle by arrival window: %d", s.Slow[0])
	}
}

func TestReview29SlowWindowDoesNotSwitchBeforeSettlement(t *testing.T) {
	e, n := clockEngine()
	const host = "cdn.googlevideo.com"
	for range 2 {
		*n = n.Add(10 * time.Second)
		for range 2 {
			_, x := e.Pick(host, 0, candidates())
			x.Response(900 * time.Millisecond)
		}
	}
	*n = n.Add(10 * time.Second)
	var s *site
	for _, slow := range []bool{true, false, true} {
		_, x := e.Pick(host, 0, candidates())
		s = e.sites[x.site]
		d := 50 * time.Millisecond
		if slow {
			d = 900 * time.Millisecond
		}
		x.Response(d)
		if s.Slow[0] != 2 {
			t.Fatalf("unsettled window changed streak to %d", s.Slow[0])
		}
	}
	if idx, _ := e.Pick(host, 0, candidates()); idx != 0 {
		t.Fatalf("unsettled third window switched exit: %d", idx)
	}
	*n = n.Add(10 * time.Second)
	s.rollSlowWindow(0, *n)
	if s.Slow[0] != 3 {
		t.Fatalf("settled third window streak=%d", s.Slow[0])
	}
	if idx, _ := e.Pick(host, 0, candidates()); idx != 1 {
		t.Fatalf("settled degradation did not switch: %d", idx)
	}
}
