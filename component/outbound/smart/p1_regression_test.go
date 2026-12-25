// SPDX-License-Identifier: AGPL-3.0-only

package smart

import (
	"fmt"
	"testing"
	"time"
)

func TestReusedIPSilenceCannotFreeze(t *testing.T) {
	e, n := clockEngine()
	scope := new(LeaseScope)
	var ts []*Ticket
	for i, id := range []string{"a", "b", "c"} {
		c := Candidate{ID: id, Index: i, Priority: 1}
		domain := fmt.Sprintf("ip:2001:db8::%d", i+1)
		_, x := e.PickWithScope(domain, 1, []Candidate{c}, scope)
		x.Response(time.Millisecond)
		for range 4 {
			_, z := e.Reuse(domain, 1, scope, func(_ int) (Candidate, bool) { return c, true })
			if z == nil {
				t.Fatal("precondition")
			}
			ts = append(ts, z)
		}
	}
	*n = n.Add(3 * time.Second)
	for _, x := range ts {
		x.Silent()
	}
	if e.frozen[1] {
		t.Error("12 reused IP silences froze TCP6")
	}
}

func TestFreezeKeepsSuccessesAcrossElevenSeconds(t *testing.T) {
	e, n := clockEngine()
	*n = n.Add(900 * time.Millisecond)
	ok := func() {
		_, a := e.Pick("ok.example", 0, candidates())
		a.Response(time.Millisecond)
	}
	for range 100 {
		ok()
	}
	*n = n.Add(9200 * time.Millisecond)
	ok()
	for _, id := range []string{"a", "b", "c", "d"} {
		_, x := e.Pick(id+".com", 0, []Candidate{{ID: id}})
		x.Failure()
	}
	if e.frozen[0] {
		t.Error("4/105 froze")
	}
}

func TestMixedServiceWindowMajority(t *testing.T) {
	for _, slowFirst := range []bool{false, true} {
		for _, slowCount := range []int{1, 5, 9} {
			t.Run(fmt.Sprintf("slowFirst=%t/slowCount=%d", slowFirst, slowCount), func(t *testing.T) {
				e, n := clockEngine()
				for w := 1; w <= 3; w++ {
					*n = n.Add(10 * time.Second)
					var replies [10]*Ticket
					for i := range replies {
						domain := "www.youtube.com"
						if i < slowCount {
							domain = "cdn.googlevideo.com"
						}
						idx, x := e.Pick(domain, 1, candidates())
						if idx != 0 || (i > 0 && x.site != replies[0].site) {
							t.Fatal("unexpected selection or service")
						}
						replies[i] = x
					}
					for j := range replies {
						i := j
						if !slowFirst {
							i = len(replies) - 1 - j
						}
						d := 50 * time.Millisecond
						if i < slowCount {
							d = 1500 * time.Millisecond
						}
						replies[i].Response(d)
					}
					want := 0
					if slowCount >= 5 {
						want = w - 1
					}
					if got := e.sites[replies[0].site].Slow[1]; got != want {
						t.Fatalf("window %d: slow streak %d, want %d", w, got, want)
					}
				}
				want := 0
				if slowCount >= 5 {
					want = 1
				}
				*n = n.Add(10 * time.Second)
				if idx, _ := e.Pick("www.youtube.com", 1, candidates()); idx != want {
					t.Fatalf("selected %d want %d", idx, want)
				}
			})
		}
	}
}

func TestMixedServiceWindowPageTrafficDoesNotHideSlowMedia(t *testing.T) {
	for _, slowFirst := range []bool{false, true} {
		e, n := clockEngine()
		for w := 1; w <= 3; w++ {
			*n = n.Add(10 * time.Second)
			type response struct {
				domain string
				delay  time.Duration
			}
			items := make([]response, 0, 59)
			for range 50 {
				items = append(items, response{"www.youtube.com", 50 * time.Millisecond})
			}
			for range 9 {
				items = append(items, response{"cdn.googlevideo.com", 1500 * time.Millisecond})
			}
			if slowFirst {
				items = append(items[50:], items[:50]...)
			}
			replies := make([]*Ticket, 0, len(items))
			siteID := ""
			for _, item := range items {
				idx, x := e.Pick(item.domain, 1, candidates())
				if idx != 0 || (siteID != "" && x.site != siteID) {
					t.Fatal("unexpected selection")
				}
				replies = append(replies, x)
				siteID = x.site
			}
			for i, x := range replies {
				x.Response(items[i].delay)
			}
			if s := e.sites[siteID]; s.Slow[1] != w-1 {
				t.Fatalf("window %d: slow streak %d, want %d", w, s.Slow[1], w-1)
			}
		}
		*n = n.Add(10 * time.Second)
		if idx, _ := e.Pick("www.youtube.com", 1, candidates()); idx != 1 {
			t.Fatalf("slow media did not trigger shared-exit switch: %d", idx)
		}
	}
}

func TestSingleMediaOutlierDoesNotTriggerSlowWindow(t *testing.T) {
	e, n := clockEngine()
	var siteID string
	for w := 1; w <= 3; w++ {
		*n = n.Add(10 * time.Second)
		var replies []*Ticket
		for range 9 {
			_, x := e.Pick("www.youtube.com", 1, candidates())
			replies = append(replies, x)
			siteID = x.site
		}
		_, slow := e.Pick("cdn.googlevideo.com", 1, candidates())
		replies = append(replies, slow)
		siteID = slow.site
		for i, x := range replies {
			if i == len(replies)-1 {
				x.Response(1500 * time.Millisecond)
			} else {
				x.Response(50 * time.Millisecond)
			}
		}
	}
	if s := e.sites[siteID]; s.Slow[1] != 0 {
		t.Fatalf("single media outlier produced slow streak %d", s.Slow[1])
	}
	if idx, _ := e.Pick("www.youtube.com", 1, candidates()); idx != 0 {
		t.Fatalf("single outlier switched exit: %d", idx)
	}
}

func TestSuccessExpiryWithinSameSecond(t *testing.T) {
	e, n := clockEngine()
	for _, delta := range []time.Duration{0, 900 * time.Millisecond, 9200 * time.Millisecond} {
		*n = n.Add(delta)
		_, x := e.Pick("ok.example", 0, candidates())
		x.Response(time.Millisecond)
	}
	for _, id := range []string{"a", "b", "c", "d", "e", "f", "g", "h"} {
		_, x := e.Pick(id+".com", 0, []Candidate{{ID: id}})
		x.Failure()
	}
	if !e.frozen[0] || e.stats["freeze_evidence_successes_tcp4"] != 2 {
		t.Fatalf("expected 8 failures and 2 live successes: %v", e.stats)
	}
}

func TestSuccessWindowWrapAndExactDeadline(t *testing.T) {
	var w successWindow
	start := time.Unix(1800000000, 0)
	for i := 0; i < 2*successLimit+17; i++ {
		w.add(start.Add(time.Duration(i) * time.Millisecond))
	}
	if len(w.times) != successLimit || w.count(start.Add(5*time.Second)) != successLimit {
		t.Fatal("lost the saturation bound after wrap")
	}
	last := start.Add(time.Duration(2*successLimit+16) * time.Millisecond)
	for _, want := range []int{successLimit, successLimit - 1, 17, 1, 0} {
		at := last.Add(10*time.Second - time.Duration(want)*time.Millisecond)
		if got := w.count(at); got != want {
			t.Fatalf("got %d live successes, want %d", got, want)
		}
	}
}

func TestSlowWindowResetOnSameWindowSwitch(t *testing.T) {
	e, _ := clockEngine()
	c := candidates()
	for range 5 {
		_, x := e.Pick("www.youtube.com", 0, c[:1])
		x.Response(time.Second)
	}
	_, y := e.Pick("cdn.googlevideo.com", 0, c[1:])
	y.Response(10 * time.Millisecond)
	if s := e.sites[y.site]; s.Slow[0] != 0 || s.votes[0].classes[slowClassPage].slow != 0 || s.votes[0].isSlow() {
		t.Fatal("new node inherited slow responses")
	}
}
