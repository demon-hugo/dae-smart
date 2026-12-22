// SPDX-License-Identifier: AGPL-3.0-only

package smart

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"
)

// Check the incremental counters against a full rescan across cancellations,
// exact deadlines, recovery, pure-IP silence and repeated identities.
func TestFailureHistoryMatchesRescan(t *testing.T) {
	var h failureHistory
	rng := rand.New(rand.NewPCG(42, 100))
	now := time.Unix(1800000000, 0)
	var all []*event
	for i := range 3000 {
		now = now.Add(time.Duration(rng.IntN(200)) * time.Millisecond)
		if i%100 == 0 {
			now = now.Add(10 * time.Second)
		}
		if i%7 == 0 && len(all) > 0 {
			x := all[rng.IntN(len(all))]
			if x.Silent {
				h.remove(h.silent[x.Ticket])
				x.Ticket.cancelled = true
			}
		}
		if i%91 == 0 {
			b := rng.IntN(4)
			h.clearBucket(b)
			all = slices.DeleteFunc(all, func(x *event) bool { return x.Bucket == b })
		}
		v := &event{At: now, Node: fmt.Sprint(rng.IntN(7)), Site: fmt.Sprint(rng.IntN(15)), Bucket: rng.IntN(4), Silent: i%2 == 0, IPOnly: i%3 == 0, Ticket: &Ticket{}}
		h.add(v)
		all = append(all, v)
		all = slices.DeleteFunc(all, func(x *event) bool { return x.Ticket.cancelled || now.Sub(x.At) >= failureEventRetention })
		if h.size != len(all) {
			t.Fatalf("step %d: retained %d, want %d", i, h.size, len(all))
		}
		for b, got := range h.buckets {
			ns, ss := map[string]bool{}, map[string]bool{}
			bad := 0
			for _, x := range all {
				if x.Bucket != b || now.Sub(x.At) >= 10*time.Second || (x.IPOnly && x.Silent) {
					continue
				}
				ns[x.Node], ss[x.Site] = true, true
				bad++
			}
			if got.bad != bad || len(got.nodes) != len(ns) || len(got.sites) != len(ss) {
				t.Fatalf("step %d bucket %d: got %+v want %d/%d/%d", i, b, got, bad, len(ns), len(ss))
			}
		}
	}
}

func TestFailureHistoryCapacity(t *testing.T) {
	var h failureHistory
	n := time.Now()
	for i := range maxFailureEvents + 2 {
		h.add(&event{At: n, Node: fmt.Sprint(i), Site: "x", Silent: true, Ticket: &Ticket{}})
	}
	b := h.buckets[0]
	if h.size != maxFailureEvents || len(h.silent) != h.size || b.bad != h.size || b.nodes["0"] != 0 || b.nodes["1"] != 0 {
		t.Fatal("evicted failures still attributed")
	}
	h.clearBucket(0)
	if h.first != nil || h.last != nil || h.live != nil || len(h.silent) != 0 || h.buckets[0].bad != 0 {
		t.Fatal("recovery did not empty history")
	}
}

func BenchmarkFailureBurstWithSelection(b *testing.B) {
	const size = 8192
	tickets := make([]*Ticket, size)
	var delays []time.Duration
	for range b.N {
		b.StopTimer()
		e, _ := clockEngine()
		c := candidates()[:1]
		for i := range tickets {
			_, tickets[i] = e.Pick("burst.example", 0, c)
		}
		done := make(chan struct{})
		b.StartTimer()
		go func() {
			defer close(done)
			for _, t := range tickets {
				t.Failure()
			}
		}()
	loop:
		for {
			select {
			case <-done:
				break loop
			default:
			}
			start := time.Now()
			e.Pick("other.example", 0, c)
			delays = append(delays, time.Since(start))
		}
	}
	b.StopTimer()
	slices.Sort(delays)
	if len(delays) > 0 {
		b.ReportMetric(float64(delays[len(delays)*95/100].Nanoseconds()), "pick-p95-ns")
		b.ReportMetric(float64(delays[len(delays)*99/100].Nanoseconds()), "pick-p99-ns")
	}
}
