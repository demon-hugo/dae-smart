// SPDX-License-Identifier: AGPL-3.0-only
package smart

import (
	"fmt"
	"maps"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func reviewIntEnv(name string, fallback int) int {
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	n, err := strconv.Atoi(value)
	if err != nil || n < 1 {
		return fallback
	}
	return n
}

func TestReview29ConcurrentLeaseStress(t *testing.T) {
	rounds := reviewIntEnv("SMART_STRESS_ROUNDS", 2)
	const workers = 1000
	for round := 0; round < rounds; round++ {
		e, _ := clockEngine()
		cs := candidates()
		scope := new(LeaseScope)
		indices := make([]int, workers)
		tickets := make([]*Ticket, workers)
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(workers)
		for i := range workers {
			go func(i int) {
				defer wg.Done()
				<-start
				idx, ticket := e.PickWithScope("www.youtube.com", i%4, cs, scope)
				indices[i], tickets[i] = idx, ticket
			}(i)
		}
		close(start)
		wg.Wait()
		for i := range workers {
			if tickets[i] == nil || indices[i] != 0 {
				t.Fatalf("round %d request %d: idx=%d ticket=%v", round, i, indices[i], tickets[i])
			}
		}
		rng := rand.New(rand.NewSource(int64(round + 1)))
		for j, i := range rng.Perm(workers) {
			if j%10 == 0 {
				tickets[i].Silent()
			}
			tickets[i].Response(time.Duration(1+j%7) * time.Millisecond)
		}
		s := e.Stats()
		if s["selections"] != workers || s["response_samples"] != workers {
			t.Fatalf("round %d samples: %v", round, s)
		}
		var reasons, bucketSelections, bucketResponses uint64
		for key, value := range s {
			if strings.HasPrefix(key, "selection_reason_") {
				reasons += value
			}
		}
		for b := 0; b < 4; b++ {
			if s[selectionCounters[b]] != workers/4 || s[responseCounters[b]] != workers/4 {
				t.Fatalf("round %d bucket %d counts: %v", round, b, s)
			}
			bucketSelections += s[selectionCounters[b]]
			bucketResponses += s[responseCounters[b]]
		}
		if reasons != workers || bucketSelections != workers || bucketResponses != workers {
			t.Fatalf("round %d reason/bucket accounting: %v", round, s)
		}
		if s["silent_revoked"] != workers/10 {
			t.Fatalf("round %d late responses revoked %d silences, want %d: %v", round, s["silent_revoked"], workers/10, s)
		}
		if e.frozen != [4]bool{} {
			t.Fatalf("round %d single-node/one-site traffic froze: %v", round, e.frozen)
		}
		site := e.sites[tickets[0].site]
		if site == nil || !site.Confirmed {
			t.Fatalf("round %d site not confirmed", round)
		}
		for b := 0; b < 4; b++ {
			if site.confirmed[b] == "" || site.confirmed[b] != tickets[0].node {
				t.Fatalf("round %d bucket %d confirmed %q want %q", round, b, site.confirmed[b], tickets[0].node)
			}
		}
		if site.Slow != [4]int{} || len(site.Nodes) != 1 {
			t.Fatalf("round %d unexpected site state slow=%v nodes=%d", round, site.Slow, len(site.Nodes))
		}
	}
}

func reviewStatsEqual(a, b map[string]uint64) bool {
	return maps.Equal(a, b)
}

func reviewCheckInvariants(t *testing.T, e *Engine, seed, step int) {
	t.Helper()
	s := e.Stats()
	selections := s["selections"]
	var reasons, bucketSelections, bucketResponses uint64
	for key, value := range s {
		if strings.HasPrefix(key, "selection_reason_") {
			reasons += value
		}
	}
	for b := 0; b < 4; b++ {
		bucketSelections += s[selectionCounters[b]]
		bucketResponses += s[responseCounters[b]]
	}
	if reasons != selections || bucketSelections != selections {
		t.Fatalf("seed %d step %d selection accounting: %v", seed, step, s)
	}
	if bucketResponses != s["response_samples"] {
		t.Fatalf("seed %d step %d response accounting: %v", seed, step, s)
	}
	if s["lease_hits"] != s["selection_reason_reuse"] {
		t.Fatalf("seed %d step %d reuse accounting: %v", seed, step, s)
	}
	if len(e.sites) > maxSites || len(e.nodes) > maxNodes {
		t.Fatalf("seed %d step %d capacity sites=%d nodes=%d", seed, step, len(e.sites), len(e.nodes))
	}
	if e.recency.Len() != len(e.sites) {
		t.Fatalf("seed %d step %d recency=%d sites=%d", seed, step, e.recency.Len(), len(e.sites))
	}
	if got := len(e.Decisions(-1, 1, 1).Events); got > maxDecisionEvents {
		t.Fatalf("seed %d step %d decisions=%d", seed, step, got)
	}
}

func reviewCompareRestored(t *testing.T, e, restored *Engine, seed int) {
	t.Helper()
	now := e.now()
	expectedSites := 0
	for id, s := range e.sites {
		if !s.Confirmed || !now.Before(s.Until) {
			continue
		}
		preferred := s.livePreferred(now)
		if preferred == "" {
			continue
		}
		expectedSites++
		rs := restored.sites[id]
		if rs == nil {
			t.Fatalf("seed %d restore missing site %s", seed, id)
		}
		if rs.livePreferred(now) != preferred {
			t.Fatalf("seed %d restore preferred %q want %q", seed, rs.livePreferred(now), preferred)
		}
		for b := 0; b < 4; b++ {
			if id2 := s.confirmed[b]; id2 != "" && now.Before(s.ConfirmedUntil[b]) {
				if rs.confirmed[b] != id2 || !now.Before(rs.ConfirmedUntil[b]) {
					t.Fatalf("seed %d restore bucket %d confirmed %q want %q", seed, b, rs.confirmed[b], id2)
				}
			}
		}
	}
	if len(restored.sites) != expectedSites {
		t.Fatalf("seed %d restore sites=%d want %d", seed, len(restored.sites), expectedSites)
	}
	if len(restored.nodes) != len(e.nodes) {
		t.Fatalf("seed %d restore nodes=%d want %d", seed, len(restored.nodes), len(e.nodes))
	}
	for id, n := range e.nodes {
		rn := restored.nodes[id]
		if rn == nil {
			t.Fatalf("seed %d restore missing node %s", seed, id)
		}
		for b := 0; b < 4; b++ {
			for _, pair := range [][2]average{{n.Real[b], rn.Real[b]}, {n.Media[b], rn.Media[b]}} {
				if pair[0].Count != pair[1].Count || pair[0].Value != pair[1].Value {
					t.Fatalf("seed %d restore node %s bucket %d average mismatch %+v/%+v", seed, id, b, pair[0], pair[1])
				}
			}
		}
	}
}

func TestReview29RandomizedStateModel(t *testing.T) {
	seeds := reviewIntEnv("SMART_MODEL_SEEDS", 4)
	events := reviewIntEnv("SMART_MODEL_EVENTS", 2000)
	domains := []string{"www.youtube.com", "cdn.googlevideo.com", "a.example", "v4.outage1.test", "ip:1.1.1.1"}
	ticks := []time.Duration{0, time.Nanosecond, time.Millisecond, time.Second, 10 * time.Second, time.Minute, 10 * time.Minute, time.Hour, 24 * time.Hour}
	for seed := 1; seed <= seeds; seed++ {
		seed := seed
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			e, now := clockEngine()
			dir := filepath.Join(t.TempDir(), "state")
			if err := e.Open(dir, "g"); err != nil {
				t.Fatal(err)
			}
			defer e.Close()
			cs := candidates()
			scope := new(LeaseScope)
			rng := rand.New(rand.NewSource(int64(seed) * 1000003))
			var open []*Ticket
			remember := func(ticket *Ticket) {
				if ticket == nil {
					return
				}
				if len(open) >= 128 {
					open = open[1:]
				}
				open = append(open, ticket)
			}
			inspectOld := func(ticket *Ticket, fn func()) {
				if ticket.generation != e.generation {
					before := e.Stats()
					fn()
					after := e.Stats()
					if !reviewStatsEqual(before, after) {
						t.Fatalf("seed %d old-generation callback changed stats: %v -> %v", seed, before, after)
					}
					return
				}
				fn()
			}
			allCooling := func(domain string, bucket int) bool {
				sid, _, _ := e.siteIDs(domain, bucket)
				s := e.sites[sid]
				if s == nil {
					return false
				}
				for _, c := range cs {
					r := s.Nodes[e.hash("node", c.ID)]
					if r == nil || !r.cooling(bucket, *now) {
						return false
					}
				}
				return true
			}
			roundTrip := func() {
				if err := e.Save(); err != nil {
					t.Fatalf("seed %d save: %v", seed, err)
				}
				r := New()
				r.now = e.now
				if err := r.Open(dir, "g"); err != nil {
					t.Fatalf("seed %d reopen: %v", seed, err)
				}
				reviewCompareRestored(t, e, r, seed)
				if err := r.Close(); err != nil {
					t.Fatalf("seed %d close restored: %v", seed, err)
				}
			}
			for step := 0; step < events; step++ {
				action := rng.Intn(100)
				domain := domains[rng.Intn(len(domains))]
				bucket := rng.Intn(4)
				switch {
				case action < 30:
					idx, ticket := e.PickWithScope(domain, bucket, cs, scope)
					if ticket == nil {
						if idx != -1 || !allCooling(domain, bucket) {
							t.Fatalf("seed %d step %d unexpected Pick idx=%d ticket=nil", seed, step, idx)
						}
					} else if idx < 0 || idx >= len(cs) {
						t.Fatalf("seed %d step %d Pick idx=%d ticket=%v", seed, step, idx, ticket)
					} else {
						remember(ticket)
					}
				case action < 40:
					_, ticket := e.Reuse(domain, bucket, scope, func(i int) (Candidate, bool) { return cs[i], true })
					if ticket != nil {
						remember(ticket)
					}
				case action < 62:
					if len(open) > 0 {
						i := rng.Intn(len(open))
						ticket := open[i]
						open = append(open[:i], open[i+1:]...)
						d := time.Duration(1+rng.Intn(200)) * time.Millisecond
						inspectOld(ticket, func() { ticket.Response(d) })
					}
				case action < 70:
					if len(open) > 0 {
						i := rng.Intn(len(open))
						ticket := open[i]
						open = append(open[:i], open[i+1:]...)
						if rng.Intn(2) == 0 {
							inspectOld(ticket, ticket.Failure)
						} else {
							inspectOld(ticket, ticket.Silent)
						}
					}
				case action < 76:
					if len(open) > 0 {
						ticket := open[rng.Intn(len(open))]
						d := time.Duration(1+rng.Intn(500)) * time.Millisecond
						inspectOld(ticket, func() {
							ticket.Response(100 * time.Millisecond)
							ticket.Transfer(d)
						})
					}
				case action < 79:
					if len(open) > 0 {
						ticket := open[rng.Intn(len(open))]
						ratio := rng.Float64() * .2
						inspectOld(ticket, func() { ticket.Retrans(ratio) })
					}
				case action < 85:
					before := e.Stats()
					sites, nodes, sequence := len(e.sites), len(e.nodes), e.sequence
					if idx := e.Preview(bucket, cs); idx < 0 || idx >= len(cs) {
						t.Fatalf("seed %d step %d Preview idx=%d", seed, step, idx)
					}
					if after := e.Stats(); !reviewStatsEqual(before, after) ||
						len(e.sites) != sites || len(e.nodes) != nodes || e.sequence != sequence {
						t.Fatalf("seed %d step %d Preview mutated state", seed, step)
					}
				case action < 92:
					before := e.Stats()
					sites, nodes, sequence, recent := len(e.sites), len(e.nodes), e.sequence, e.recency.Len()
					idx, ticket := e.PickBorrowed(domain, bucket, cs)
					if ticket == nil {
						if idx != -1 || !allCooling(domain, bucket) {
							t.Fatalf("seed %d step %d unexpected PickBorrowed idx=%d ticket=nil", seed, step, idx)
						}
					} else if idx < 0 || idx >= len(cs) {
						t.Fatalf("seed %d step %d PickBorrowed idx=%d ticket=%v", seed, step, idx, ticket)
					}
					if after := e.Stats(); !reviewStatsEqual(before, after) ||
						len(e.sites) != sites || len(e.nodes) != nodes || e.sequence != sequence || e.recency.Len() != recent {
						t.Fatalf("seed %d step %d PickBorrowed mutated state", seed, step)
					}
				case action < 97:
					*now = now.Add(ticks[rng.Intn(len(ticks))])
				default:
					e.ResetDecisionEvents()
					if got := len(e.Decisions(-1, 1, 1).Events); got != 0 {
						t.Fatalf("seed %d step %d reset left %d events", seed, step, got)
					}
				}
				if step > 0 && step%(events/5) == 0 {
					reviewCheckInvariants(t, e, seed, step)
					roundTrip()
				}
			}
			reviewCheckInvariants(t, e, seed, events)
			roundTrip()
		})
	}
}
