// SPDX-License-Identifier: AGPL-3.0-only
package smart

import (
	"fmt"
	"slices"
	"testing"
	"time"
)

func reviewDecisionReference(e *Engine, now time.Time, bucket, limit int) []string {
	type ref struct {
		id   string
		used time.Time
	}
	var all []ref
	for id, s := range e.sites {
		if !now.Before(s.Until) {
			continue
		}
		all = append(all, ref{id, s.Used})
	}
	slices.SortFunc(all, func(a, b ref) int {
		if !a.used.Equal(b.used) {
			if a.used.After(b.used) {
				return -1
			}
			return 1
		}
		if a.id < b.id {
			return -1
		}
		if a.id > b.id {
			return 1
		}
		return 0
	})
	if len(all) > limit {
		all = all[:limit]
	}
	out := make([]string, len(all))
	for i, row := range all {
		out[i] = row.id
	}
	return out
}

func BenchmarkReview29DecisionsBounded(b *testing.B) {
	for _, size := range []int{128, 4096} {
		b.Run(fmt.Sprintf("sites%d", size), func(b *testing.B) {
			e, _ := clockEngine()
			for i := range size {
				_, tk := e.Pick(fmt.Sprintf("site%d.example", i), 0, candidates())
				tk.Response(50 * time.Millisecond)
			}
			if len(e.sites) != size {
				b.Fatal("invalid fixture")
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if len(e.Decisions(-1, 1, 1).Sites) != 1 {
					b.Fatal("missing result")
				}
			}
		})
	}
}

func TestReview29DecisionsRecencyOrderAndTies(t *testing.T) {
	e, now := clockEngine()
	const sites = 80
	for i := 0; i < sites; i++ {
		if i%4 == 0 {
			*now = now.Add(time.Second)
		}
		host := fmt.Sprintf("site%02d.example", i)
		_, tk := e.Pick(host, 0, candidates())
		tk.Response(time.Millisecond)
		if i%5 == 0 {
			_, udp := e.Pick(host, 2, candidates())
			udp.Response(time.Millisecond)
		}
	}
	// Touch one older site so its Use time is strictly newer but sits behind
	// many ties in recency order.
	_, touched := e.Pick("site00.example", 0, candidates())
	touched.Response(time.Millisecond)
	for _, limit := range []int{1, 2, 3, 7, 10, 25, sites + 10} {
		want := reviewDecisionReference(e, *now, 0, limit)
		snap := e.Decisions(0, limit, 0)
		got := make([]string, len(snap.Sites))
		for i, site := range snap.Sites {
			got[i] = site.SiteID
			if !site.Buckets[0].Present || site.Buckets[0].Node == "" {
				t.Fatalf("limit %d site %+v missing selected bucket", limit, site)
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("limit %d: got %v want %v", limit, got, want)
		}
	}
	// Bucket filter: only sites with bucket 2 active may appear, even when
	// newer sites have no bucket-2 activity.
	all := e.Decisions(-1, sites, 0).Sites
	wantUDP := make([]string, 0)
	for _, site := range all {
		if site.Buckets[2].Present {
			wantUDP = append(wantUDP, site.SiteID)
		}
	}
	if len(wantUDP) < 3 {
		t.Fatalf("fixture produced %d UDP sites", len(wantUDP))
	}
	gotUDP := e.Decisions(2, 3, 0).Sites
	if len(gotUDP) != 3 {
		t.Fatalf("filtered limit=%d", len(gotUDP))
	}
	for i, site := range gotUDP {
		if site.SiteID != wantUDP[i] || !site.Buckets[2].Present || site.Buckets[0].Present {
			t.Fatalf("filtered site %d = %+v want %s", i, site, wantUDP[i])
		}
	}
}
