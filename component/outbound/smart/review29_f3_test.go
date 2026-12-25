// SPDX-License-Identifier: AGPL-3.0-only
package smart

import (
	"testing"
	"time"
)

func TestReview29ReuseClassMatchAndMiss(t *testing.T) {
	admit := func(c []Candidate) func(int) (Candidate, bool) {
		return func(i int) (Candidate, bool) { return c[i], true }
	}
	checkSlowVote := func(t *testing.T, e *Engine, ticket *Ticket, wantSlow bool) {
		t.Helper()
		s := e.sites[ticket.site]
		class := slowClassPage
		if ticket.media {
			class = slowClassMedia
		}
		v := s.votes[ticket.bucket].classes[class]
		if wantSlow && (v.slow != 1 || v.fast != 0) {
			t.Fatalf("expected slow vote, got %+v", v)
		}
		if !wantSlow && (v.slow != 0 || v.fast != 1) {
			t.Fatalf("expected fast vote, got %+v", v)
		}
	}

	t.Run("page-to-media-miss", func(t *testing.T) {
		e, _ := clockEngine()
		c := candidates()
		scope := new(LeaseScope)
		_, x := e.PickWithScope("www.youtube.com", 0, c, scope)
		x.Response(20 * time.Millisecond)
		_, p := e.PickWithScope("www.youtube.com", 0, c, scope)
		p.Response(20 * time.Millisecond)
		if _, cached := e.Reuse("cdn.googlevideo.com", 0, scope, admit(c)); cached != nil {
			t.Fatalf("page hint reused for media request: best=%.1fms", cached.best)
		}
		_, full := e.PickWithScope("cdn.googlevideo.com", 0, c, scope)
		if full.node != p.node {
			t.Fatal("category miss lost shared service preference")
		}
		if full.best != 100 {
			t.Fatalf("full media score=%.1fms, want 100ms", full.best)
		}
		full.Response(120 * time.Millisecond)
		checkSlowVote(t, e, full, false)
		if e.sites[full.site].Slow[0] != 0 {
			t.Fatal("media request classified slow against page score")
		}
	})

	t.Run("media-to-page-miss", func(t *testing.T) {
		e, _ := clockEngine()
		c := candidates()
		scope := new(LeaseScope)
		_, x := e.PickWithScope("cdn.googlevideo.com", 0, c, scope)
		x.Response(20 * time.Millisecond)
		_, p := e.PickWithScope("cdn.googlevideo.com", 0, c, scope)
		p.Response(20 * time.Millisecond)
		// Page traffic raises only page samples; a media hint must not be
		// reused for the new category.
		_, q := e.Pick("www.youtube.com", 0, c)
		q.Response(300 * time.Millisecond)
		if _, cached := e.Reuse("www.youtube.com", 0, scope, admit(c)); cached != nil {
			t.Fatalf("media hint reused for page request: best=%.1fms", cached.best)
		}
		_, full := e.PickWithScope("www.youtube.com", 0, c, scope)
		if full.best <= 100 {
			t.Fatalf("full page score=%.1fms did not use page samples", full.best)
		}
		e.sites[full.site].votes[0] = slowVotes{}
		full.Response(120 * time.Millisecond)
		checkSlowVote(t, e, full, false)
		if e.sites[full.site].Slow[0] != 0 {
			t.Fatal("page request classified slow against media score")
		}
	})

	t.Run("same-class-hit-and-scores-match", func(t *testing.T) {
		e, n := clockEngine()
		c := candidates()
		scope := new(LeaseScope)
		_, x := e.PickWithScope("www.youtube.com", 0, c, scope)
		x.Response(20 * time.Millisecond)
		_, p := e.PickWithScope("www.youtube.com", 0, c, scope)
		p.Response(20 * time.Millisecond)
		_, cached := e.Reuse("www.youtube.com", 0, scope, admit(c))
		if cached == nil {
			t.Fatal("same-class reuse unexpectedly missed")
		}
		_, full := e.PickWithScope("www.youtube.com", 0, c, scope)
		if cached.best != full.best {
			t.Fatalf("cached best=%.1fms full best=%.1fms", cached.best, full.best)
		}
		if cached.HasBackup() != full.HasBackup() {
			t.Fatalf("cached backup=%v full backup=%v", cached.HasBackup(), full.HasBackup())
		}
		*n = n.Add(time.Second)
		if _, missed := e.Reuse("www.youtube.com", 0, scope, admit(c)); missed != nil {
			t.Fatal("cross-second reuse did not miss")
		}
		if _, missed := e.Reuse("www.youtube.com", 1, scope, admit(c)); missed != nil {
			t.Fatal("cross-bucket reuse did not miss")
		}
	})
}
