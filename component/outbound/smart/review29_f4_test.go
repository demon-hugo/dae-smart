// SPDX-License-Identifier: AGPL-3.0-only
package smart

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestReview29SpeedHistoryOverflowIsExactOrCold(t *testing.T) {
	var h speedHistory
	n := time.Unix(1800000000, 0)
	for i := 0; i < 65; i++ {
		h.add(n.Add(time.Duration(i)*time.Second), time.Duration(i+100)*time.Millisecond)
	}
	h.expire(n.Add(24*time.Hour + 62*time.Second))
	if len(h.Minima) != 0 && h.Minima[0].Elapsed != 163*time.Millisecond {
		t.Fatalf("after expiry min=%v; want 163ms or explicit cold restart", h.Minima[0].Elapsed)
	}
}

func liveSpeedMin(points []speedPoint, now time.Time) (time.Duration, bool) {
	var best time.Duration
	found := false
	for _, p := range points {
		if now.Sub(p.At) >= 24*time.Hour {
			continue
		}
		if !found || p.Elapsed < best {
			best, found = p.Elapsed, true
		}
	}
	return best, found
}

func TestReview29SpeedHistoryMatchesFullQueue(t *testing.T) {
	start := time.Unix(1800000000, 0)
	seqs := map[string][]time.Duration{
		"increasing": func() []time.Duration {
			out := make([]time.Duration, speedHistoryLimit)
			for i := range out {
				out[i] = time.Duration(100+i) * time.Millisecond
			}
			return out
		}(),
		"decreasing": func() []time.Duration {
			out := make([]time.Duration, speedHistoryLimit)
			for i := range out {
				out[i] = time.Duration(200-i) * time.Millisecond
			}
			return out
		}(),
		"equal": func() []time.Duration {
			out := make([]time.Duration, speedHistoryLimit)
			for i := range out {
				out[i] = 100 * time.Millisecond
			}
			return out
		}(),
		"mixed": func() []time.Duration {
			out := make([]time.Duration, speedHistoryLimit)
			for i := range out {
				out[i] = time.Duration(100+(i*37)%900) * time.Millisecond
			}
			return out
		}(),
	}
	for name, ds := range seqs {
		t.Run(name, func(t *testing.T) {
			var h speedHistory
			var all []speedPoint
			for i, d := range ds {
				at := start.Add(time.Duration(i) * time.Second)
				if h.add(at, d) {
					t.Fatalf("cold reset within capacity at %d", i)
				}
				all = append(all, speedPoint{at, d})
				h.expire(at)
				want, _ := liveSpeedMin(all, at)
				if len(h.Minima) == 0 || h.Minima[0].Elapsed != want {
					t.Fatalf("at %d: minima=%v want %v", i, h.Minima, want)
				}
			}
		})
	}

	// Exactly 64 increasing points stay exact across the 24-hour boundary;
	// the stale fastest points expire without losing the true live minimum.
	var h speedHistory
	for i := 0; i < speedHistoryLimit; i++ {
		h.add(start.Add(time.Duration(i)*time.Second), time.Duration(i+100)*time.Millisecond)
	}
	h.expire(start.Add(24*time.Hour + 62*time.Second))
	if len(h.Minima) != 1 || h.Minima[0].Elapsed != 163*time.Millisecond {
		t.Fatalf("cross-day exact minimum: %v", h.Minima)
	}
	h.expire(start.Add(24*time.Hour + 63*time.Second))
	if len(h.Minima) != 0 {
		t.Fatalf("expired minima survived: %v", h.Minima)
	}

	// Equal samples replace older candidates with the same elapsed value and
	// never consume capacity.
	var equal speedHistory
	for i := 0; i < 70; i++ {
		if equal.add(start.Add(time.Duration(i)*time.Second), 100*time.Millisecond) {
			t.Fatalf("equal sample overflowed at %d", i)
		}
	}
	if len(equal.Minima) != 1 || equal.Minima[0].Elapsed != 100*time.Millisecond {
		t.Fatalf("equal baseline: %v", equal.Minima)
	}
	equal.expire(start.Add(24*time.Hour + 69*time.Second))
	if len(equal.Minima) != 0 {
		t.Fatalf("equal sample did not expire at boundary: %v", equal.Minima)
	}
}

func TestReview29SpeedHistoryColdResetReusesCleanly(t *testing.T) {
	start := time.Unix(1800000000, 0)
	var h speedHistory
	for i := 0; i < speedHistoryLimit; i++ {
		h.add(start.Add(time.Duration(i)*time.Second), time.Duration(i+100)*time.Millisecond)
	}
	if cold := h.add(start.Add(64*time.Second), 164*time.Millisecond); !cold {
		t.Fatal("65th increasing sample did not cold reset")
	}
	if len(h.Minima) != 0 || h.Recent != [3]time.Time{} {
		t.Fatalf("cold reset kept state: minima=%v recent=%v", h.Minima, h.Recent)
	}
	for i := 0; i < 10; i++ {
		if h.add(start.Add(time.Duration(65+i)*time.Second), time.Duration(165+i)*time.Millisecond) {
			t.Fatalf("cold restart overflowed early at %d", i)
		}
	}
	if len(h.Minima) != 10 || h.Minima[0].Elapsed != 165*time.Millisecond {
		t.Fatalf("re-warm baseline: %v", h.Minima)
	}
}

func TestReview29SpeedHistorySnapshotRestore(t *testing.T) {
	e, now := clockEngine()
	dir := filepath.Join(t.TempDir(), "state")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := e.Open(dir, "g"); err != nil {
		t.Fatal(err)
	}
	key, _, _ := e.siteIDs("example.org", 0)
	savedAt := *now
	var h speedHistory
	for i := 0; i < speedHistoryLimit; i++ {
		h.add(savedAt.Add(time.Duration(i)*time.Second), time.Duration(i+100)*time.Millisecond)
	}
	*now = savedAt.Add(64 * time.Second)
	e.speeds[key] = &speedState{speedHistory: h}
	if err := e.Save(); err != nil {
		t.Fatal(err)
	}
	e.Close()

	fresh, freshNow := clockEngine()
	*freshNow = savedAt.Add(64 * time.Second)
	if err := fresh.Open(dir, "g"); err != nil {
		t.Fatal(err)
	}
	restored := fresh.speeds[key]
	if restored == nil || len(restored.Minima) != speedHistoryLimit || restored.Minima[0].Elapsed != 100*time.Millisecond {
		t.Fatalf("restored baseline: %+v", restored)
	}
	if cold := restored.add(savedAt.Add(65*time.Second), 164*time.Millisecond); !cold || len(restored.Minima) != 0 {
		t.Fatal("restored overflow did not cold reset")
	}
	if err := fresh.Save(); err != nil {
		t.Fatal(err)
	}
	fresh.Close()

	again, againNow := clockEngine()
	*againNow = savedAt.Add(64 * time.Second)
	if err := again.Open(dir, "g"); err != nil {
		t.Fatal(err)
	}
	defer again.Close()
	if len(again.speeds) != 0 {
		t.Fatalf("cold reset snapshot persisted a baseline: %d", len(again.speeds))
	}
}

func TestReview29SpeedHistoryOverflowInTransfer(t *testing.T) {
	e, _ := clockEngine()
	const host = "video.example.org"
	for i := 0; i < speedHistoryLimit; i++ {
		measure(t, e, host, 0, time.Duration(100+i)*time.Millisecond, 0)
	}
	_, key, _ := e.siteIDs(host, 0)
	st := e.speeds[key]
	if st == nil || len(st.Minima) != speedHistoryLimit || st.Minima[0].Elapsed != 100*time.Millisecond {
		t.Fatalf("precondition baseline: %+v", st)
	}
	revision := st.revision
	measure(t, e, host, 0, 164*time.Millisecond, 0)
	s := e.Stats()
	if s["speed_history_resets"] != 1 || len(st.Minima) != 0 || !st.verifyUntil.IsZero() ||
		st.source != "" || st.siteSeq != 0 || st.revision == revision {
		t.Fatalf("overflow did not cold reset state: stats=%v state=%+v", s, st)
	}
	measure(t, e, host, 0, 165*time.Millisecond, 0)
	if len(st.Minima) != 1 || st.Minima[0].Elapsed != 165*time.Millisecond || st.verifyUntil.After(time.Unix(1800000000, 0)) {
		t.Fatalf("re-warm after transfer overflow: %+v", st)
	}
}
