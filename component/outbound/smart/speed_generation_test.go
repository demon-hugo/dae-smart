// SPDX-License-Identifier: AGPL-3.0-only

package smart

import (
	"testing"
	"time"
)

func TestSpeedTrialYieldsToNewServiceLease(t *testing.T) {
	for _, phase := range []string{"pending", "first", "second", "return-to-source"} {
		t.Run(phase, func(t *testing.T) {
			e, _ := clockEngine()
			const host = "video.youtube.com"
			for range 3 {
				measure(t, e, host, 0, 100*time.Millisecond, 0)
			}
			for range 3 {
				measure(t, e, host, 0, time.Second, 0)
			}
			_, key, _ := e.siteIDs(host, 0)
			st := e.speeds[key]
			if st.verifyUntil.IsZero() {
				t.Fatal("expected pending validation")
			}
			var stale *Ticket
			if phase == "second" {
				measure(t, e, host, 0, 150*time.Millisecond, 1)
			}
			if phase == "first" || phase == "second" {
				idx, tk := e.Pick(host, 0, candidates())
				if idx != 1 {
					t.Fatal("expected alternate")
				}
				tk.Response(100 * time.Millisecond)
				stale = tk
			}
			c := Candidate{Index: 2, ID: "c", Priority: 1, Probe: 900 * time.Millisecond}
			_, latest := e.Pick("google.com", 0, []Candidate{c})
			latest.Response(900 * time.Millisecond)
			want := 2
			if phase == "return-to-source" {
				_, latest = e.Pick("google.com", 0, candidates()[:1])
				latest.Response(100 * time.Millisecond)
				want = 0
			}
			if stale != nil {
				stale.Transfer(20 * time.Millisecond)
				if st.first != 0 || st.Minima[0].Elapsed != 100*time.Millisecond {
					t.Errorf("stale transfer wrote first=%v, baseline=%v", st.first, st.Minima[0].Elapsed)
				}
			}
			if i, _ := e.Pick(host, 0, append(candidates(), c)); i != want {
				t.Errorf("picked %d over newer lease %d", i, want)
			}
			if !st.verifyUntil.IsZero() || st.alternate != "" || e.Stats()["speed_degraded"] != 0 {
				t.Errorf("obsolete trial still active or committed")
			}
		})
	}
}

func TestSpeedTrialRejectsExpiredBucket(t *testing.T) {
	e, now := clockEngine()
	const host = "video.youtube.com"
	for range 3 {
		measure(t, e, host, 0, 100*time.Millisecond, 0)
	}
	for range 3 {
		measure(t, e, host, 0, time.Second, 0)
	}
	measure(t, e, host, 0, 150*time.Millisecond, 1)
	_, late := e.Pick(host, 0, candidates())
	late.Response(100 * time.Millisecond)
	// Even an unexpired shared lease cannot keep a stale ticket alive.
	*now = now.Add(30 * time.Minute)
	measure(t, e, "google.com", 1, 100*time.Millisecond, 0)
	*now = now.Add(31 * time.Minute)
	late.Transfer(10 * time.Millisecond)
	st := e.speeds[late.speedKey]
	if st.Minima[0].Elapsed != 100*time.Millisecond || !st.verifyUntil.IsZero() || st.first != 0 {
		t.Fatal("expired speed sample survived the bucket deadline")
	}
}
