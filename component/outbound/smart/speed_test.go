// SPDX-License-Identifier: AGPL-3.0-only
package smart

import (
	"os"
	"testing"
	"time"
)

func measure(t *testing.T, e *Engine, host string, b int, d time.Duration, want int) {
	t.Helper()
	idx, tk := e.Pick(host, b, candidates())
	if idx != want {
		t.Fatalf("got %d want %d: %v", idx, want, e.Stats())
	}
	tk.Response(100 * time.Millisecond)
	tk.Transfer(d)
	tk.Transfer(d)
}
func TestSpeedAttribution(t *testing.T) {
	for _, limited := range []bool{false, true} {
		e, now := clockEngine()
		const host = "video.youtube.com"
		for range 3 {
			measure(t, e, host, 0, 100*time.Millisecond, 0)
		}
		for range 3 {
			measure(t, e, host, 0, time.Second, 0)
		}
		if e.Stats()["speed_suspected"] != 1 {
			t.Fatal(e.Stats())
		}
		// Neither a related registration nor the other family should be penalized.
		measure(t, e, "google.com", 0, time.Second, 0)
		measure(t, e, host, 1, time.Second, 0)
		d := 150 * time.Millisecond
		if limited {
			d = time.Second
		}
		for range 2 {
			measure(t, e, host, 0, d, 1)
		}
		if limited {
			measure(t, e, host, 0, time.Second, 0)
			if e.Stats()["speed_site_limited"] != 1 {
				t.Fatal(e.Stats())
			}
		} else {
			measure(t, e, host, 0, d, 1)
			if e.Stats()["speed_degraded"] != 1 {
				t.Fatal(e.Stats())
			}
		}
		if e.Stats()["mib_samples"] != 11 {
			t.Fatal("double counted")
		}
		wantAfter := 0
		if !limited {
			wantAfter = 1
			snap := e.Decisions(-1, 10, 10)
			if len(snap.Sites) == 0 || snap.Sites[0].Buckets[0].Node != e.NodeTag("b") || snap.Sites[0].Buckets[0].Samples == 0 {
				t.Fatalf("degraded site did not persist alternate: %+v", snap)
			}
		}
		*now = now.Add(11 * time.Minute)
		measure(t, e, host, 0, d, wantAfter)
	}
}
func TestSpeedHistoryOverflowColdRestartsBaseline(t *testing.T) {
	start := time.Unix(1800000000, 0)
	var h speedHistory
	for i := 0; i < speedHistoryLimit; i++ {
		if h.add(start.Add(time.Duration(i)*time.Second), time.Duration(i+100)*time.Millisecond) {
			t.Fatalf("overflowed within capacity at %d", i)
		}
	}
	if len(h.Minima) != speedHistoryLimit || h.Minima[0].Elapsed != 100*time.Millisecond {
		t.Fatalf("capacity baseline: len=%d first=%v", len(h.Minima), h.Minima[0].Elapsed)
	}
	if !h.add(start.Add(64*time.Second), 164*time.Millisecond) {
		t.Fatal("expected cold restart at capacity overflow")
	}
	if len(h.Minima) != 0 || h.Recent != [3]time.Time{} {
		t.Fatalf("overflow kept partial baseline: len=%d recent=%v", len(h.Minima), h.Recent)
	}
	if h.add(start.Add(65*time.Second), 165*time.Millisecond) {
		t.Fatal("unexpected overflow during re-warm")
	}
	if len(h.Minima) != 1 || h.Minima[0].Elapsed != 165*time.Millisecond || h.Recent[2] != start.Add(65*time.Second) {
		t.Fatalf("re-warm baseline: %+v recent=%v", h.Minima, h.Recent)
	}
}

func TestSpeedExpiryAndPersistence(t *testing.T) {
	e, _ := clockEngine()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := e.Open(dir, "g"); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		measure(t, e, "example.org", 0, 100*time.Millisecond, 0)
	}
	if err := e.Save(); err != nil {
		t.Fatal(err)
	}
	e.Close()
	fresh, now := clockEngine()
	if err := fresh.Open(dir, "g"); err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	if len(fresh.speeds) != 1 {
		t.Fatal("missing baseline")
	}
	*now = now.Add(24 * time.Hour)
	for range 5 {
		measure(t, fresh, "example.org", 0, time.Second, 0)
	}
	if fresh.Stats()["speed_suspected"] != 0 {
		t.Fatal("stale baseline")
	}
	measure(t, fresh, "example.org", 2, time.Second, 0)
	if fresh.Stats()["mib_samples"] != 5 {
		t.Fatal("UDP measured")
	}
}
