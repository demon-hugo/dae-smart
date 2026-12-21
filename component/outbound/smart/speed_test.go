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
func TestSpeedHistoryOverflowKeepsFastestBaseline(t *testing.T) {
	start := time.Unix(1800000000, 0)
	var h speedHistory
	h.add(start, 100*time.Millisecond)
	for i := 1; i <= 100; i++ {
		h.add(start.Add(time.Duration(i)*time.Second), time.Duration(100+i)*time.Millisecond)
	}
	if len(h.Minima) != 64 || h.Minima[0].Elapsed != 100*time.Millisecond {
		t.Fatalf("baseline lost on overflow: len=%d first=%v", len(h.Minima), h.Minima[0].Elapsed)
	}
	if h.Recent[2] != start.Add(100*time.Second) {
		t.Fatalf("recent sample not updated: %v", h.Recent)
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
