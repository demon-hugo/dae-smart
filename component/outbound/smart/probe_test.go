// SPDX-License-Identifier: AGPL-3.0-only
package smart

import (
	"bytes"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestProbeImportUsesObservationTime(t *testing.T) {
	e, now := clockEngine()
	c := Candidate{ID: "a"}
	e.BindProbeConfig(&c, "X")
	at := now.Add(-29 * time.Minute)
	e.ObserveProbeAt(c, 0, 100*time.Millisecond, at)
	for _, bad := range []time.Time{at, at.Add(-time.Second), now.Add(-freshTTL), now.Add(time.Second), {}} {
		e.ObserveProbeAt(c, 0, 4*time.Second, bad)
	}
	if got := e.Stats()["probe_samples"]; got != 1 {
		t.Fatalf("accepted %d samples", got)
	}
	id := e.NodeTag(c.ID)
	n := e.nodes[id]
	score := func() float64 { return n.scoreFor(id, 0, nil, *now, 300, 1, c.probeConfig) }
	if score() != 100 {
		t.Fatalf("fresh delayed score %.1f", score())
	}
	*now = at.Add(freshTTL)
	if score() != 300 {
		t.Fatalf("expired probe still scored %.1f", score())
	}
}

func TestProbeConfigIsolationAndSnapshot(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	e, now := clockEngine()
	if err := e.Open(dir, "group"); err != nil {
		t.Fatal(err)
	}
	a, b := Candidate{ID: "shared"}, Candidate{ID: "shared"}
	const oldURL = "https://old.example/probe"
	const newURL = "https://new.example/probe"
	e.BindProbeConfig(&a, oldURL)
	e.BindProbeConfig(&b, newURL)
	e.ObserveProbeAt(a, 0, 100*time.Millisecond, *now)
	_, ticket := e.Pick("example.com", 0, []Candidate{a})
	ticket.Response(200 * time.Millisecond)
	id := e.NodeTag(a.ID)
	check := func(e *Engine, c Candidate, want float64) {
		t.Helper()
		if got := e.nodes[id].scoreFor(id, 0, nil, *now, 300, 1, c.probeConfig); got != want {
			t.Fatalf("score %.2f, want %.2f", got, want)
		}
	}
	check(e, a, 185)
	check(e, b, 200)
	*now = now.Add(time.Second)
	e.ObserveProbeAt(b, 0, time.Second, *now)
	check(e, b, 320)
	*now = now.Add(time.Second)
	e.ObserveProbeAt(a, 0, 100*time.Millisecond, *now)
	check(e, a, 185)
	check(e, b, 320)
	if err := e.Save(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(e.StatePath())
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(data, []byte(oldURL)) || bytes.Contains(data, []byte(newURL)) {
		t.Fatal("raw probe config persisted")
	}
	if err = e.Close(); err != nil {
		t.Fatal(err)
	}
	loaded, clock := clockEngine()
	*clock = *now
	if err = loaded.Open(dir, "group"); err != nil {
		t.Fatal(err)
	}
	defer loaded.Close()
	loaded.BindProbeConfig(&a, oldURL)
	loaded.BindProbeConfig(&b, newURL)
	check(loaded, a, 185)
	check(loaded, b, 320)
	loaded.ObserveProbeAt(a, 0, time.Second, *clock)
	if got := loaded.Stats()["probe_samples"]; got != 0 {
		t.Fatalf("duplicate survived reopen: %d", got)
	}
}

func TestProbeConcurrentImportDeduplicated(t *testing.T) {
	e, now := clockEngine()
	c := Candidate{ID: "node"}
	e.BindProbeConfig(&c, "url")
	var wg sync.WaitGroup
	for range 64 {
		wg.Go(func() { e.ObserveProbeAt(c, 0, time.Millisecond, *now) })
	}
	wg.Wait()
	if got := e.Stats()["probe_samples"]; got != 1 {
		t.Fatalf("concurrent imports recorded %d samples", got)
	}
}
