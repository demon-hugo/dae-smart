// SPDX-License-Identifier: AGPL-3.0-only

package smart

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func sparseSnapshot(t *testing.T, dir string, seed byte, size int64) string {
	t.Helper()
	name := strings.Repeat(string(rune('a'+seed)), 64) + ".json"
	path := filepath.Join(dir, name)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(size); err != nil {
		f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestReview28StateBudgetIsSharedAcrossSnapshotFiles(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	// Two individually-under-limit files whose sum exceeds the global budget.
	sparseSnapshot(t, dir, 0, smartStateBudget/2+1)
	sparseSnapshot(t, dir, 1, smartStateBudget/2+1)
	e := New()
	if err := e.Open(dir, "group"); err == nil {
		t.Fatal("over-budget multi-file state directory accepted")
	}
	if e.stats["persistence_errors"] == 0 {
		t.Fatal("budget rejection was not counted")
	}
}

func TestReview28SaveChecksOtherSnapshotFiles(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	e := New()
	if err := e.Open(dir, "group-one"); err != nil {
		t.Fatal(err)
	}
	_, x := e.Pick("cdn.googlevideo.com", 1, candidates())
	x.Response(200 * time.Millisecond)
	other := sparseSnapshot(t, dir, 2, smartStateBudget-1024)
	before, err := os.Stat(e.StatePath())
	if !os.IsNotExist(err) {
		t.Fatalf("unexpected snapshot before save: %v", err)
	}
	if err := e.Save(); err == nil {
		t.Fatal("save exceeded shared directory budget")
	}
	if after, err := os.Stat(e.StatePath()); !os.IsNotExist(err) && after.Size() > 0 {
		t.Fatal("failed budget save published a snapshot")
	}
	if err := os.Remove(other); err != nil {
		t.Fatal(err)
	}
	if err := e.Save(); err != nil {
		t.Fatalf("save after freeing budget failed: %v", err)
	}
	_ = before
}

func TestReview28MediaAveragePersists(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	e := New()
	if err := e.Open(dir, "group"); err != nil {
		t.Fatal(err)
	}
	_, x := e.Pick("cdn.googlevideo.com", 1, candidates()[1:])
	x.Response(180 * time.Millisecond)
	if err := e.Save(); err != nil {
		t.Fatal(err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	loaded := New()
	if err := loaded.Open(dir, "group"); err != nil {
		t.Fatal(err)
	}
	defer loaded.Close()
	n := loaded.nodes[loaded.NodeTag("b")]
	if n == nil || n.Media[1].Count != 1 || n.Media[1].Value != 180 {
		t.Fatalf("media average not restored: %+v", n)
	}
	site := loaded.sites[x.site]
	if site == nil || site.Nodes[x.node] == nil || site.Nodes[x.node].Media[1].Value != 180 {
		t.Fatalf("site media average not restored: %+v", site)
	}
}

func TestReview28SpeedCooldownStartsAtExpiry(t *testing.T) {
	for _, prefer := range []bool{false, true} {
		e, n := clockEngine()
		const host = "video.youtube.com"
		_, key, _ := e.siteIDs(host, 0)
		expiry := n.Add(-4 * time.Minute)
		st := &speedState{bucket: 0}
		if prefer {
			st.preferUntil = expiry
		} else {
			st.verifyUntil = expiry
		}
		e.speeds[key] = st
		// First access happens four minutes after expiry. The five-minute
		// cooldown must have only one minute left, not a fresh five minutes.
		if _, tk := e.Pick(host, 0, candidates()); tk == nil {
			t.Fatal("pick failed")
		}
		want := expiry.Add(5 * time.Minute)
		if !st.cooldown.Equal(want) {
			t.Fatalf("prefer=%v cooldown=%v want expiry+5m=%v", prefer, st.cooldown, want)
		}
		if e.Stats()["speed_expired"] != 1 {
			t.Fatalf("speed_expired=%d", e.Stats()["speed_expired"])
		}
	}
}
