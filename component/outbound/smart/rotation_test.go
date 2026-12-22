// SPDX-License-Identifier: AGPL-3.0-only

package smart

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"hash/maphash"
	"path/filepath"
	"testing"
	"time"
)

func checkRecency(t *testing.T, e *Engine) {
	t.Helper()
	if e.recency.Len() != len(e.sites) {
		t.Fatalf("list=%d sites=%d", e.recency.Len(), len(e.sites))
	}
	for it := e.recency.Front(); it != nil; it = it.Next() {
		s := e.sites[it.Value.(string)]
		if s == nil || s.entry != it {
			t.Fatal("stale or duplicate recency entry")
		}
	}
}

func TestSmartRotationCapacity(t *testing.T) {
	e, now := clockEngine()
	cs := candidates()
	scope := new(LeaseScope)
	pick := func(i int) *Ticket {
		_, tk := e.PickWithScope(fmt.Sprintf("site%d.test", i), 0, cs, scope)
		return tk
	}
	first, second := pick(0), pick(1)
	first.Response(time.Millisecond)
	for i := 2; i < maxSites; i++ {
		pick(i)
	}
	_, hit := e.Reuse("site0.test", 0, scope, func(i int) (Candidate, bool) { return cs[i], true })
	if hit == nil {
		t.Fatal("expected successful reuse")
	}
	pick(maxSites)
	if e.sites[first.site] == nil || e.sites[second.site] != nil || e.stats["evictions"] != 1 {
		t.Fatal("cache hit must promote the lease, even at the same timestamp")
	}
	checkRecency(t, e)
	replacement := pick(1)
	second.Response(time.Millisecond)
	if e.sites[second.site].Confirmed || replacement.seq == second.seq {
		t.Fatal("late response reclaimed an evicted lease")
	}
	*now = now.Add(11 * time.Second)
	pick(1) // expire a single provisional lease before the next prune
	checkRecency(t, e)
	e.prune(*now)
	checkRecency(t, e)
	if len(e.sites) != 2 || e.sites[first.site] == nil {
		t.Fatal("provisional and confirmed TTLs were not preserved")
	}
	e.prune(now.Add(siteTTL))
	checkRecency(t, e)
	if len(e.sites) != 0 {
		t.Fatal("expired leases survived pruning")
	}
}

func TestSmartRotationRestartOrder(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	e, now := clockEngine()
	if err := e.Open(dir, "rotation"); err != nil {
		t.Fatal(err)
	}
	cs := candidates()
	for _, name := range []string{"a.test", "b.test", "c.test", "a.test"} {
		_, tk := e.Pick(name, 0, cs)
		tk.Response(time.Millisecond)
		*now = now.Add(time.Second)
	}
	if err := e.Save(); err != nil {
		t.Fatal(err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	fresh := New()
	fresh.now = e.now
	if err := fresh.Open(dir, "rotation"); err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	checkRecency(t, fresh)
	fresh.trimSites(2)
	checkRecency(t, fresh)
	if len(fresh.sites) != 2 || fresh.sites[fresh.hash("site", "b.test")] != nil {
		t.Fatal("restart lost last-use ordering")
	}
}

func TestSmartRotationDigestAndRanking(t *testing.T) {
	e, _ := clockEngine()
	legacy := func(kind, value string) string {
		h := hmac.New(sha256.New, e.key[:])
		h.Write([]byte(kind + "\x00" + value))
		return hex.EncodeToString(h.Sum(nil))
	}
	cs := make([]Candidate, 100)
	for i := range cs {
		cs[i] = Candidate{Index: i, ID: fmt.Sprint(i)}
	}
	for i := range 80 {
		name := fmt.Sprintf("domain%d.test", i)
		siteID := legacy("site", name)
		var pair [4 * sha256.Size]byte
		copy(pair[:], siteID)
		var best uint64
		var want int
		for j, c := range cs {
			copy(pair[2*sha256.Size:], legacy("node", c.ID))
			rank := maphash.Bytes(e.lookupSeeds[0], pair[:])
			if rank >= best {
				best, want = rank, j
			}
		}
		got, tk := e.Pick(name, 0, cs)
		if got != want || tk.site != siteID || tk.speedKey != legacy("tcp4", name) || tk.node != legacy("node", cs[want].ID) {
			t.Fatalf("keyed ranking or identity changed for %s", name)
		}
	}
	for i := range 201 {
		if idx, _ := e.Pick("", 2, cs); idx != (i+1)%len(cs) {
			t.Fatalf("IP-only rotation skipped a member: %d", idx)
		}
	}
}

// Exercise position reuse, changes in candidate order and the node cap.
// Cached identities must not preserve a previous score or a detached node.
func TestSmartRotationCandidateRefs(t *testing.T) {
	e, now := clockEngine()
	cs := candidates()
	assertPick := func(list []Candidate, want int) {
		t.Helper()
		got, tk := e.Pick("", 0, list)
		if got != want || tk == nil || tk.node != e.hash("node", cs[want].ID) {
			t.Fatalf("got index %d, want %d from %+v", got, want, list)
		}
	}
	assertPick(cs, 0)
	assertPick(cs[1:], 1)
	assertPick([]Candidate{cs[1], cs[0]}, 0)
	assertPick(cs, 0)
	cs[0].Priority = 4
	assertPick(cs, 1)
	cs[0].Priority = 1
	id := e.hash("node", cs[0].ID)
	stale := e.nodes[id]
	stale.Real[0].add(1000, *now)
	assertPick(cs, 1)
	stale.Used = now.Add(-time.Hour)
	for i := len(e.nodes); i < maxNodes; i++ {
		e.node(fmt.Sprint(i), *now)
	}
	e.node("overflow", *now)
	if e.nodes[id] != nil || e.scratch.refs != nil {
		t.Fatal("eviction retained a detached candidate")
	}
	assertPick(cs, 0)
	if e.nodes[id] == stale {
		t.Fatal("evicted score was revived")
	}
}

func TestSmartRotationRecycledSite(t *testing.T) {
	e, now := clockEngine()
	cs := candidates()
	_, late := e.Pick("first.test", 0, cs)
	old := e.sites[late.site]
	old.Confirmed = true
	old.Slow[2] = 3
	old.Exceptions[1] = "other"
	old.recent[3] = leaseHint{scope: new(LeaseScope)}
	old.Nodes["other"] = &record{}
	r := old.Nodes[old.Preferred]
	r.Real[1].add(1500, *now)
	r.Fails[0] = 4
	r.TrialUntil[3] = now.Add(time.Minute)
	for i := 1; i < maxSites; i++ {
		e.Pick(fmt.Sprintf("rotation%d.test", i), 0, cs)
	}
	_, fresh := e.Pick("replacement.test", 0, cs)
	s := e.sites[fresh.site]
	if e.sites[late.site] != nil || s != old || s.Seq == late.seq || len(s.Nodes) != 1 || s.Nodes[fresh.node] != r {
		t.Fatal("expected one recycled slot and fresh identity")
	}
	late.Response(time.Second)
	if s.Confirmed || s.Slow != [4]int{} || s.Exceptions != [4]string{fresh.node} || s.candidateUntil != [4]time.Time{now.Add(10 * time.Second)} || s.recent != [4]leaseHint{} || *r != (record{}) {
		t.Fatal("reused slot inherited service feedback")
	}
	fresh.Response(time.Millisecond)
	if !s.Confirmed || r.Real[0].Count != 1 || r.Real[0].Value != 1 {
		t.Fatal("new feedback did not reach replacement")
	}
	checkRecency(t, e)
}
