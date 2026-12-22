// SPDX-License-Identifier: AGPL-3.0-only
package smart

import (
	"context"
	"testing"
	"time"
)

func TestBackupHintRequiresDistinctHealthyMember(t *testing.T) {
	e, _ := clockEngine()
	c := candidates()
	const host = "example.com"
	scope := new(LeaseScope)
	_, a := e.PickWithScope(host, 0, c, scope)
	if !a.HasBackup() {
		t.Fatal("missing backup")
	}
	a.Response(time.Millisecond)
	_, b := e.Reuse(host, 0, scope, func(i int) (Candidate, bool) { return c[i], i == 0 })
	if b == nil || b.HasBackup() {
		t.Fatal("reused stale backup health")
	}
	alt := e.hash("node", c[1].ID)
	r := &record{}
	r.Fails[0] = 2
	r.FailureAt[0] = e.now()
	e.sites[a.site].Nodes[alt] = r
	_, cool := e.Reuse(host, 0, scope, func(i int) (Candidate, bool) { return c[i], true })
	if cool == nil || cool.HasBackup() {
		t.Fatal("cooling backup shortened reused dial")
	}
	_, cool = e.Pick(host, 0, c)
	if cool.HasBackup() {
		t.Fatal("cooling backup shortened ranked dial")
	}
	c[1].ID = c[0].ID
	_, dup := e.Pick(host, 0, c)
	if dup.HasBackup() {
		t.Fatal("duplicate exit counted as backup")
	}
	_, single := e.Pick(host, 0, c[:1])
	if single.HasBackup() {
		t.Fatal("single member lost dial budget")
	}
}

func TestBudgetExpiresDuringRanking(t *testing.T) {
	e, n := clockEngine()
	c := candidates()
	const host = "example.com"
	_, a := e.Pick(host, 0, c[:1])
	a.Response(time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// e.now runs after the initial context check under the selection lock.
	e.now = func() time.Time { cancel(); return *n }
	if i, x := e.PickWithScopeContext(ctx, host, 0, c[1:], nil); i != -1 || x != nil {
		t.Fatal("issued ticket after cancellation")
	}
	s := e.sites[a.site]
	if s.selected(0) != a.node || s.seq[0] != a.seq || len(e.Decisions(0, 10, 10).Events) != 0 {
		t.Fatal("expired ranking changed the lease or switch log")
	}
}
