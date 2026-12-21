package smart

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

func TestAuditSwitchExpiry(t *testing.T) {
	e, n := clockEngine()
	c := candidates()
	_, a := e.Pick("example.com", 0, c[:1])
	a.Response(time.Millisecond)
	_, b := e.Pick("example.com", 0, c[1:])
	b.Failure()
	*n = n.Add(11 * time.Second)
	if i, _ := e.Pick("example.com", 0, c); i == 1 {
		t.Errorf("never successful B still preferred after 11s, remaining %v", e.sites[a.site].Until.Sub(*n))
	}
}
func TestAuditConfirm(t *testing.T) {
	e, _ := clockEngine()
	c := candidates()
	_, a := e.Pick("example.com", 0, c[:1])
	a.Response(time.Millisecond)
	e.Pick("example.com", 0, c[1:])
	v := e.Decisions(0, 10, 10).Sites[0].Buckets[0]
	if v.Confirmed {
		t.Errorf("new B confirmed with %d samples", v.Samples)
	}
}
func TestAuditPersist(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	e := New()
	if err := e.Open(dir, "g"); err != nil {
		t.Fatal(err)
	}
	c := candidates()
	_, a := e.Pick("example.com", 0, c[:1])
	a.Failure()
	_, b := e.Pick("example.com", 0, c[1:])
	b.Response(time.Millisecond)
	if err := e.Save(); err != nil {
		t.Fatal(err)
	}
	f := New()
	if err := f.Open(dir, "g"); err != nil {
		t.Fatal(err)
	}
	c[0].Probe = time.Second
	c[1].Probe = time.Millisecond
	if i, _ := f.Pick("example.com", 1, c); i == 0 {
		t.Error("after restart unused TCP6 prefers failed A over confirmed and faster B")
	}
}
func TestAuditPhantom(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	for i := 0; i < 3; i++ {
		e := New()
		if err := e.Open(dir, "g"); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			_, a := e.Pick("example.com", 0, candidates())
			a.Response(time.Millisecond)
		}
		if i == 2 {
			v := e.Decisions(-1, 10, 10).Sites[0]
			for b := 1; b < 4; b++ {
				if v.Buckets[b].Present {
					t.Errorf("phantom bucket %d confirmed=%v", b, v.Buckets[b].Confirmed)
				}
			}
		}
		if err := e.Save(); err != nil {
			t.Fatal(err)
		}
		e.Close()
	}
}
func TestAuditOldSpeed(t *testing.T) {
	e, _ := clockEngine()
	const h = "video.youtube.com"
	for range 3 {
		measure(t, e, h, 0, 100*time.Millisecond, 0)
	}
	for range 3 {
		measure(t, e, h, 0, time.Second, 0)
	}
	measure(t, e, h, 0, 150*time.Millisecond, 1)
	i, old := e.Pick(h, 0, candidates())
	if i != 1 {
		t.Fatal("precondition")
	}
	old.Response(100 * time.Millisecond)
	_, c := e.Pick("google.com", 0, []Candidate{{ID: "c", Index: 2}})
	c.Response(time.Millisecond)
	s := e.sites[c.site]
	if s.selected(0) != c.node || old.site != c.site || old.seq == c.seq {
		t.Fatal("precondition")
	}
	old.Transfer(150 * time.Millisecond)
	if s.selected(0) != c.node {
		t.Error("late YouTube B overwrote newer confirmed Google C")
	}
}
func TestAuditWindow(t *testing.T) {
	e, n := clockEngine()
	*n = n.Add(900 * time.Millisecond)
	_, a := e.Pick("ok.example", 0, candidates())
	a.Response(time.Millisecond)
	*n = n.Add(9200 * time.Millisecond)
	for _, id := range []string{"a", "b", "c"} {
		_, x := e.Pick(id+".com", 0, []Candidate{{ID: id}})
		x.Failure()
	}
	if e.frozen[0] {
		t.Error("froze with 3 failures and 1 success in 9.2s (75%)")
	}
}
func TestAuditPeerFreeze(t *testing.T) {
	e, _ := clockEngine()
	for i, id := range []string{"a", "b", "c"} {
		_, x := e.Pick(fmt.Sprintf("ip:2001:db8::%d", i+1), 1, []Candidate{{ID: id}})
		x.Silent()
	}
	if e.frozen[1] {
		t.Error("IP-only silence sufficient for whole TCP6 freeze")
	}
}
func TestAuditCancelled(t *testing.T) {
	e, _ := clockEngine()
	c := candidates()
	_, a := e.Pick("example.com", 0, c[:1])
	a.Response(time.Millisecond)
	_, old := e.Pick("example.com", 0, c[:1])
	old.Silent()
	_, b := e.Pick("example.com", 0, c[1:])
	b.Response(time.Millisecond)
	old.Response(time.Millisecond)
	if v := e.sites[old.site].Nodes[old.node].Fails[0]; v != 0 {
		t.Errorf("late success did not undo %d temporary failure", v)
	}
}
func TestAuditCooldown(t *testing.T) {
	e, n := clockEngine()
	c := candidates()[:1]
	_, a := e.Pick("good.example", 0, c)
	a.Response(time.Millisecond)
	for range 2 {
		_, x := e.Pick("good.example", 0, c)
		x.Failure()
	}
	*n = n.Add(11 * time.Second)
	if i, _ := e.Pick("good.example", 0, c); i >= 0 {
		t.Fatal("precondition missing cooldown")
	}
	for _, id := range []string{"b", "c", "d"} {
		_, x := e.Pick(id+".example", 0, []Candidate{{ID: id}})
		x.Failure()
	}
	if !e.frozen[0] {
		t.Fatal("precondition freeze")
	}
	for _, id := range []string{"one.example", "two.example"} {
		_, x := e.Pick(id, 0, c)
		x.Response(time.Millisecond)
		*n = n.Add(10 * time.Second)
	}
	if e.frozen[0] {
		t.Fatal("not recovered")
	}
	if i, _ := e.Pick("good.example", 0, c); i >= 0 {
		t.Error("existing 60s cooldown lost after independent freeze, admitted at 31s")
	}
}
func TestAuditStall(t *testing.T) {
	for _, size := range []int{512, 2048, 8192} {
		e, n := clockEngine()
		c := candidates()[:1]
		tickets := make([]*Ticket, size)
		for i := range size {
			_, tickets[i] = e.Pick("burst.example", 0, c)
		}
		for _, x := range tickets {
			x.Failure()
		}
		if len(e.pending) != size {
			t.Fatal(len(e.pending))
		}
		*n = n.Add(11 * time.Second)
		start := time.Now()
		e.Pick("other.example", 0, c)
		t.Logf("size=%d lock+selection=%v", size, time.Since(start))
	}
}
func TestAuditStale(t *testing.T) {
	e, n := clockEngine()
	c := []Candidate{{ID: "a"}}
	_, a := e.Pick("example.com", 0, c)
	a.Response(5 * time.Second)
	*n = n.Add(31 * time.Minute)
	_, b := e.Pick("example.com", 0, c)
	b.Response(10 * time.Millisecond)
	node := e.nodes[b.node]
	score := node.score(b.node, 0, e.sites[b.site], *n, 300, 1)
	if score > 100 {
		t.Errorf("fresh 10ms -> EWMA %.1fms jitter %.1fms score %.1fms", node.Real[0].Value, node.Jitter[0].Value, score)
	}
}
