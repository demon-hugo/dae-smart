package smart

import (
	"fmt"
	"testing"
	"time"
)

func TestReauditManualOverrideCancelsSpeedResidual(t *testing.T) {
	e, _ := clockEngine()
	const host = "video.youtube.com"
	for range 3 {
		measure(t, e, host, 0, 100*time.Millisecond, 0)
	}
	for range 3 {
		measure(t, e, host, 0, time.Second, 0)
	}
	if e.Stats()["speed_suspected"] != 1 {
		t.Fatal("precondition: speed trial not suspected")
	}
	_, key, _ := e.siteIDs(host, 0)
	st := e.speeds[key]
	if st == nil || st.verifyUntil.IsZero() {
		t.Fatal("precondition: verification window missing")
	}
	e.CancelSpeed(host, 0)
	if !st.verifyUntil.IsZero() || !st.preferUntil.IsZero() || st.alternate != "" || st.settled {
		t.Fatalf("speed trial survived manual override: %+v", st)
	}
	if idx, _ := e.Pick(host, 0, candidates()); idx != 0 {
		t.Fatalf("residual speed trial selected %d after override cleared", idx)
	}
}

func TestReauditLateSilentSuccessKeepsOtherFailures(t *testing.T) {
	e, _ := clockEngine()
	c := candidates()[:1]
	_, first := e.Pick("example.com", 0, c)
	first.Response(time.Millisecond)
	_, prior := e.Pick("example.com", 0, c)
	prior.Failure()
	_, silent := e.Pick("example.com", 0, c)
	silent.Silent()
	if got := e.sites[silent.site].Nodes[silent.node].Fails[0]; got != 2 {
		t.Fatalf("precondition: failures=%d", got)
	}
	_, replacement := e.Pick("example.com", 0, candidates()[1:])
	replacement.Response(time.Millisecond)
	silent.Response(time.Millisecond)
	if got := e.sites[silent.site].Nodes[silent.node].Fails[0]; got != 1 {
		t.Fatalf("late success cleared other failures: got %d want 1", got)
	}
	if got := e.Stats()["silent_revoked_tcp4"]; got != 1 {
		t.Fatalf("silent_revoked_tcp4=%d want 1", got)
	}
}

func TestReauditPeerFreezeNamedSilenceStillFreezes(t *testing.T) {
	e, _ := clockEngine()
	for _, id := range []string{"a", "b", "c"} {
		_, tk := e.Pick(id+".example", 1, []Candidate{{ID: id}})
		tk.Silent()
	}
	if !e.frozen[1] {
		t.Fatal("cross-site named silence must preserve outage freeze")
	}
}

func TestReauditOldSpeedStaleValidationNoEvent(t *testing.T) {
	e, _ := clockEngine()
	const host = "video.youtube.com"
	for range 3 {
		measure(t, e, host, 0, 100*time.Millisecond, 0)
	}
	for range 3 {
		measure(t, e, host, 0, time.Second, 0)
	}
	measure(t, e, host, 0, 150*time.Millisecond, 1)
	_, old := e.Pick(host, 0, candidates())
	old.Response(100 * time.Millisecond)
	_, c := e.Pick("google.com", 0, []Candidate{{ID: "c", Index: 2}})
	c.Response(time.Millisecond)
	eventsBefore := len(e.Decisions(-1, 10, 10).Events)
	site := e.sites[c.site]
	old.Transfer(150 * time.Millisecond)
	if site.selected(0) != c.node {
		t.Fatal("stale speed validation rewrote site preference")
	}
	if got := len(e.Decisions(-1, 10, 10).Events); got != eventsBefore {
		t.Fatalf("stale speed validation added events: %d -> %d", eventsBefore, got)
	}
}

func TestReauditPeerFreezeHardFailuresStillFreeze(t *testing.T) {
	e, _ := clockEngine()
	for i, id := range []string{"a", "b", "c"} {
		_, tk := e.Pick(fmt.Sprintf("ip:2001:db8::%d", i+1), 1, []Candidate{{ID: id}})
		tk.Failure()
	}
	if !e.frozen[1] {
		t.Fatal("cross-site hard failures must still freeze the bucket")
	}
}

func TestReauditDiagnosticCounters(t *testing.T) {
	e, _ := clockEngine()
	c := candidates()[:1]
	_, first := e.Pick("example.com", 0, c)
	first.Response(time.Millisecond)
	_, stale := e.Pick("example.com", 0, c)
	_, switched := e.Pick("example.com", 0, candidates()[1:])
	switched.Response(time.Millisecond)
	stale.Failure()
	stats := e.Stats()
	if stats["failure_observed_tcp4"] != 1 || stats["failure_adopted_tcp4"] != 0 || stats["failure_samples"] != 1 {
		t.Fatalf("observed/adopted mismatch: %v", stats)
	}

	f, _ := clockEngine()
	for _, id := range []string{"a", "b", "c"} {
		_, tk := f.Pick(id+".example", 0, []Candidate{{ID: id}})
		tk.Failure()
	}
	if !f.frozen[0] {
		t.Fatal("precondition: no freeze")
	}
	fs := f.Stats()
	if fs["failure_adopted_tcp4"] != 3 || fs["failure_observed_tcp4"] != 3 {
		t.Fatalf("adopted/observed counts: %v", fs)
	}
	if fs["freeze_events_tcp4"] == 0 || fs["freeze_evidence_windows_tcp4"] != 1 || fs["freeze_evidence_hard_tcp4"] != 3 || fs["freeze_evidence_nodes_tcp4"] != 3 || fs["freeze_evidence_sites_tcp4"] != 3 {
		t.Fatalf("freeze evidence composition: %v", fs)
	}
}
