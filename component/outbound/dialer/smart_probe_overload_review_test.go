/*
 * SPDX-License-Identifier: AGPL-3.0-only
 */
package dialer

import (
	"sync"
	"testing"
	"time"

	"github.com/daeuniverse/dae/common/consts"
	"github.com/panjf2000/ants/v2"
)

// v26ReplaceProbePool installs an isolated fixed-capacity nonblocking pool.
// PreAlloc makes registerConnectivityCheckDialer's Tune call a no-op, so the
// test can deterministically keep the single worker occupied.
func v26ReplaceProbePool(t *testing.T) *ants.Pool {
	t.Helper()
	pool, err := ants.NewPool(1, ants.WithNonblocking(true), ants.WithPreAlloc(true))
	if err != nil {
		t.Fatalf("new probe pool: %v", err)
	}
	poolMu.Lock()
	oldPool := connectivityCheckPool
	oldActive := poolActiveCount
	connectivityCheckPool = pool
	poolActiveCount = 0
	poolMu.Unlock()
	t.Cleanup(func() {
		pool.Release()
		poolMu.Lock()
		connectivityCheckPool = oldPool
		poolActiveCount = oldActive
		poolMu.Unlock()
	})
	return pool
}

func v26OverloadDialer(t *testing.T) (*Dialer, *NetworkType) {
	t.Helper()
	d := newNamedTestDialer(t, "overload-node")
	d.GlobalOption.CheckInterval = time.Hour
	d.GlobalOption.TcpCheckOptionRaw.Raw = []string{"http://127.0.0.1:1/204"}
	d.GlobalOption.CheckDnsOptionRaw.Raw = nil
	typ := &NetworkType{L4Proto: consts.L4ProtoStr_TCP, IpVersion: consts.IpVersionStr_4}
	set := NewAliveDialerSet(d.Log, "overload", typ, 0, consts.DialerSelectionPolicy_Smart,
		[]*Dialer{d}, []*Annotation{{}}, func(bool) {}, true)
	d.RegisterAliveDialerSet(set)
	t.Cleanup(func() { d.UnregisterAliveDialerSet(set) })
	t.Cleanup(func() {
		_ = d.Close()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			poolMu.Lock()
			active := poolActiveCount
			poolMu.Unlock()
			if active == 0 {
				return
			}
			time.Sleep(2 * time.Millisecond)
		}
	})
	return d, typ
}

func v26WaitPoolActive(t *testing.T, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		poolMu.Lock()
		active := poolActiveCount
		pool := connectivityCheckPool
		poolMu.Unlock()
		if active == want && pool != nil {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("connectivity check pool active count != %d", want)
}

func v26OccupyPool(t *testing.T, pool *ants.Pool) func() {
	t.Helper()
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	if err := pool.Submit(func() {
		started <- struct{}{}
		<-release
	}); err != nil {
		t.Fatalf("occupy worker pool: %v", err)
	}
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("blocking pool task did not start")
	}
	t.Cleanup(unblock)
	return unblock
}

func TestReviewV26ScheduledProbeOverloadDoesNotMarkAttempt(t *testing.T) {
	pool := v26ReplaceProbePool(t)
	d, _ := v26OverloadDialer(t)
	d.ActivateScheduledCheck()
	v26WaitPoolActive(t, 1)
	v26OccupyPool(t, pool)

	d.NotifyScheduledCheck(time.Now())
	deadline := time.Now().Add(2 * time.Second)
	for d.smartCheckPending.Load() && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond)
	if got := d.smartFullCheck.Load(); got != 0 {
		t.Fatalf("overloaded (unsubmitted) scheduled probe advanced smartFullCheck=%d", got)
	}
}

func TestReviewV26ScheduledProbeOverloadReportsNotAttempted(t *testing.T) {
	pool := v26ReplaceProbePool(t)
	d, _ := v26OverloadDialer(t)
	d.ActivateScheduledCheck()
	v26WaitPoolActive(t, 1)
	v26OccupyPool(t, pool)

	report := make(chan bool, 1)
	d.NotifyScheduledCheckWithReport(time.Now(), func(attempted bool) { report <- attempted })
	select {
	case attempted := <-report:
		if attempted {
			t.Fatal("overloaded scheduled probe reported attempted")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("overloaded scheduled probe did not report an outcome")
	}
	if got := d.smartFullCheck.Load(); got != 0 {
		t.Fatalf("overloaded scheduled probe set smartFullCheck=%d", got)
	}
}

func TestReviewV26ScheduledProbeFailureStillCountsAsAttempt(t *testing.T) {
	_ = v26ReplaceProbePool(t)
	d, typ := v26OverloadDialer(t)
	d.ActivateScheduledCheck()
	v26WaitPoolActive(t, 1)

	report := make(chan bool, 1)
	d.NotifyScheduledCheckWithReport(time.Now(), func(attempted bool) { report <- attempted })
	select {
	case attempted := <-report:
		if !attempted {
			t.Fatal("executed failing scheduled probe reported not attempted")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("executed scheduled probe did not report an outcome")
	}
	deadline := time.Now().Add(3 * time.Second)
	for d.smartFullCheck.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	if d.smartFullCheck.Load() == 0 {
		t.Fatal("executed failing scheduled probe did not count as attempted")
	}
	for d.MustGetAlive(typ) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if d.MustGetAlive(typ) {
		t.Fatal("precondition: failing probe did not execute and mark the dialer unavailable")
	}
}
