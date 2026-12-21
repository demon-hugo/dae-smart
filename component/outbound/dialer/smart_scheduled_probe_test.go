/*
 * SPDX-License-Identifier: AGPL-3.0-only
 */

package dialer

import (
	"context"
	"testing"
	"time"
)

// Smart-scheduled members get full rounds only from the group scheduler.
// A generic NotifyCheck (for example the network-ready fan-out) must not wake
// their worker and bypass the 6+6 batch.
func TestSmartScheduledDialerIgnoresGenericNotifyCheck(t *testing.T) {
	d := &Dialer{ctx: context.Background(), checkCh: make(chan time.Time, 1)}
	d.smartScheduled.Store(true)
	d.NotifyCheck()
	if len(d.checkCh) != 0 {
		t.Fatal("generic NotifyCheck queued a full check for a smart-scheduled dialer")
	}
}

func TestSmartScheduledDialerSchedulerStillRequestsFullCheck(t *testing.T) {
	d := &Dialer{ctx: context.Background(), checkCh: make(chan time.Time, 1)}
	d.smartScheduled.Store(true)
	now := time.Now()
	d.NotifyScheduledCheck(now)
	if len(d.checkCh) != 1 {
		t.Fatalf("scheduled full check queued %d, want 1", len(d.checkCh))
	}
	<-d.checkCh
	d.NotifyCheck()
	if len(d.checkCh) != 0 {
		t.Fatal("generic NotifyCheck queued a full check after the scheduled one was drained")
	}
}

func TestOrdinaryDialerStillAcceptsNotifyCheck(t *testing.T) {
	d := &Dialer{ctx: context.Background(), checkCh: make(chan time.Time, 1)}
	d.NotifyCheck()
	if len(d.checkCh) != 1 {
		t.Fatalf("ordinary dialer NotifyCheck queued %d, want 1", len(d.checkCh))
	}
}

func TestSmartScheduledFullCheckGate(t *testing.T) {
	d := &Dialer{ctx: context.Background()}
	d.smartScheduled.Store(true)
	if d.allowFullCheck() {
		t.Fatal("generic or stale notification allowed a full check for a smart-scheduled dialer")
	}
	d.smartCheckPending.Store(true)
	if !d.allowFullCheck() {
		t.Fatal("scheduler-authorized full check was rejected")
	}
	if d.smartCheckPending.Load() {
		t.Fatal("full check authorization was not consumed")
	}
	d.smartScheduled.Store(false)
	if !d.allowFullCheck() {
		t.Fatal("ordinary dialer full check was rejected")
	}
}
