package dialer

import (
	"context"
	"testing"
	"time"
)

func TestScheduledProbeReusesRecentFullCheck(t *testing.T) {
	now := time.Now()
	d := &Dialer{ctx: context.Background(), checkCh: make(chan time.Time, 1)}
	d.smartFullCheck.Store(now.Add(-29 * time.Second).UnixNano())
	d.NotifyScheduledCheck(now)
	if len(d.checkCh) != 0 {
		t.Fatal("repeated recent full check")
	}
	d.smartFullCheck.Store(now.Add(-31 * time.Second).UnixNano())
	d.NotifyScheduledCheck(now)
	if len(d.checkCh) != 1 {
		t.Fatal("stale full check not scheduled")
	}
	d.NotifyScheduledCheck(now)
	if len(d.checkCh) != 1 {
		t.Fatal("queue duplicated")
	}
}
func TestScheduledProbeRespectsRetirement(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	d := &Dialer{ctx: ctx, checkCh: make(chan time.Time, 1)}
	d.NotifyScheduledCheck(time.Now())
	if len(d.checkCh) != 0 {
		t.Fatal("retired dialer scheduled")
	}
}

func TestSmartProbePublication(t *testing.T) {
	d := newNamedTestDialer(t, "probe")
	nt := udpDataNetworkType()
	c := d.mustGetCollection(nt)
	one := DialerProbeObservationSnapshot{CheckedAt: time.Unix(123, 0), Alive: true, HasLatency: true, Latency: time.Second, Message: "ok"}
	two := DialerProbeObservationSnapshot{CheckedAt: time.Unix(456, 0), Message: "unavailable"}
	c.publishProbe(one)
	snap := d.HealthSnapshot()
	c.publishProbe(two)
	d.RestoreHealthSnapshot(snap)
	if d.SnapshotLastProbe(nt) != one {
		t.Fatal("reload lost the previous observation")
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 5000 {
			c.publishProbe(two)
			c.publishProbe(one)
		}
	}()
	for range 10000 {
		if v := d.SnapshotLastProbe(nt); v != one && v != two {
			t.Errorf("inconsistent probe fields: %+v", v)
			break
		}
	}
	<-done
}
