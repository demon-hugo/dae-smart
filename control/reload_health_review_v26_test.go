/*
 * SPDX-License-Identifier: AGPL-3.0-only
 */
package control

import (
	"context"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/daeuniverse/dae/common/consts"
	"github.com/daeuniverse/dae/component/outbound"
	"github.com/daeuniverse/dae/component/outbound/dialer"
	"github.com/daeuniverse/dae/config"
	D "github.com/daeuniverse/outbound/dialer"
	"github.com/daeuniverse/outbound/netproxy"
	"github.com/sirupsen/logrus"
)

type v26ReloadIdleDialer struct{}

func (v26ReloadIdleDialer) DialContext(context.Context, string, string) (netproxy.Conn, error) {
	return nil, io.EOF
}

func v26ReloadLogger() *logrus.Logger {
	log := logrus.New()
	log.SetOutput(io.Discard)
	return log
}

func v26ReloadOption(checkURL, checkDNS string) *dialer.GlobalOption {
	return &dialer.GlobalOption{
		Log:               v26ReloadLogger(),
		CheckInterval:     time.Minute,
		CheckTolerance:    0,
		TcpCheckOptionRaw: dialer.TcpCheckOptionRaw{Raw: []string{checkURL}},
		CheckDnsOptionRaw: dialer.CheckDnsOptionRaw{Raw: []string{checkDNS}},
	}
}

func v26ReloadDialer(t *testing.T, name, link string, option *dialer.GlobalOption) *dialer.Dialer {
	t.Helper()
	d := dialer.NewDialerContext(context.Background(), v26ReloadIdleDialer{}, option,
		dialer.InstanceOption{DisableCheck: true},
		&dialer.Property{Property: D.Property{
			Name:     name,
			Link:     link,
			Address:  "192.0.2.1:443",
			Protocol: "ss",
		}})
	t.Cleanup(func() { _ = d.Close() })
	return d
}

func v26ReloadGroup(t *testing.T, name string, ds []*dialer.Dialer, onAlive func()) *outbound.DialerGroup {
	t.Helper()
	policy, err := outbound.NewDialerSelectionPolicyFromGroupParam(&config.Group{Policy: "min"})
	if err != nil {
		t.Fatalf("policy: %v", err)
	}
	annos := make([]*dialer.Annotation, len(ds))
	for i := range annos {
		annos[i] = &dialer.Annotation{}
	}
	option := &dialer.GlobalOption{Log: v26ReloadLogger(), CheckInterval: time.Minute}
	g := outbound.NewDialerGroup(option, name, ds, annos, *policy,
		func(bool, *dialer.NetworkType, bool) {
			if onAlive != nil {
				onAlive()
			}
		})
	t.Cleanup(func() { _ = g.Close() })
	return g
}

func v26TCP4NetworkType() *dialer.NetworkType {
	return &dialer.NetworkType{
		L4Proto:   consts.L4ProtoStr_TCP,
		IpVersion: consts.IpVersionStr_4,
	}
}

func v26RestoreProbe(t *testing.T, d *dialer.Dialer, at time.Time, latency time.Duration, alive bool) {
	t.Helper()
	nt := v26TCP4NetworkType()
	snap := d.HealthSnapshot()
	idx := nt.Index()
	set := func(i int) {
		c := &snap.Collections[i]
		c.Alive = alive
		c.MovingAverage = latency
		c.Latencies = dialer.LatenciesNSnapshot{
			Latencies:     []time.Duration{latency},
			SumNLatencies: latency,
		}
		if alive {
			c.LastProbe = dialer.DialerProbeObservationSnapshot{
				CheckedAt:  at,
				Alive:      true,
				Latency:    latency,
				HasLatency: true,
				Message:    "ok",
			}
		} else {
			c.LastProbe = dialer.DialerProbeObservationSnapshot{
				CheckedAt: at,
				Alive:     false,
				Message:   "unavailable",
			}
		}
	}
	set(idx)
	if idx == dialer.IdxTcp4 {
		set(dialer.IdxDnsTcp4)
	}
	if idx == dialer.IdxTcp6 {
		set(dialer.IdxDnsTcp6)
	}
	d.RestoreHealthSnapshot(snap)
}

func TestReviewV26InheritDialerHealthMatchesStableLinkNotName(t *testing.T) {
	nt := v26TCP4NetworkType()
	oldAt := time.Now().Add(-7 * time.Minute).Truncate(time.Second)
	baseURL := "http://check.example/generate_204"
	baseDNS := "dns.example:53"

	t.Run("same name different link does not inherit", func(t *testing.T) {
		oldD := v26ReloadDialer(t, "shared-name", "ss://old-link", v26ReloadOption(baseURL, baseDNS))
		oldG := v26ReloadGroup(t, "G", []*dialer.Dialer{oldD}, nil)
		_ = oldG
		v26RestoreProbe(t, oldD, oldAt, 77*time.Millisecond, true)

		newD := v26ReloadDialer(t, "shared-name", "ss://new-link", v26ReloadOption(baseURL, baseDNS))
		newG := v26ReloadGroup(t, "G", []*dialer.Dialer{newD}, nil)
		newPlane := &ControlPlane{}
		newPlane.outbounds = []*outbound.DialerGroup{newG}
		oldPlane := &ControlPlane{}
		oldPlane.outbounds = []*outbound.DialerGroup{oldG}
		newPlane.InheritDialerHealthFrom(oldPlane)

		if got := newD.SnapshotLastProbe(nt); !got.CheckedAt.IsZero() {
			t.Fatalf("same-name replacement inherited old link probe: %+v", got)
		}
		if got := newD.MustGetLatencies10(nt).Len(); got != 0 {
			t.Fatalf("same-name replacement inherited old link latency history: %d", got)
		}
	})

	t.Run("same link reload inherits and preserves checked time", func(t *testing.T) {
		oldD := v26ReloadDialer(t, "old-name", "ss://same-link", v26ReloadOption(baseURL, baseDNS))
		oldG := v26ReloadGroup(t, "G", []*dialer.Dialer{oldD}, nil)
		v26RestoreProbe(t, oldD, oldAt, 77*time.Millisecond, true)

		newD := v26ReloadDialer(t, "renamed-node", "ss://same-link", v26ReloadOption(baseURL, baseDNS))
		newG := v26ReloadGroup(t, "G", []*dialer.Dialer{newD}, nil)
		newPlane := &ControlPlane{}
		newPlane.outbounds = []*outbound.DialerGroup{newG}
		oldPlane := &ControlPlane{}
		oldPlane.outbounds = []*outbound.DialerGroup{oldG}
		newPlane.InheritDialerHealthFrom(oldPlane)

		got := newD.SnapshotLastProbe(nt)
		if !got.CheckedAt.Equal(oldAt) {
			t.Fatalf("inherited probe checked time = %v, want %v", got.CheckedAt, oldAt)
		}
		if !got.Alive || !got.HasLatency || got.Latency != 77*time.Millisecond {
			t.Fatalf("inherited probe = %+v", got)
		}
		if n := newD.MustGetLatencies10(nt).Len(); n != 1 {
			t.Fatalf("inherited latency history length = %d, want 1", n)
		}
	})

	t.Run("same link different probe target does not inherit", func(t *testing.T) {
		oldD := v26ReloadDialer(t, "node", "ss://same-link", v26ReloadOption(baseURL, baseDNS))
		oldG := v26ReloadGroup(t, "G", []*dialer.Dialer{oldD}, nil)
		v26RestoreProbe(t, oldD, oldAt, 77*time.Millisecond, true)

		newD := v26ReloadDialer(t, "node", "ss://same-link", v26ReloadOption(baseURL+"?target=b", baseDNS))
		newG := v26ReloadGroup(t, "G", []*dialer.Dialer{newD}, nil)
		newPlane := &ControlPlane{}
		newPlane.outbounds = []*outbound.DialerGroup{newG}
		oldPlane := &ControlPlane{}
		oldPlane.outbounds = []*outbound.DialerGroup{oldG}
		newPlane.InheritDialerHealthFrom(oldPlane)

		if got := newD.SnapshotLastProbe(nt); !got.CheckedAt.IsZero() {
			t.Fatalf("different probe target inherited probe: %+v", got)
		}
	})

	t.Run("clone inherits only with matching probe config", func(t *testing.T) {
		option := v26ReloadOption(baseURL, baseDNS)
		oldD := v26ReloadDialer(t, "node", "ss://same-link", option)
		oldG := v26ReloadGroup(t, "G", []*dialer.Dialer{oldD}, nil)
		v26RestoreProbe(t, oldD, oldAt, 77*time.Millisecond, true)

		sameClone := oldD.CloneWithGlobalOptionContext(context.Background(), option)
		t.Cleanup(func() { _ = sameClone.Close() })
		sameGroup := v26ReloadGroup(t, "G", []*dialer.Dialer{sameClone}, nil)
		samePlane := &ControlPlane{}
		samePlane.outbounds = []*outbound.DialerGroup{sameGroup}
		oldPlane := &ControlPlane{}
		oldPlane.outbounds = []*outbound.DialerGroup{oldG}
		samePlane.InheritDialerHealthFrom(oldPlane)
		if got := sameClone.SnapshotLastProbe(nt); !got.CheckedAt.Equal(oldAt) {
			t.Fatalf("same-config clone did not inherit original probe time: %+v", got)
		}

		overrideClone := oldD.CloneWithGlobalOptionContext(context.Background(), v26ReloadOption(baseURL+"?override=1", baseDNS))
		t.Cleanup(func() { _ = overrideClone.Close() })
		overrideGroup := v26ReloadGroup(t, "G", []*dialer.Dialer{overrideClone}, nil)
		overridePlane := &ControlPlane{}
		overridePlane.outbounds = []*outbound.DialerGroup{overrideGroup}
		overridePlane.InheritDialerHealthFrom(oldPlane)
		if got := overrideClone.SnapshotLastProbe(nt); !got.CheckedAt.IsZero() {
			t.Fatalf("override clone inherited wrong probe: %+v", got)
		}
	})
}

func TestReviewV26InheritDialerHealthIsolatesOldGenerationCallbacks(t *testing.T) {
	nt := v26TCP4NetworkType()
	oldAt := time.Now().Add(-3 * time.Minute).Truncate(time.Second)
	option := v26ReloadOption("http://check.example/generate_204", "dns.example:53")

	var oldGroupCalls, newGroupCalls atomic.Int32
	var oldDialerCalls, newDialerCalls atomic.Int32

	oldD := v26ReloadDialer(t, "node", "ss://same-link", option)
	oldD.RegisterAliveTransitionCallback(func(*dialer.NetworkType, bool) { oldDialerCalls.Add(1) })
	oldG := v26ReloadGroup(t, "G", []*dialer.Dialer{oldD}, func() { oldGroupCalls.Add(1) })
	v26RestoreProbe(t, oldD, oldAt, 50*time.Millisecond, false)
	oldGroupCalls.Store(0)
	oldDialerCalls.Store(0)

	newD := v26ReloadDialer(t, "node", "ss://same-link", option)
	newD.RegisterAliveTransitionCallback(func(*dialer.NetworkType, bool) { newDialerCalls.Add(1) })
	newG := v26ReloadGroup(t, "G", []*dialer.Dialer{newD}, func() { newGroupCalls.Add(1) })
	newGroupCalls.Store(0)
	newDialerCalls.Store(0)

	newPlane := &ControlPlane{}
	newPlane.outbounds = []*outbound.DialerGroup{newG}
	oldPlane := &ControlPlane{}
	oldPlane.outbounds = []*outbound.DialerGroup{oldG}
	newPlane.InheritDialerHealthFrom(oldPlane)

	if got := oldGroupCalls.Load(); got != 0 {
		t.Fatalf("old group callback fired %d times during inheritance", got)
	}
	if got := oldDialerCalls.Load(); got != 0 {
		t.Fatalf("old dialer callback fired %d times during inheritance", got)
	}
	if newGroupCalls.Load() == 0 && newDialerCalls.Load() == 0 {
		t.Fatal("replacement generation was not notified of its restored health")
	}

	before := newD.HealthSnapshot().Collections[dialer.IdxTcp4]
	oldD.MarkAliveForReloadFallback(nt)
	after := newD.HealthSnapshot().Collections[dialer.IdxTcp4]
	if after.Alive != before.Alive || !after.LastProbe.CheckedAt.Equal(before.LastProbe.CheckedAt) {
		t.Fatalf("old generation mutation leaked into replacement: before=%+v after=%+v", before, after)
	}
	if oldGroupCalls.Load() == 0 && oldDialerCalls.Load() == 0 {
		t.Fatal("precondition: old generation callbacks did not observe old generation mutation")
	}
}
