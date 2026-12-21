/*
 * SPDX-License-Identifier: AGPL-3.0-only
 */
package outbound

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/daeuniverse/dae/common/consts"
	"github.com/daeuniverse/dae/component/outbound/dialer"
	"github.com/daeuniverse/dae/config"
	D "github.com/daeuniverse/outbound/dialer"
	"github.com/stretchr/testify/require"
)

func v26SmartImportDialer(t *testing.T, name, link, checkURL string) *dialer.Dialer {
	t.Helper()
	option := &dialer.GlobalOption{
		Log:           log,
		CheckInterval: time.Minute,
		TcpCheckOptionRaw: dialer.TcpCheckOptionRaw{
			Raw: []string{checkURL},
		},
		CheckDnsOptionRaw: dialer.CheckDnsOptionRaw{
			Raw: []string{"dns.example:53"},
		},
	}
	d := dialer.NewDialerContext(context.Background(), noopTestDialer{}, option,
		dialer.InstanceOption{DisableCheck: true},
		&dialer.Property{Property: D.Property{
			Name:     name,
			Link:     link,
			Address:  "192.0.2.10:443",
			Protocol: "ss",
		}})
	t.Cleanup(func() { _ = d.Close() })
	return d
}

func v26SmartImportGroup(t *testing.T, ds ...*dialer.Dialer) *DialerGroup {
	t.Helper()
	policy, err := NewDialerSelectionPolicyFromGroupParam(&config.Group{Policy: "smart"})
	require.NoError(t, err)
	option := &dialer.GlobalOption{Log: log, CheckInterval: time.Minute}
	g := NewDialerGroup(option, "smart-import-review", ds, newEmptyAnnotations(len(ds)), *policy,
		func(bool, *dialer.NetworkType, bool) {})
	t.Cleanup(func() { _ = g.Close() })
	return g
}

func v26RestoreTCP4Probe(t *testing.T, d *dialer.Dialer, checkedAt time.Time, latency time.Duration) {
	t.Helper()
	snap := d.HealthSnapshot()
	set := func(i int) {
		c := &snap.Collections[i]
		c.Alive = true
		c.MovingAverage = latency
		c.Latencies = dialer.LatenciesNSnapshot{Latencies: []time.Duration{latency}, SumNLatencies: latency}
		c.LastProbe = dialer.DialerProbeObservationSnapshot{
			CheckedAt:  checkedAt,
			Alive:      true,
			Latency:    latency,
			HasLatency: true,
			Message:    "ok",
		}
	}
	set(dialer.IdxTcp4)
	set(dialer.IdxDnsTcp4)
	d.RestoreHealthSnapshot(snap)
}

func TestReviewV26SmartProbeImportDoesNotRefreshReloadedSample(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.Chmod(dir, 0700))
	const link = "ss://stable-import-link"
	const checkURL = "http://check.example/generate_204"
	oldAt := time.Now().Add(-10 * time.Minute).Truncate(time.Second)
	nt := &dialer.NetworkType{L4Proto: consts.L4ProtoStr_TCP, IpVersion: consts.IpVersionStr_4}

	oldD := v26SmartImportDialer(t, "node-old", link, checkURL)
	oldG := v26SmartImportGroup(t, oldD)
	release := oldG.ShareSmartState(dir)
	t.Cleanup(func() { _ = release() })
	v26RestoreTCP4Probe(t, oldD, oldAt, 80*time.Millisecond)

	_, _, _, oldTicket, err := oldG.SelectSmart("youtube.com", nt, true, nil)
	require.NoError(t, err)
	if oldTicket != nil {
		oldTicket.Response(80 * time.Millisecond)
	}
	require.EqualValues(t, 1, oldG.SmartStats()["probe_samples"], "old generation should import its health probe once")

	newD := v26SmartImportDialer(t, "node-renamed", link, checkURL)
	newG := v26SmartImportGroup(t, newD)
	releaseNew := newG.ShareSmartState(dir)
	t.Cleanup(func() { _ = releaseNew() })
	newD.RestoreHealthSnapshot(oldD.ReloadHealthSnapshot())

	restored := newD.SnapshotLastProbe(nt)
	require.True(t, restored.CheckedAt.Equal(oldAt), "reload must preserve original CheckedAt, got %v want %v", restored.CheckedAt, oldAt)

	_, _, _, newTicket, err := newG.SelectSmart("google.com", nt, true, nil)
	require.NoError(t, err)
	if newTicket != nil {
		newTicket.Response(80 * time.Millisecond)
	}
	require.EqualValues(t, 1, newG.SmartStats()["probe_samples"],
		"same link reload re-imported the restored probe and refreshed its sample time")

	newAt := time.Now().Truncate(time.Second)
	v26RestoreTCP4Probe(t, newD, newAt, 60*time.Millisecond)
	_, _, _, freshTicket, err := newG.SelectSmart("cloudflare.com", nt, true, nil)
	require.NoError(t, err)
	if freshTicket != nil {
		freshTicket.Response(60 * time.Millisecond)
	}
	require.EqualValues(t, 2, newG.SmartStats()["probe_samples"],
		"a genuinely newer probe after reload must still be imported")
}
