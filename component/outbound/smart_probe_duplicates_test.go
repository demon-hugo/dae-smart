// SPDX-License-Identifier: AGPL-3.0-only

package outbound

import (
	"testing"
	"time"

	"github.com/daeuniverse/dae/component/outbound/dialer"
	"github.com/daeuniverse/dae/config"
	"github.com/stretchr/testify/require"
)

func TestSmartDuplicateProbeAdmission(t *testing.T) {
	const link = "ss://same"
	const url = "http://check.example/generate_204"
	first := v26SmartImportDialer(t, "first", link, url)
	alias := v26SmartImportDialer(t, "alias", link, url)
	g := v26SmartImportGroup(t, first, alias)
	nt := TestNetworkType
	d, _, _, ticket, err := g.SelectSmart("youtube.com", nt, true, nil)
	require.NoError(t, err)
	require.Same(t, first, d)
	ticket.Response(100 * time.Millisecond)
	first.ReportUnavailableForced(nt, nil)
	require.True(t, alias.MustGetAlive(nt), "only the representative was probed")

	// Neither a cached lease, a cold site nor a preview may escape the
	// representative's failure through an unprobed duplicate.
	for _, domain := range []string{"youtube.com", "example.com"} {
		_, _, _, _, err = g.SelectSmart(domain, nt, true, nil)
		require.ErrorIs(t, err, ErrNoAliveDialer)
	}
	_, _, err = g.Select(nt, true)
	require.ErrorIs(t, err, ErrNoAliveDialer)
	_, err = g.SetOverrideBoth(1)
	require.NoError(t, err)
	d, _, _, _, err = g.SelectSmart("youtube.com", nt, true, nil)
	require.NoError(t, err)
	require.Same(t, alias, d)
	_, err = g.ClearOverrideBoth()
	require.NoError(t, err)
	first.MarkAliveForReloadFallback(nt)
	d, _, _, _, err = g.SelectSmart("youtube.com", nt, true, nil)
	require.NoError(t, err)
	require.Same(t, first, d)
}

func TestSmartDuplicateProbeKeepsDistinctTargets(t *testing.T) {
	first := v26SmartImportDialer(t, "first", "ss://same", "http://a.example/")
	other := v26SmartImportDialer(t, "other", "ss://same", "http://b.example/")
	g := v26SmartImportGroup(t, first, other)
	first.ReportUnavailableForced(TestNetworkType, nil)
	d, _, _, _, err := g.SelectSmart("youtube.com", TestNetworkType, true, nil)
	require.NoError(t, err)
	require.Same(t, other, d)
}

func TestSmartDuplicateProbePriority(t *testing.T) {
	const link = "ss://same"
	const url = "http://check.example/"
	ds := []*dialer.Dialer{
		v26SmartImportDialer(t, "disabled", link, url),
		v26SmartImportDialer(t, "first", link, url),
		v26SmartImportDialer(t, "preferred", link, url),
	}
	policy, err := NewDialerSelectionPolicyFromGroupParam(&config.Group{
		Policy: "smart", SmartDisabled: "^disabled$", SmartPriority: "^disabled$:0.01;^preferred$:0.1",
	})
	require.NoError(t, err)
	g := NewDialerGroup(ds[0].GlobalOption, "duplicate", ds, newEmptyAnnotations(len(ds)), *policy,
		func(bool, *dialer.NetworkType, bool) {})
	t.Cleanup(func() { _ = g.Close() })
	d, _, _, ticket, err := g.SelectSmart("youtube.com", TestNetworkType, true, nil)
	require.NoError(t, err)
	require.Same(t, ds[2], d)
	ticket.Response(100 * time.Millisecond)
	snap, err := g.SmartDecisions(0, 10, 10)
	require.NoError(t, err)
	require.Len(t, snap.Sites, 1)
	require.Equal(t, 2, snap.Sites[0].Buckets[0].Member)
	ds[2].ReportUnavailableForced(TestNetworkType, nil)
	_, _, _, _, err = g.SelectSmart("youtube.com", TestNetworkType, true, nil)
	require.ErrorIs(t, err, ErrNoAliveDialer)
}
