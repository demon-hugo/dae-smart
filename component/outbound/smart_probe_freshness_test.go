// SPDX-License-Identifier: AGPL-3.0-only
package outbound

import (
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSmartOldProbeCannotOverwriteManualResult(t *testing.T) {
	a := v26SmartImportDialer(t, "a", "ss://a", "https://x.example/")
	b := v26SmartImportDialer(t, "b", "ss://b", "https://x.example/")
	g := v26SmartImportGroup(t, a, b)
	nt := TestNetworkType
	g.RecordSmartProbe(0, nt, time.Second)
	g.RecordSmartProbe(1, nt, 800*time.Millisecond)
	v26RestoreTCP4Probe(t, a, time.Now().Add(-time.Minute), 10*time.Millisecond)
	d, _, _, _, err := g.SelectSmart("youtube.com", nt, true, nil)
	require.NoError(t, err)
	require.Same(t, b, d)
	require.EqualValues(t, 2, g.SmartStats()["probe_samples"])
}

func TestSmartChangedCheckURLDoesNotBorrowOldProbe(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.Chmod(dir, 0700))
	const link = "ss://a"
	old := v26SmartImportGroup(t, v26SmartImportDialer(t, "old", link, "https://old.example/"))
	releaseOld := old.ShareSmartState(dir)
	t.Cleanup(func() { require.NoError(t, releaseOld()) })
	nt := TestNetworkType
	old.RecordSmartProbe(0, nt, 5*time.Millisecond)
	a := v26SmartImportDialer(t, "a", link, "https://new.example/")
	b := v26SmartImportDialer(t, "b", "ss://b", "https://new.example/")
	g := v26SmartImportGroup(t, a, b)
	release := g.ShareSmartState(dir)
	t.Cleanup(func() { require.NoError(t, release()) })
	g.RecordSmartProbe(1, nt, 100*time.Millisecond)
	d, _, err := g.Select(nt, true)
	require.NoError(t, err)
	require.Same(t, b, d, "stale URL biased the preview")
	v26RestoreTCP4Probe(t, a, time.Now().Add(-time.Second), time.Second)
	d, _, _, _, err = g.SelectSmart("youtube.com", nt, true, nil)
	require.NoError(t, err)
	require.Same(t, b, d, "new EWMA mixed with old URL")
	old.RecordSmartProbe(0, nt, 5*time.Millisecond)
	d, _, err = g.Select(nt, true)
	require.NoError(t, err)
	require.Same(t, b, d, "old generation overwrote new probe")
}
