// SPDX-License-Identifier: AGPL-3.0-only

package outbound

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/daeuniverse/dae/component/outbound/dialer"
	"github.com/daeuniverse/dae/component/outbound/smart"
	"github.com/stretchr/testify/require"
)

func TestReview28ReloadGenerationIsolation(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	a := smartFixture(t, "^A:0.1", "", "A", "B")
	defer a.ShareSmartState(dir)()
	pick := func(i int) *smart.Ticket {
		d, _, _, x, err := a.SelectSmart("video.youtube.com", TestNetworkType, true, nil)
		require.NoError(t, err)
		require.Same(t, a.Dialers[i], d)
		x.Response(100 * time.Millisecond)
		return x
	}
	for range 3 {
		pick(0).Transfer(100 * time.Millisecond)
	}
	for range 3 {
		pick(0).Transfer(time.Second)
	}
	pick(1).Transfer(150 * time.Millisecond)
	late := pick(1)
	b := smartFixture(t, "^A:0.1", "^B$", "A", "B")
	defer b.ShareSmartState(dir)()
	b.ResetSmartDecisions()
	late.Transfer(150 * time.Millisecond)
	snap, err := b.SmartDecisions(0, 10, 10)
	require.NoError(t, err)
	require.Empty(t, snap.Events)
	require.Zero(t, b.SmartStats()["speed_degraded"])
}

func TestReview28BorrowedFamilySelectionIsReadOnly(t *testing.T) {
	g := smartFixture(t, "", "", "A", "B")
	nt4 := TestNetworkType
	nt6 := TestTcp6NetworkType
	for _, nt := range []*dialer.NetworkType{nt4, nt6} {
		g.RecordSmartProbe(0, nt, 100*time.Millisecond)
		g.RecordSmartProbe(1, nt, 200*time.Millisecond)
	}
	// Confirm A in both families first.
	for _, nt := range []*dialer.NetworkType{nt4, nt6} {
		d, _, _, tk, err := g.SelectSmart("example.com", nt, true, nil)
		require.NoError(t, err)
		require.Same(t, g.Dialers[0], d)
		require.NotNil(t, tk)
		tk.Response(100 * time.Millisecond)
	}
	// B is only available as an IPv6 backup.
	g.Dialers[1].ReportUnavailableForced(nt4, errors.New("tcp4 unavailable"))
	require.True(t, g.Dialers[1].MustGetAlive(nt6))

	d, _, _, tk, err := g.SelectSmartExcludingContext(context.Background(), "example.com", nt4, false, []*dialer.Dialer{g.Dialers[0]})
	require.NoError(t, err)
	require.Same(t, g.Dialers[1], d)
	require.NotNil(t, tk)

	// Borrowing IPv6 health for the IPv4 retry must not replace the healthy
	// IPv6 confirmation of A.
	d, _, _, tk, err = g.SelectSmart("example.com", nt6, true, nil)
	require.NoError(t, err)
	require.Same(t, g.Dialers[0], d)
	require.NotNil(t, tk)
}
