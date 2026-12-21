// SPDX-License-Identifier: AGPL-3.0-only

package outbound

import (
	"testing"
	"time"

	"github.com/daeuniverse/dae/common/consts"
	"github.com/daeuniverse/dae/component/outbound/dialer"
	"github.com/daeuniverse/dae/config"
	"github.com/stretchr/testify/require"
)

func TestSmartDecisionsMappingAndEvents(t *testing.T) {
	g := smartFixture(t, "^A:0.1", "", "A", "B")
	nt := &dialer.NetworkType{L4Proto: consts.L4ProtoStr_TCP, IpVersion: consts.IpVersionStr_4}
	d, _, _, ticket, err := g.SelectSmart("www.example.com", nt, true, nil)
	require.NoError(t, err)
	ticket.Response(80 * time.Millisecond)
	first := -1
	for i, candidate := range g.Dialers {
		if candidate == d {
			first = i
		}
	}
	require.GreaterOrEqual(t, first, 0)

	snap, err := g.SmartDecisions(-1, 10, 10)
	require.NoError(t, err)
	require.Len(t, snap.Sites, 1)
	site := snap.Sites[0]
	require.Equal(t, "example.com", site.Label)
	require.NotEmpty(t, site.SiteID)
	require.True(t, site.Buckets[0].Present)
	require.Equal(t, first, site.Buckets[0].Member)
	require.Equal(t, uint64(1), site.Buckets[0].Samples)
	require.Greater(t, site.Buckets[0].AverageMs, 0.0)
	require.True(t, site.Buckets[0].Confirmed)
	require.Equal(t, -1, site.Buckets[1].Member)
	require.Empty(t, snap.Events)

	// A retry with the preferred member excluded produces a failure event
	// whose hashed node identities map back to member indices.
	d2, _, _, ticket2, err := g.SelectSmart("www.example.com", nt, true, g.Dialers[first])
	require.NoError(t, err)
	require.NotEqual(t, d, d2)
	ticket2.Response(50 * time.Millisecond)
	snap, err = g.SmartDecisions(-1, 10, 10)
	require.NoError(t, err)
	require.Len(t, snap.Events, 1)
	event := snap.Events[0]
	require.Equal(t, "connection_failure", event.Reason)
	require.Equal(t, first, event.From)
	require.NotEqual(t, first, event.To)
	require.GreaterOrEqual(t, event.To, 0)
	require.Equal(t, site.SiteID, event.SiteID)
	require.Equal(t, "example.com", event.Label)

	// Limits are forwarded to the engine.
	limited, err := g.SmartDecisions(-1, 1, 0)
	require.NoError(t, err)
	require.Len(t, limited.Sites, 1)
	require.Empty(t, limited.Events)
}

func TestSmartDecisionsRejectsNonSmartGroup(t *testing.T) {
	p, err := NewDialerSelectionPolicyFromGroupParam(&config.Group{Policy: "random"})
	require.NoError(t, err)
	option := &dialer.GlobalOption{Log: log, CheckInterval: time.Minute}
	d := newNoopDialer(option)
	t.Cleanup(func() { _ = d.Close() })
	g := NewDialerGroup(option, "random-fixture", []*dialer.Dialer{d}, newEmptyAnnotations(1), *p, func(bool, *dialer.NetworkType, bool) {})
	t.Cleanup(func() { _ = g.Close() })
	_, err = g.SmartDecisions(-1, 10, 10)
	require.ErrorIs(t, err, ErrNotSmartGroup)
}
