// SPDX-License-Identifier: AGPL-3.0-only
package cmd

import (
	"github.com/daeuniverse/dae/common/consts"
	"github.com/daeuniverse/dae/component/outbound"
	"github.com/daeuniverse/dae/component/outbound/dialer"
	"github.com/stretchr/testify/require"
	"testing"
	"time"
)

func TestSmartGroupMapping(t *testing.T) {
	item := newMappedGroup(t, "bench", outbound.DialerSelectionPolicy{Policy: consts.DialerSelectionPolicy_Smart}, testNodeProperties()...)
	require.Equal(t, "smart", groupPolicyOf(item.policy).Kind)
	require.Empty(t, groupCapabilitiesOf(item, true).MutableConfig)
	require.True(t, groupCapabilitiesOf(item, true).CanOverride)
	require.Equal(t, 300, *groupConfigOf(item).CheckInterval)
	require.Nil(t, selectionPair(item).TCP)
	nt := &dialer.NetworkType{L4Proto: consts.L4ProtoStr_TCP, IpVersion: consts.IpVersionStr_4}
	d, _, _, ticket, err := item.group.SelectSmart("example.com", nt, true, nil)
	require.NoError(t, err)
	ticket.Response(50 * time.Millisecond)
	require.Equal(t, nodeIDOf(d.Property()), selectionPair(item).TCP.MemberID)
	require.Equal(t, uint64(1), item.group.SmartStats()["response_samples"])
	require.Nil(t, selectionPair(item).UDP)

	snapshot, err := item.group.SmartDecisions(-1, 10, 10)
	require.NoError(t, err)
	decisions := smartDecisionsOf(item.group, snapshot)
	require.Len(t, decisions.Sites, 1)
	site := decisions.Sites[0]
	require.Equal(t, "example.com", site.Site)
	require.Len(t, site.SiteID, 12)
	require.NotNil(t, site.TCP4)
	require.Equal(t, nodeIDOf(d.Property()), *site.TCP4.MemberID)
	require.NotNil(t, site.TCP4.AverageResponseMs)
	require.Equal(t, uint64(1), site.TCP4.Samples)
	require.True(t, site.TCP4.Confirmed)
	require.Equal(t, 1, site.TCP4.SlowSamples)
	require.Zero(t, site.TCP4.SlowCount)
	require.Zero(t, site.TCP4.SlowRatio)
	require.Greater(t, site.TCP4.SlowP50Ms, 0.0)
	require.Nil(t, site.TCP6)

	d2, _, _, ticket2, err := item.group.SelectSmart("example.com", nt, true, d)
	require.NoError(t, err)
	ticket2.Response(30 * time.Millisecond)
	snapshot, err = item.group.SmartDecisions(-1, 10, 10)
	require.NoError(t, err)
	decisions = smartDecisionsOf(item.group, snapshot)
	require.Len(t, decisions.Events, 1)
	event := decisions.Events[0]
	require.Equal(t, "connection_failure", event.Reason)
	require.Equal(t, "tcp4", event.Bucket)
	require.Equal(t, nodeIDOf(d.Property()), *event.FromMemberID)
	require.Equal(t, nodeIDOf(d2.Property()), *event.ToMemberID)
	require.NotNil(t, event.BestMs)
}
