// SPDX-License-Identifier: AGPL-3.0-only

package cmd

import (
	"testing"
	"time"

	"github.com/daeuniverse/dae/common/consts"
	"github.com/daeuniverse/dae/component/nativeapi"
	"github.com/daeuniverse/dae/component/outbound"
	"github.com/daeuniverse/dae/component/outbound/dialer"
	"github.com/daeuniverse/dae/config"
	"github.com/daeuniverse/dae/control"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
)

func review28SmartGroup(t *testing.T, name, disabled, priority string, ds []*dialer.Dialer) *outbound.DialerGroup {
	t.Helper()
	policy, err := outbound.NewDialerSelectionPolicyFromGroupParam(&config.Group{
		Policy: "smart", SmartDisabled: disabled, SmartPriority: priority,
	})
	require.NoError(t, err)
	option := &dialer.GlobalOption{Log: logrus.New(), CheckInterval: 15 * time.Second}
	annos := make([]*dialer.Annotation, len(ds))
	for i := range annos {
		annos[i] = &dialer.Annotation{}
	}
	g := outbound.NewDialerGroup(option, name, ds, annos, *policy, func(bool, *dialer.NetworkType, bool) {})
	t.Cleanup(func() { _ = g.Close() })
	return g
}

func TestReview28DuplicateMemberRepresentativeMatchesAutomaticSelection(t *testing.T) {
	mk := func(name string) *dialer.Dialer {
		p := probeTestProperty("")
		p.Name = name
		return probeTestDialer(t, p)
	}
	disabled, first, preferred := mk("disabled-a"), mk("first-b"), mk("preferred-c")
	g := review28SmartGroup(t, "dup", "^disabled", "^preferred-c$:0.1", []*dialer.Dialer{disabled, first, preferred})
	members, indexByID := groupMembers(g)
	id := nodeIDOf(first.Property())
	require.Len(t, members, 1)
	require.Equal(t, id, members[0].ID)
	require.Equal(t, "preferred-c", members[0].Name)
	require.Equal(t, 2, indexByID[id])

	nt := &dialer.NetworkType{L4Proto: consts.L4ProtoStr_TCP, IpVersion: consts.IpVersionStr_4}
	d, _, _, tk, err := g.SelectSmart("example.com", nt, true, nil)
	require.NoError(t, err)
	require.Same(t, preferred, d)
	require.NotNil(t, tk)
	require.Equal(t, 2, g.SmartProbeRepresentative(1))

	// Reordering the same membership keeps API and automatic selection on the
	// same enabled representative.
	reordered := review28SmartGroup(t, "dup-reordered", "^disabled", "^preferred-c$:0.1", []*dialer.Dialer{preferred, disabled, first})
	members, indexByID = groupMembers(reordered)
	id = nodeIDOf(preferred.Property())
	require.Len(t, members, 1)
	require.Equal(t, "preferred-c", members[0].Name)
	require.Equal(t, 0, indexByID[id])
	d, _, _, tk, err = reordered.SelectSmart("example.com", nt, true, nil)
	require.NoError(t, err)
	require.Same(t, preferred, d)
	require.NotNil(t, tk)
}

func TestReview28ManualProbeUsesUsableRepresentative(t *testing.T) {
	pDisabled := probeTestProperty("")
	pDisabled.Name = "disabled-a"
	pEnabled := probeTestProperty("")
	pEnabled.Name = "enabled-b"
	disabled := probeTestDialer(t, pDisabled)
	enabled := probeTestDialer(t, pEnabled)
	g := review28SmartGroup(t, "probe-dup", "^disabled", "", []*dialer.Dialer{disabled, enabled})
	plane := &control.ControlPlane{}
	setPlaneOutboundsForTest(t, plane, []*outbound.DialerGroup{g})
	nodeID := nodeIDOf(enabled.Property())

	for _, target := range []nativeapi.ProbeTarget{
		{Type: "group", GroupID: groupIDOf("probe-dup")},
		{Type: "node", NodeID: nodeID},
	} {
		members, err := probeMembers(plane, nativeapi.ProbeRequest{Target: target})
		require.NoError(t, err)
		require.Len(t, members, 1)
		require.Same(t, enabled, members[0].dialer)
		require.Equal(t, 1, members[0].index)
		require.Equal(t, nodeID, members[0].id)
		require.False(t, smartProbeDisabled(plane, nativeapi.ProbeRequest{Target: target}, members[0]))
	}
}

func TestReview28ProbeCheckIPOverrideUsesFirstPerFamily(t *testing.T) {
	raw := []string{
		"http://check.example/generate_204",
		"198.51.100.7",
		"198.51.100.8",
		"2001:db8::7",
		"2001:db8::8",
	}
	require.Equal(t, "198.51.100.7", probeCheckIPOverride(raw, "ipv4"))
	require.Equal(t, "2001:db8::7", probeCheckIPOverride(raw, "ipv6"))
}
