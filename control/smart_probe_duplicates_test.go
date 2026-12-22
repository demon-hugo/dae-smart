// SPDX-License-Identifier: AGPL-3.0-only

package control

import (
	"testing"
	"time"

	"github.com/daeuniverse/dae/common/consts"
	"github.com/daeuniverse/dae/component/outbound"
	"github.com/daeuniverse/dae/component/outbound/dialer"
	"github.com/daeuniverse/dae/config"
)

func TestSmartProbeUsesAutomaticRepresentative(t *testing.T) {
	ds := []*dialer.Dialer{
		v26ProbeDialer(t, "alias", "ss://same"),
		v26ProbeDialer(t, "preferred", "ss://same"),
	}
	p, err := outbound.NewDialerSelectionPolicyFromGroupParam(&config.Group{Policy: "smart", SmartPriority: "^preferred$:0.1"})
	if err != nil {
		t.Fatal(err)
	}
	g := outbound.NewDialerGroup(ds[0].GlobalOption, "priority", ds, []*dialer.Annotation{{}, {}}, *p, func(bool, *dialer.NetworkType, bool) {})
	t.Cleanup(func() { _ = g.Close() })

	at := time.Now()
	members := smartProbeGroupMembers(g, nil, map[int]time.Time{1: at})
	if len(members) != 1 || members[0].index != 1 || !members[0].last.Equal(at) {
		t.Fatalf("expected one probe for preferred alias, got %+v", members)
	}
	if got := smartProbeGroupMembers(g, map[*dialer.Dialer]bool{ds[1]: true}, nil); len(got) != 0 {
		t.Fatalf("representative already probed by an ordinary group, got %+v", got)
	}

	plane := newStartupTestPlane(t, g)
	plane.activateSmartChecks()
	v26WaitQueued(t, ds, 1)
	if len(dialerCheckChannel(t, ds[1])) != 1 {
		t.Fatal("automatic candidate was not the one queued for probing")
	}
	nt := &dialer.NetworkType{L4Proto: consts.L4ProtoStr_TCP, IpVersion: consts.IpVersionStr_4}
	ds[1].ReportUnavailableForced(nt, nil)
	if d, _, _, _, err := g.SelectSmart("youtube.com", nt, true, nil); err != outbound.ErrNoAliveDialer || d != nil {
		t.Fatalf("automatic selection escaped failed probe through unprobed alias: %v", err)
	}
}
