/*
 * SPDX-License-Identifier: AGPL-3.0-only
 */
package control

import (
	"context"
	"testing"
	"time"

	"github.com/daeuniverse/dae/common/consts"
	"github.com/daeuniverse/dae/component/outbound"
	"github.com/daeuniverse/dae/component/outbound/dialer"
	"github.com/daeuniverse/dae/config"
	D "github.com/daeuniverse/outbound/dialer"
)

func v26ProbeOption(checkURL, checkDNS, method string) *dialer.GlobalOption {
	return &dialer.GlobalOption{
		Log:           startupTestLogger(),
		CheckInterval: time.Hour,
		TcpCheckOptionRaw: dialer.TcpCheckOptionRaw{
			Raw:    []string{checkURL},
			Method: method,
		},
		CheckDnsOptionRaw: dialer.CheckDnsOptionRaw{
			Raw: []string{checkDNS},
		},
	}
}

func v26ProbeDialerWithOption(t *testing.T, name, link string, option *dialer.GlobalOption) *dialer.Dialer {
	t.Helper()
	d := dialer.NewDialerContext(context.Background(), startupIdleDialer{}, option,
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

func v26ProbeDialer(t *testing.T, name, link string) *dialer.Dialer {
	t.Helper()
	return v26ProbeDialerWithOption(t, name, link, v26ProbeOption("http://check.example/generate_204", "dns.example:53", "GET"))
}

func v26ProbeGroup(t *testing.T, name, policyString, disabled string, ds []*dialer.Dialer) *outbound.DialerGroup {
	t.Helper()
	param := &config.Group{Policy: policyString, SmartDisabled: disabled}
	policy, err := outbound.NewDialerSelectionPolicyFromGroupParam(param)
	if err != nil {
		t.Fatalf("policy %q: %v", policyString, err)
	}
	annos := make([]*dialer.Annotation, len(ds))
	for i := range annos {
		annos[i] = &dialer.Annotation{}
	}
	option := &dialer.GlobalOption{Log: startupTestLogger(), CheckInterval: time.Hour}
	g := outbound.NewDialerGroup(option, name, ds, annos, *policy, func(bool, *dialer.NetworkType, bool) {})
	t.Cleanup(func() { _ = g.Close() })
	return g
}

func v26WaitQueued(t *testing.T, ds []*dialer.Dialer, want int) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if queuedCheckCount(t, ds) == want {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("queued checks = %d, want %d", queuedCheckCount(t, ds), want)
}

func TestReviewV26SmartProbeFirstRoundsAreStaggered(t *testing.T) {
	dsA := []*dialer.Dialer{
		v26ProbeDialer(t, "a-0", "ss://a-0"),
		v26ProbeDialer(t, "a-1", "ss://a-1"),
	}
	dsB := []*dialer.Dialer{
		v26ProbeDialer(t, "b-0", "ss://b-0"),
		v26ProbeDialer(t, "b-1", "ss://b-1"),
	}
	groupA := v26ProbeGroup(t, "smart-a", "smart", "", dsA)
	groupB := v26ProbeGroup(t, "smart-b", "smart", "", dsB)
	plane := newStartupTestPlane(t, groupA, groupB)

	plane.activateSmartChecks()
	v26WaitQueued(t, dsA, len(dsA))
	time.Sleep(80 * time.Millisecond)
	if got := queuedCheckCount(t, dsB); got != 0 {
		t.Fatalf("second Smart group first round queued %d checks immediately; want stagger", got)
	}
}

func TestReviewV26SharedOrdinarySmartDialerDoesNotOccupySmartSlots(t *testing.T) {
	shared := v26ProbeDialer(t, "shared", "ss://shared")
	smartOnly := make([]*dialer.Dialer, 13)
	allSmart := make([]*dialer.Dialer, 0, 14)
	allSmart = append(allSmart, shared)
	for i := range smartOnly {
		smartOnly[i] = v26ProbeDialer(t, "smart-"+string(rune('a'+i)), "ss://smart-"+string(rune('a'+i)))
		allSmart = append(allSmart, smartOnly[i])
	}
	ordinary := v26ProbeGroup(t, "ordinary", "min", "", []*dialer.Dialer{shared})
	smart := v26ProbeGroup(t, "smart-shared", "smart", "", allSmart)
	plane := newStartupTestPlane(t, ordinary, smart)

	plane.activateSmartChecks()
	v26WaitQueued(t, smartOnly, 12)
	if queuedCheckCount(t, smartOnly) != 12 {
		t.Fatalf("smart-only queued = %d, want 12", queuedCheckCount(t, smartOnly))
	}
	if got := len(dialerCheckChannel(t, shared)); got != 0 {
		t.Fatalf("shared ordinary/Smart instance was queued by Smart scheduler %d times", got)
	}
}

func TestReviewV26SmartProbeDeduplicatesRepeatedSubscriptionNodes(t *testing.T) {
	const pairs = 10
	ds := make([]*dialer.Dialer, 0, pairs*2)
	for i := 0; i < pairs; i++ {
		link := "ss://dup-" + string(rune('a'+i))
		ds = append(ds,
			v26ProbeDialer(t, "node-"+string(rune('a'+i))+"-a", link),
			v26ProbeDialer(t, "node-"+string(rune('a'+i))+"-b", link),
		)
	}
	group := v26ProbeGroup(t, "smart-dedup", "smart", "", ds)
	plane := newStartupTestPlane(t, group)

	plane.activateSmartChecks()
	v26WaitQueued(t, ds, pairs)
	if got := queuedCheckCount(t, ds); got != pairs {
		t.Fatalf("queued checks = %d, want one per stable node (%d)", got, pairs)
	}
	for i := 0; i < pairs; i++ {
		if got := len(dialerCheckChannel(t, ds[2*i])) + len(dialerCheckChannel(t, ds[2*i+1])); got != 1 {
			t.Fatalf("duplicate pair %d queued %d probes, want 1", i, got)
		}
	}
}

func TestReviewV26SmartProbeDedupRespectsDisabled(t *testing.T) {
	const pairs = 10
	ds := make([]*dialer.Dialer, 0, pairs*3)
	for i := 0; i < pairs; i++ {
		link := "ss://dup-disable-" + string(rune('a'+i))
		name := "node-" + string(rune('a'+i))
		ds = append(ds,
			v26ProbeDialer(t, "disabled-"+name, link),
			v26ProbeDialer(t, name+"-a", link),
			v26ProbeDialer(t, name+"-b", link),
		)
	}
	group := v26ProbeGroup(t, "smart-dedup-disabled", "smart", "^disabled-", ds)
	plane := newStartupTestPlane(t, group)

	plane.activateSmartChecks()
	v26WaitQueued(t, ds, pairs)
	if got := queuedCheckCount(t, ds); got != pairs {
		t.Fatalf("queued checks = %d, want %d enabled identities", got, pairs)
	}
	for i := 0; i < pairs; i++ {
		if len(dialerCheckChannel(t, ds[3*i])) != 0 {
			t.Fatalf("disabled duplicate %d was queued", i)
		}
		if got := len(dialerCheckChannel(t, ds[3*i+1])) + len(dialerCheckChannel(t, ds[3*i+2])); got != 1 {
			t.Fatalf("enabled duplicate pair %d queued %d probes, want 1", i, got)
		}
	}
}

func TestReviewV26SmartProbeDedupKeepsDifferentTargets(t *testing.T) {
	for _, tc := range []struct {
		name string
		optB *dialer.GlobalOption
	}{
		{
			name: "tcp_url",
			optB: v26ProbeOption("http://check-b.example/generate_204", "dns.example:53", "GET"),
		},
		{
			name: "tcp_method",
			optB: v26ProbeOption("http://check.example/generate_204", "dns.example:53", "HEAD"),
		},
		{
			name: "dns_target",
			optB: v26ProbeOption("http://check.example/generate_204", "dns-b.example:53", "GET"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			optA := v26ProbeOption("http://check.example/generate_204", "dns.example:53", "GET")
			dA := v26ProbeDialerWithOption(t, "node-a", "ss://same-target-node", optA)
			dB := v26ProbeDialerWithOption(t, "node-b", "ss://same-target-node", tc.optB)
			group := v26ProbeGroup(t, "smart-different-target-"+tc.name, "smart", "", []*dialer.Dialer{dA, dB})
			plane := newStartupTestPlane(t, group)

			plane.activateSmartChecks()
			v26WaitQueued(t, []*dialer.Dialer{dA, dB}, 2)
			if len(dialerCheckChannel(t, dA)) != 1 || len(dialerCheckChannel(t, dB)) != 1 {
				t.Fatal("same link with different probe configuration was merged")
			}
		})
	}
}

func TestReviewV26SmartProbeDedupUsesMaxUsage(t *testing.T) {
	ds := make([]*dialer.Dialer, 0, 14)
	for i := 0; i < 12; i++ {
		ds = append(ds, v26ProbeDialer(t, "other-"+string(rune('a'+i)), "ss://other-"+string(rune('a'+i))))
	}
	// The duplicate pair occupies the tail so the representative's own usage
	// is zero; only the duplicate's usage makes the identity popular.
	const pairIndex = 12
	ds = append(ds,
		v26ProbeDialer(t, "pair-a", "ss://pair"),
		v26ProbeDialer(t, "pair-b", "ss://pair"),
	)
	group := v26ProbeGroup(t, "smart-max-usage", "smart", "", ds)
	nt := &dialer.NetworkType{L4Proto: consts.L4ProtoStr_TCP, IpVersion: consts.IpVersionStr_4}
	if _, err := group.SetOverrideBoth(pairIndex + 1); err != nil {
		t.Fatalf("pin duplicate: %v", err)
	}
	for i := 0; i < 3; i++ {
		_, _, _, ticket, err := group.SelectSmart("usage.example.com", nt, true, nil)
		if err != nil {
			t.Fatalf("select pinned duplicate: %v", err)
		}
		if ticket != nil {
			ticket.Response(time.Millisecond)
		}
	}
	if _, err := group.ClearOverrideBoth(); err != nil {
		t.Fatalf("clear override: %v", err)
	}
	plane := newStartupTestPlane(t, group)

	plane.activateSmartChecks()
	v26WaitQueued(t, ds, 12)
	if len(dialerCheckChannel(t, ds[pairIndex])) != 1 {
		t.Fatal("duplicate identity was not selected using max usage across its instances")
	}
	if got := len(dialerCheckChannel(t, ds[pairIndex+1])); got != 0 {
		t.Fatalf("duplicate non-representative instance queued %d probes", got)
	}
}
