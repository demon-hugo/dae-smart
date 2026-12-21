/*
 * SPDX-License-Identifier: AGPL-3.0-only
 */

package cmd

import (
	"context"
	"reflect"
	"testing"
	"time"
	"unsafe"

	"github.com/daeuniverse/dae/common/consts"
	"github.com/daeuniverse/dae/component/nativeapi"
	"github.com/daeuniverse/dae/component/outbound"
	"github.com/daeuniverse/dae/component/outbound/dialer"
	"github.com/daeuniverse/dae/config"
	"github.com/daeuniverse/dae/control"
	D "github.com/daeuniverse/outbound/dialer"
	"github.com/sirupsen/logrus"
)

func setPlaneOutboundsForTest(t *testing.T, plane *control.ControlPlane, groups []*outbound.DialerGroup) {
	t.Helper()
	v := reflect.ValueOf(plane).Elem()
	gen := v.FieldByName("controlPlaneGenerationState")
	if !gen.IsValid() {
		t.Fatal("plane has no controlPlaneGenerationState")
	}
	field := gen.FieldByName("outbounds")
	if !field.IsValid() {
		t.Fatal("plane has no outbounds field")
	}
	reflect.NewAt(field.Type(), unsafe.Pointer(field.UnsafeAddr())).Elem().Set(reflect.ValueOf(groups))
}

func probeTestDialer(t *testing.T, property *dialer.Property) *dialer.Dialer {
	t.Helper()
	option := &dialer.GlobalOption{Log: logrus.New(), CheckInterval: 15 * time.Second}
	d := dialer.NewDialerContext(context.Background(), noopDialer{}, option,
		dialer.InstanceOption{DisableCheck: true}, property)
	t.Cleanup(func() { _ = d.Close() })
	return d
}

func probeTestProperty(subscriptionTag string) *dialer.Property {
	return &dialer.Property{
		Property: D.Property{
			Name:     "node-a",
			Link:     "ss://probe-node-a",
			Address:  "192.0.2.10:443",
			Protocol: "ss",
		},
		SubscriptionTag: subscriptionTag,
	}
}

func probeTestGroup(t *testing.T, name string, ds ...*dialer.Dialer) *outbound.DialerGroup {
	t.Helper()
	annos := make([]*dialer.Annotation, len(ds))
	for i := range annos {
		annos[i] = &dialer.Annotation{}
	}
	option := &dialer.GlobalOption{Log: logrus.New(), CheckInterval: 15 * time.Second}
	g := outbound.NewDialerGroup(option, name, ds, annos,
		outbound.DialerSelectionPolicy{Policy: consts.DialerSelectionPolicy_Smart},
		func(bool, *dialer.NetworkType, bool) {})
	t.Cleanup(func() { _ = g.Close() })
	return g
}

func probeTestGeneration(groups ...config.Group) *runtimeGeneration {
	return &runtimeGeneration{conf: &config.Config{
		Global: config.Global{
			TcpCheckUrl:        []string{"http://global.invalid/204"},
			TcpCheckHttpMethod: "GET",
			UdpCheckDns:        []string{"global.invalid:53"},
		},
		Group: groups,
	}}
}

func smartProbeItem() nativeapi.ProbeResultItem {
	latency := 12.5
	return nativeapi.ProbeResultItem{
		Kind:       "http",
		State:      "healthy",
		IPVersion:  "ipv4",
		LatencyMs:  &latency,
		ObservedAt: "2026-01-01T00:00:00Z",
	}
}

func TestProbeNodeCloneTargetsAndScoresSameGroup(t *testing.T) {
	urlA := "http://check-a.example/generate_204"
	urlB := "http://check-b.example/generate_204"
	// Same node identity, cloned instances in two groups with different check
	// URLs. The subscription tag forces egress ordering while keeping the node
	// ID (link) identical, which used to make the member pick land on group B
	// while the target URL came from group A.
	dA := probeTestDialer(t, probeTestProperty("sub-a"))
	dB := probeTestDialer(t, probeTestProperty("sub-b"))
	groupA := probeTestGroup(t, "group-a", dA)
	groupB := probeTestGroup(t, "group-b", dB)
	plane := &control.ControlPlane{}
	setPlaneOutboundsForTest(t, plane, []*outbound.DialerGroup{groupA, groupB})
	active := probeTestGeneration(
		config.Group{Name: "group-a", Policy: "smart", TcpCheckUrl: []string{urlA}, TcpCheckHttpMethod: "HEAD", UdpCheckDns: []string{"dns-a.example:53"}},
		config.Group{Name: "group-b", Policy: "smart", TcpCheckUrl: []string{urlB}, TcpCheckHttpMethod: "POST", UdpCheckDns: []string{"dns-b.example:53"}},
	)

	request := nativeapi.ProbeRequest{
		Kind:   "http",
		Target: nativeapi.ProbeTarget{Type: "node", NodeID: nodeIDOf(dA.Property())},
	}
	members, err := probeMembers(plane, request)
	if err != nil || len(members) != 1 {
		t.Fatalf("probeMembers = %v, %v", members, err)
	}
	if members[0].dialer != groupA.Dialers[0] {
		t.Fatal("node probe picked a dialer from a different group than the first target group")
	}
	targets := probeTargetsFor(active, plane, request)
	if len(targets.http) != 1 || targets.http[0] != urlA || targets.httpMethod != "HEAD" {
		t.Fatalf("probe targets = %+v, want group-a URL %q", targets, urlA)
	}

	recordSmartManualProbe(plane, request, members[0], smartProbeItem())
	if got := groupA.SmartStats()["probe_samples"]; got != 1 {
		t.Fatalf("target group probe_samples = %d, want 1", got)
	}
	if got := groupB.SmartStats()["probe_samples"]; got != 0 {
		t.Fatalf("other group probe_samples = %d, want 0", got)
	}
}

func TestProbeNodeSharedInstanceScoresOnlyTargetGroup(t *testing.T) {
	urlA := "http://shared-check-a.example/generate_204"
	urlB := "http://shared-check-b.example/generate_204"
	shared := probeTestDialer(t, probeTestProperty(""))
	groupA := probeTestGroup(t, "shared-a", shared)
	groupB := probeTestGroup(t, "shared-b", shared)
	plane := &control.ControlPlane{}
	setPlaneOutboundsForTest(t, plane, []*outbound.DialerGroup{groupA, groupB})
	active := probeTestGeneration(
		config.Group{Name: "shared-a", Policy: "smart", TcpCheckUrl: []string{urlA}, TcpCheckHttpMethod: "HEAD", UdpCheckDns: []string{"dns-shared-a.example:53"}},
		config.Group{Name: "shared-b", Policy: "smart", TcpCheckUrl: []string{urlB}, TcpCheckHttpMethod: "POST", UdpCheckDns: []string{"dns-shared-b.example:53"}},
	)

	request := nativeapi.ProbeRequest{
		Kind:   "http",
		Target: nativeapi.ProbeTarget{Type: "node", NodeID: nodeIDOf(shared.Property())},
	}
	members, err := probeMembers(plane, request)
	if err != nil || len(members) != 1 {
		t.Fatalf("probeMembers = %v, %v", members, err)
	}
	targets := probeTargetsFor(active, plane, request)
	if len(targets.http) != 1 || targets.http[0] != urlA {
		t.Fatalf("probe targets = %+v, want first group URL %q", targets, urlA)
	}
	recordSmartManualProbe(plane, request, members[0], smartProbeItem())
	if got := groupA.SmartStats()["probe_samples"]; got != 1 {
		t.Fatalf("target group probe_samples = %d, want 1", got)
	}
	if got := groupB.SmartStats()["probe_samples"]; got != 0 {
		t.Fatalf("shared instance was also scored on group-b: probe_samples = %d", got)
	}
}

func TestProbeGroupSharedInstanceUsesThatGroupsTargetAndScore(t *testing.T) {
	urlA := "http://group-check-a.example/generate_204"
	urlB := "http://group-check-b.example/generate_204"
	shared := probeTestDialer(t, probeTestProperty(""))
	groupA := probeTestGroup(t, "group-shared-a", shared)
	groupB := probeTestGroup(t, "group-shared-b", shared)
	plane := &control.ControlPlane{}
	setPlaneOutboundsForTest(t, plane, []*outbound.DialerGroup{groupA, groupB})
	active := probeTestGeneration(
		config.Group{Name: "group-shared-a", Policy: "smart", TcpCheckUrl: []string{urlA}, TcpCheckHttpMethod: "HEAD", UdpCheckDns: []string{"dns-group-a.example:53"}},
		config.Group{Name: "group-shared-b", Policy: "smart", TcpCheckUrl: []string{urlB}, TcpCheckHttpMethod: "POST", UdpCheckDns: []string{"dns-group-b.example:53"}},
	)

	request := nativeapi.ProbeRequest{
		Kind:   "http",
		Target: nativeapi.ProbeTarget{Type: "group", GroupID: groupIDOf("group-shared-b")},
	}
	members, err := probeMembers(plane, request)
	if err != nil || len(members) != 1 {
		t.Fatalf("probeMembers = %v, %v", members, err)
	}
	targets := probeTargetsFor(active, plane, request)
	if len(targets.http) != 1 || targets.http[0] != urlB || targets.httpMethod != "POST" {
		t.Fatalf("group probe targets = %+v, want group-b URL %q", targets, urlB)
	}
	recordSmartManualProbe(plane, request, members[0], smartProbeItem())
	if got := groupA.SmartStats()["probe_samples"]; got != 0 {
		t.Fatalf("group-a scored despite probing group-b: probe_samples = %d", got)
	}
	if got := groupB.SmartStats()["probe_samples"]; got != 1 {
		t.Fatalf("target group-b probe_samples = %d, want 1", got)
	}
}
