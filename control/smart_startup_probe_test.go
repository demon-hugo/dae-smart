/*
 * SPDX-License-Identifier: AGPL-3.0-only
 */

package control

import (
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	componentdns "github.com/daeuniverse/dae/component/dns"
	"github.com/daeuniverse/dae/component/outbound"
	"github.com/daeuniverse/dae/component/outbound/dialer"
	"github.com/daeuniverse/dae/config"
	D "github.com/daeuniverse/outbound/dialer"
	"github.com/daeuniverse/outbound/netproxy"
	"github.com/sirupsen/logrus"
)

type startupIdleDialer struct{}

func (startupIdleDialer) DialContext(context.Context, string, string) (netproxy.Conn, error) {
	return nil, errors.New("test dialer is not expected to dial")
}

func startupTestLogger() *logrus.Logger {
	log := logrus.New()
	log.SetOutput(io.Discard)
	return log
}

func newStartupProbeDialer(t *testing.T, name string) *dialer.Dialer {
	t.Helper()
	option := &dialer.GlobalOption{
		Log:           startupTestLogger(),
		CheckInterval: time.Hour,
	}
	d := dialer.NewDialerContext(context.Background(), startupIdleDialer{}, option,
		dialer.InstanceOption{DisableCheck: true},
		&dialer.Property{Property: D.Property{Name: name}})
	t.Cleanup(func() { _ = d.Close() })
	return d
}

func newStartupGroup(t *testing.T, policyString string, disabled string, ds []*dialer.Dialer) *outbound.DialerGroup {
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
	g := outbound.NewDialerGroup(option, "probe-"+policyString, ds, annos, *policy, func(bool, *dialer.NetworkType, bool) {})
	t.Cleanup(func() { _ = g.Close() })
	return g
}

func newStartupTestPlane(t *testing.T, groups ...*outbound.DialerGroup) *ControlPlane {
	t.Helper()
	refs := make(map[string]struct{}, len(groups))
	for _, g := range groups {
		refs[g.Name] = struct{}{}
	}
	ctx, cancel := context.WithCancel(context.Background())
	plane := &ControlPlane{
		controlPlaneGenerationState: controlPlaneGenerationState{
			outbounds:           groups,
			referencedOutbounds: refs,
		},
		ctx:    ctx,
		cancel: cancel,
		ready:  make(chan struct{}),
	}
	close(plane.ready)
	t.Cleanup(cancel)
	return plane
}

// dialerCheckChannel exposes a dialer's scheduler notification channel for
// tests without starting its health-check worker or the shared ants pool.
func dialerCheckChannel(t *testing.T, d *dialer.Dialer) chan time.Time {
	t.Helper()
	v := reflect.ValueOf(d).Elem()
	field := v.FieldByName("checkCh")
	if !field.IsValid() {
		t.Fatal("dialer has no checkCh field")
	}
	return *(*chan time.Time)(unsafe.Pointer(field.UnsafeAddr()))
}

func dialerSmartScheduled(t *testing.T, d *dialer.Dialer) bool {
	t.Helper()
	v := reflect.ValueOf(d).Elem()
	field := v.FieldByName("smartScheduled")
	if !field.IsValid() {
		t.Fatal("dialer has no smartScheduled field")
	}
	return (*atomic.Bool)(unsafe.Pointer(field.UnsafeAddr())).Load()
}

func queuedCheckCount(t *testing.T, ds []*dialer.Dialer) int {
	t.Helper()
	n := 0
	for _, d := range ds {
		if len(dialerCheckChannel(t, d)) > 0 {
			n++
		}
	}
	return n
}

func waitForQueuedChecks(t *testing.T, ds []*dialer.Dialer, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if got := queuedCheckCount(t, ds); got == want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("queued checks = %d, want %d", queuedCheckCount(t, ds), want)
}

func TestSmartStartupNetworkReadyDoesNotNotifySmartMembers(t *testing.T) {
	const total = 20
	ds := make([]*dialer.Dialer, total)
	for i := range ds {
		ds[i] = newStartupProbeDialer(t, fmt.Sprintf("node-%02d", i))
	}
	group := newStartupGroup(t, "smart", "", ds)
	plane := newStartupTestPlane(t, group)

	if err := plane.dnsUpstreamReadyCallback(nil); err != nil {
		t.Fatalf("dnsUpstreamReadyCallback: %v", err)
	}
	if got := queuedCheckCount(t, ds); got != 0 {
		t.Fatalf("network-ready notified %d smart-only members, want 0 direct notifications", got)
	}
}

func TestSmartDisabledMemberIsNotActivatedOrProbed(t *testing.T) {
	names := []string{"node-0", "node-1", "node-2"}
	ds := make([]*dialer.Dialer, len(names))
	for i, name := range names {
		ds[i] = newStartupProbeDialer(t, name)
	}
	group := newStartupGroup(t, "smart", "^node-0$", ds)
	plane := newStartupTestPlane(t, group)

	if err := plane.dnsUpstreamReadyCallback(nil); err != nil {
		t.Fatalf("dnsUpstreamReadyCallback: %v", err)
	}
	plane.activateSmartChecks()

	waitForQueuedChecks(t, ds[1:], 2)
	if dialerSmartScheduled(t, ds[0]) {
		t.Fatal("disabled smart member had its check worker activated")
	}
	if len(dialerCheckChannel(t, ds[0])) != 0 {
		t.Fatal("disabled smart member was queued for a check")
	}
}

func TestSmartSchedulerQueuesSixPlusSixBatch(t *testing.T) {
	const total = 20
	ds := make([]*dialer.Dialer, total)
	for i := range ds {
		ds[i] = newStartupProbeDialer(t, fmt.Sprintf("node-%02d", i))
	}
	group := newStartupGroup(t, "smart", "", ds)
	plane := newStartupTestPlane(t, group)

	plane.activateSmartChecks()
	waitForQueuedChecks(t, ds, 12)
	if got := queuedCheckCount(t, ds); got != 12 {
		t.Fatalf("scheduler queued %d smart members, want 12", got)
	}
}

func TestSharedOrdinarySmartDialerKeepsOrdinaryChecks(t *testing.T) {
	shared := newStartupProbeDialer(t, "shared")
	smartOnly := newStartupProbeDialer(t, "smart-only")
	ordinary := newStartupGroup(t, "min", "", []*dialer.Dialer{shared})
	smart := newStartupGroup(t, "smart", "", []*dialer.Dialer{shared, smartOnly})
	plane := newStartupTestPlane(t, ordinary, smart)

	if err := plane.dnsUpstreamReadyCallback(nil); err != nil {
		t.Fatalf("dnsUpstreamReadyCallback: %v", err)
	}
	if len(dialerCheckChannel(t, shared)) != 1 {
		t.Fatal("shared ordinary/Smart dialer was not notified by network ready")
	}
	if len(dialerCheckChannel(t, smartOnly)) != 0 {
		t.Fatal("Smart-only member was notified by network ready")
	}
	plane.activateSmartChecks()
	if dialerSmartScheduled(t, shared) {
		t.Fatal("shared ordinary/Smart dialer lost its ordinary periodic worker")
	}
	if !dialerSmartScheduled(t, smartOnly) {
		t.Fatal("Smart-only member was not assigned to the Smart scheduler")
	}
}

func TestNoUpstreamReadyKeepsSmartBatch(t *testing.T) {
	const total = 20
	ds := make([]*dialer.Dialer, total)
	for i := range ds {
		ds[i] = newStartupProbeDialer(t, fmt.Sprintf("node-%02d", i))
	}
	group := newStartupGroup(t, "smart", "", ds)
	plane := newStartupTestPlane(t, group)

	done := make(chan struct{})
	_, err := componentdns.New(&config.Dns{Routing: config.DnsRouting{
		Request:  config.DnsRequestRouting{Fallback: "reject"},
		Response: config.DnsResponseRouting{Fallback: "accept"},
	}}, &componentdns.NewOption{
		Logger: startupTestLogger(),
		UpstreamReadyCallback: func(upstream *componentdns.Upstream) error {
			defer close(done)
			return plane.dnsUpstreamReadyCallback(upstream)
		},
	})
	if err != nil {
		t.Fatalf("dns.New: %v", err)
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("no-upstream readiness callback did not fire")
	}
	if got := queuedCheckCount(t, ds); got != 0 {
		t.Fatalf("no-upstream readiness notified %d smart members, want 0 direct notifications", got)
	}
	plane.activateSmartChecks()
	waitForQueuedChecks(t, ds, 12)
}
