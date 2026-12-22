/*
 * SPDX-License-Identifier: AGPL-3.0-only
 * Copyright (c) 2026, daeuniverse Organization <dae@v2raya.org>
 */

package control

import (
	"context"
	stderrors "errors"
	"io"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/daeuniverse/dae/common/consts"
	ob "github.com/daeuniverse/dae/component/outbound"
	componentdialer "github.com/daeuniverse/dae/component/outbound/dialer"
	"github.com/daeuniverse/dae/component/routing"
	"github.com/daeuniverse/dae/config"
	"github.com/daeuniverse/dae/pkg/config_parser"
	"github.com/daeuniverse/outbound/netproxy"
	"github.com/stretchr/testify/require"
)

type reauditControlDialCall struct {
	network string
	target  string
}

type reauditControlFuncDialer struct {
	mu    sync.Mutex
	calls []reauditControlDialCall
	fn    func(context.Context, string, string) (netproxy.Conn, error)
}

func (d *reauditControlFuncDialer) DialContext(ctx context.Context, network, target string) (netproxy.Conn, error) {
	d.mu.Lock()
	d.calls = append(d.calls, reauditControlDialCall{network: network, target: target})
	fn := d.fn
	d.mu.Unlock()
	if fn == nil {
		return nil, stderrors.New("unexpected dial")
	}
	return fn(ctx, network, target)
}

func (d *reauditControlFuncDialer) set(fn func(context.Context, string, string) (netproxy.Conn, error)) {
	d.mu.Lock()
	d.fn = fn
	d.mu.Unlock()
}

func (d *reauditControlFuncDialer) count() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.calls)
}

func (d *reauditControlFuncDialer) last() (reauditControlDialCall, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.calls) == 0 {
		return reauditControlDialCall{}, false
	}
	return d.calls[len(d.calls)-1], true
}

func reauditControlRoutingMatcher(t *testing.T, domain string, ruleOutbound config_parser.Function, outboundMap map[string]uint8, fallback string) *RoutingMatcher {
	t.Helper()
	program, err := routing.NewNormalizedProgram(
		[]*config_parser.RoutingRule{{
			AndFunctions: []*config_parser.Function{{
				Name: consts.Function_Domain,
				Params: []*config_parser.Param{{
					Key: string(consts.RoutingDomainKey_Full),
					Val: domain,
				}},
			}},
			Outbound: ruleOutbound,
		}},
		config.FunctionOrString(fallback),
	)
	require.NoError(t, err)
	builder, err := NewRoutingMatcherBuilderFromProgram(reviewQuietLogger(), program, outboundMap, nil)
	require.NoError(t, err)
	matcher, err := builder.BuildUserspace()
	require.NoError(t, err)
	return matcher
}

func reauditControlDialPlane(t *testing.T, outbounds []*ob.DialerGroup, matcher *RoutingMatcher, mode consts.DialMode) *ControlPlane {
	t.Helper()
	return &ControlPlane{
		log:                           reviewQuietLogger(),
		ctx:                           context.Background(),
		soMarkFromDae:                 0x100,
		controlPlaneRealDomainRuntime: newControlPlaneRealDomainRuntime(),
		controlPlaneDNSRuntime:        controlPlaneDNSRuntime{dnsController: newTestDnsController()},
		controlPlaneGenerationState: controlPlaneGenerationState{
			outbounds:      outbounds,
			routingMatcher: matcher,
			dialMode:       mode,
		},
	}
}

func reauditControlPrimeUnknownDomain(cp *ControlPlane, domain string) {
	cp.realDomainNegSet.Store(domain, time.Now().Add(time.Hour).UnixNano())
}

func reauditControlMarkRealDomain(cp *ControlPlane, domain string) {
	cp.muRealDomainSet.Lock()
	cp.rememberRealDomain(domain)
	cp.muRealDomainSet.Unlock()
	cp.realDomainNegSet.Delete(domain)
}

func reauditControlMemberIndex(g *ob.DialerGroup, d *componentdialer.Dialer) int {
	for i, member := range g.Dialers {
		if member == d {
			return i
		}
	}
	return -1
}

func reauditControlEvents(g *ob.DialerGroup) []ob.SmartDecisionEvent {
	snap, err := g.SmartDecisions(-1, 32, 64)
	if err != nil {
		return nil
	}
	return snap.Events
}

func TestReauditControlP105TCPRetryKeepsPinnedRoute(t *testing.T) {
	const domain = "p105-tcp.example"
	src := netip.MustParseAddrPort("192.0.2.10:41000")
	dst := netip.MustParseAddrPort("198.51.100.20:443")

	t.Run("direct_rule", func(t *testing.T) {
		clientConn, serverConn := net.Pipe()
		defer func() { _ = clientConn.Close(); _ = serverConn.Close() }()

		var cp *ControlPlane
		var dialCalls atomic.Int32
		firstDial := func(context.Context, string, string) (netproxy.Conn, error) {
			if dialCalls.Add(1) == 1 {
				reauditControlMarkRealDomain(cp, domain)
				return nil, stderrors.New("connection refused")
			}
			return clientConn, nil
		}
		uA := &reauditControlFuncDialer{fn: firstDial}
		uB := &reauditControlFuncDialer{fn: firstDial}
		a := newReviewProxyDialer("shadowsocks", "192.0.2.1:443", uA)
		b := newReviewProxyDialer("shadowsocks", "192.0.2.2:443", uB)
		t.Cleanup(func() { _ = a.Close(); _ = b.Close() })
		g := smartFaultGroup(a, b)
		t.Cleanup(func() { g.Close() })

		uDirect := &reauditControlFuncDialer{fn: func(context.Context, string, string) (netproxy.Conn, error) {
			return nil, stderrors.New("direct must not be dialed")
		}}
		direct := newReviewProxyDialer("shadowsocks", "192.0.2.99:443", uDirect)
		t.Cleanup(func() { _ = direct.Close() })
		outbounds := make([]*ob.DialerGroup, 4)
		outbounds[0] = newTestFixedOutboundGroup(direct)
		outbounds[consts.OutboundUserDefinedMin] = g
		matcher := reauditControlRoutingMatcher(t, domain,
			config_parser.Function{Name: "direct"},
			map[string]uint8{"direct": uint8(consts.OutboundDirect), "proxy": uint8(consts.OutboundUserDefinedMin)},
			"proxy",
		)
		cp = reauditControlDialPlane(t, outbounds, matcher, consts.DialMode_Domain)
		reauditControlPrimeUnknownDomain(cp, domain)

		param := &proxyDialParam{
			Outbound: consts.OutboundUserDefinedMin,
			Domain:   domain,
			Src:      src,
			Dest:     dst,
			Mark:     0x22,
			Network:  "tcp",
		}
		conn, res, err := cp.routeDial(context.Background(), param)
		require.NoError(t, err)
		defer func() { _ = conn.Close() }()

		require.Equal(t, 1, uA.count(), "first member must be tried once")
		require.Equal(t, 1, uB.count(), "retry must stay in the Smart group")
		require.Zero(t, uDirect.count(), "retry must not reroute to direct")
		require.Equal(t, consts.OutboundUserDefinedMin, res.OutboundIndex)
		require.Same(t, g, res.Outbound)
		require.EqualValues(t, 0x22, res.Mark)
		require.False(t, res.Must)
		require.Equal(t, dst.String(), res.DialTarget)
		require.True(t, res.IsDialIp)
		var call reauditControlDialCall
		if uB.count() == 1 {
			call, _ = uB.last()
		} else {
			call, _ = uA.last()
		}
		require.Equal(t, dst.String(), call.target)
		magic, err := netproxy.ParseMagicNetwork(call.network)
		require.NoError(t, err)
		require.EqualValues(t, 0x22, magic.Mark)
	})

	t.Run("marked_group_rule", func(t *testing.T) {
		clientConn, serverConn := net.Pipe()
		defer func() { _ = clientConn.Close(); _ = serverConn.Close() }()

		var cp *ControlPlane
		var dialCalls atomic.Int32
		firstDial := func(context.Context, string, string) (netproxy.Conn, error) {
			if dialCalls.Add(1) == 1 {
				reauditControlMarkRealDomain(cp, domain)
				return nil, stderrors.New("connection refused")
			}
			return clientConn, nil
		}
		uA := &reauditControlFuncDialer{fn: firstDial}
		uB := &reauditControlFuncDialer{fn: firstDial}
		a := newReviewProxyDialer("shadowsocks", "192.0.2.3:443", uA)
		b := newReviewProxyDialer("shadowsocks", "192.0.2.4:443", uB)
		t.Cleanup(func() { _ = a.Close(); _ = b.Close() })
		g := smartFaultGroup(a, b)
		t.Cleanup(func() { g.Close() })

		uOther := &reauditControlFuncDialer{fn: func(context.Context, string, string) (netproxy.Conn, error) {
			return nil, stderrors.New("rerouted group must not be dialed")
		}}
		other := newReviewProxyDialer("shadowsocks", "192.0.2.98:443", uOther)
		t.Cleanup(func() { _ = other.Close() })
		outbounds := make([]*ob.DialerGroup, 4)
		outbounds[consts.OutboundUserDefinedMin] = g
		outbounds[3] = newTestFixedOutboundGroup(other)
		matcher := reauditControlRoutingMatcher(t, domain,
			config_parser.Function{
				Name: "proxy2",
				Params: []*config_parser.Param{
					{Key: "mark", Val: "77"},
					{Val: "must"},
				},
			},
			map[string]uint8{
				"proxy":  uint8(consts.OutboundUserDefinedMin),
				"proxy2": 3,
			},
			"proxy",
		)
		cp = reauditControlDialPlane(t, outbounds, matcher, consts.DialMode_Domain)
		reauditControlPrimeUnknownDomain(cp, domain)

		param := &proxyDialParam{
			Outbound: consts.OutboundUserDefinedMin,
			Domain:   domain,
			Src:      src,
			Dest:     dst,
			Mark:     0x22,
			Network:  "tcp",
		}
		conn, res, err := cp.routeDial(context.Background(), param)
		require.NoError(t, err)
		defer func() { _ = conn.Close() }()

		require.Equal(t, 1, uA.count())
		require.Equal(t, 1, uB.count())
		require.Zero(t, uOther.count(), "retry must not switch to the rerouted group")
		require.Equal(t, consts.OutboundUserDefinedMin, res.OutboundIndex)
		require.EqualValues(t, 0x22, res.Mark)
		require.False(t, res.Must)
		require.Equal(t, dst.String(), res.DialTarget)
		require.True(t, res.IsDialIp)
		var call reauditControlDialCall
		if uB.count() == 1 {
			call, _ = uB.last()
		} else {
			call, _ = uA.last()
		}
		require.Equal(t, dst.String(), call.target)
	})
}

func TestReauditControlP105ChooseProxyDialerPinsRepeatedParam(t *testing.T) {
	const domain = "p105-repeat.example"
	src := netip.MustParseAddrPort("192.0.2.20:41000")
	dst := netip.MustParseAddrPort("198.51.100.20:443")

	uA := &reauditControlFuncDialer{}
	uB := &reauditControlFuncDialer{}
	a := newReviewProxyDialer("shadowsocks", "192.0.2.23:443", uA)
	b := newReviewProxyDialer("shadowsocks", "192.0.2.24:443", uB)
	t.Cleanup(func() { _ = a.Close(); _ = b.Close() })
	g := smartFaultGroup(a, b)
	t.Cleanup(func() { g.Close() })
	uDirect := &reauditControlFuncDialer{}
	direct := newReviewProxyDialer("shadowsocks", "192.0.2.25:443", uDirect)
	t.Cleanup(func() { _ = direct.Close() })
	outbounds := make([]*ob.DialerGroup, 4)
	outbounds[0] = newTestFixedOutboundGroup(direct)
	outbounds[consts.OutboundUserDefinedMin] = g
	matcher := reauditControlRoutingMatcher(t, domain,
		config_parser.Function{Name: "direct"},
		map[string]uint8{"direct": uint8(consts.OutboundDirect), "proxy": uint8(consts.OutboundUserDefinedMin)},
		"proxy",
	)
	cp := reauditControlDialPlane(t, outbounds, matcher, consts.DialMode_Domain)
	reauditControlPrimeUnknownDomain(cp, domain)

	param := &proxyDialParam{
		Outbound: consts.OutboundUserDefinedMin,
		Domain:   domain,
		Src:      src,
		Dest:     dst,
		Mark:     0x22,
		Network:  "tcp",
	}
	first, err := cp.chooseProxyDialer(param)
	require.NoError(t, err)
	require.Equal(t, consts.OutboundUserDefinedMin, first.OutboundIndex)
	require.Equal(t, dst.String(), first.DialTarget)
	require.True(t, first.IsDialIp)

	reauditControlMarkRealDomain(cp, domain)
	param.ExcludedList = append(param.ExcludedList, first.Dialer)
	second, err := cp.chooseProxyDialer(param)
	require.NoError(t, err)
	require.Equal(t, consts.OutboundUserDefinedMin, second.OutboundIndex)
	require.Same(t, g, second.Outbound)
	require.EqualValues(t, 0x22, second.Mark)
	require.False(t, second.Must)
	require.Equal(t, dst.String(), second.DialTarget)
	require.True(t, second.IsDialIp)
	require.NotSame(t, first.Dialer, second.Dialer)
}

func TestReauditControlP105UDPRetryKeepsPinnedRoute(t *testing.T) {
	const domain = "p105-udp.example"
	withReviewDefaultUdpPool(t)

	src := netip.MustParseAddrPort("192.0.2.30:53000")
	dst := netip.MustParseAddrPort("198.51.100.30:23002")
	payload := []byte{1, 2, 3, 4}
	decision := ClassifyUdpFlow(src, dst, payload)
	key := decision.FullConeNatEndpointKey()

	var cp *ControlPlane
	var dialCalls atomic.Int32
	firstDial := func(context.Context, string, string) (netproxy.Conn, error) {
		if dialCalls.Add(1) == 1 {
			reauditControlMarkRealDomain(cp, domain)
			return nil, stderrors.New("connection refused")
		}
		return &udpReuseSimulationConn{reads: make(chan scriptedPacketRead), closeCh: make(chan struct{})}, nil
	}
	uA := &reauditControlFuncDialer{fn: firstDial}
	uB := &reauditControlFuncDialer{fn: firstDial}
	a := newReviewProxyDialer("hysteria2", "192.0.2.31:443", uA)
	b := newReviewProxyDialer("hysteria2", "192.0.2.32:443", uB)
	t.Cleanup(func() { _ = a.Close(); _ = b.Close() })
	g := smartFaultGroup(a, b)
	t.Cleanup(func() { g.Close() })

	uDirect := &reauditControlFuncDialer{fn: func(context.Context, string, string) (netproxy.Conn, error) {
		return nil, stderrors.New("direct must not be dialed")
	}}
	direct := newReviewProxyDialer("hysteria2", "192.0.2.97:443", uDirect)
	t.Cleanup(func() { _ = direct.Close() })
	outbounds := make([]*ob.DialerGroup, 4)
	outbounds[0] = newTestFixedOutboundGroup(direct)
	outbounds[consts.OutboundUserDefinedMin] = g
	matcher := reauditControlRoutingMatcher(t, domain,
		config_parser.Function{Name: "direct"},
		map[string]uint8{"direct": uint8(consts.OutboundDirect), "proxy": uint8(consts.OutboundUserDefinedMin)},
		"proxy",
	)
	cp = reauditControlDialPlane(t, outbounds, matcher, consts.DialMode_Domain)
	reauditControlPrimeUnknownDomain(cp, domain)

	oldUDP := &componentdialer.NetworkType{
		L4Proto:         consts.L4ProtoStr_UDP,
		IpVersion:       consts.IpVersionStr_4,
		IsDns:           false,
		UdpHealthDomain: componentdialer.UdpHealthDomainData,
	}
	dOld, _ := newTestEndpointErrorDialer("hysteria2", "192.0.2.96:443", stderrors.New("old offline"))
	dOld.ReportUnavailableForced(oldUDP, stderrors.New("offline"))
	t.Cleanup(func() { _ = dOld.Close() })
	old := &UdpEndpoint{
		conn:                &udpReuseSimulationConn{reads: make(chan scriptedPacketRead), closeCh: make(chan struct{})},
		handler:             func(*UdpEndpoint, []byte, netip.AddrPort) error { return nil },
		lAddr:               src,
		DialTarget:          dst.String(),
		SniffedDomain:       domain,
		Outbound:            g,
		Dialer:              dOld,
		poolRef:             DefaultUdpEndpointPool,
		poolKey:             key,
		endpointNetworkType: *oldUDP,
		log:                 reviewQuietLogger(),
	}

	err := cp.handlePktWithPrefetch(payload, src, dst,
		&bpfRoutingResult{Outbound: uint8(consts.OutboundUserDefinedMin)},
		decision, old, key, true)
	require.NoError(t, err)
	require.Equal(t, 1, uA.count())
	require.Equal(t, 1, uB.count(), "UDP retry must stay in the Smart group")
	require.Zero(t, uDirect.count(), "UDP retry must not reroute to direct")
	var call reauditControlDialCall
	if uB.count() == 1 {
		call, _ = uB.last()
	} else {
		call, _ = uA.last()
	}
	require.Equal(t, dst.String(), call.target)
	magic, err := netproxy.ParseMagicNetwork(call.network)
	require.NoError(t, err)
	require.EqualValues(t, 0x100, magic.Mark)
}

func TestReauditControlP207LocalResourceErrorKeepsNodeAndEventsTCP(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "emfile", err: syscall.EMFILE},
		{name: "eaddrinuse_wrapped", err: stderrors.Join(stderrors.New("bind failed"), syscall.EADDRINUSE)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			uA := &reauditControlFuncDialer{}
			uB := &reauditControlFuncDialer{fn: func(context.Context, string, string) (netproxy.Conn, error) {
				return nil, stderrors.New("backup must not be dialed")
			}}
			a := newReviewProxyDialer("shadowsocks", "192.0.2.11:443", uA)
			b := newReviewProxyDialer("shadowsocks", "192.0.2.12:443", uB)
			t.Cleanup(func() { _ = a.Close(); _ = b.Close() })
			g := smartFaultGroup(a, b)
			t.Cleanup(func() { g.Close() })
			cp := newTestDialControlPlane(g)
			cp.log = reviewQuietLogger()
			cp.ctx = context.Background()

			param := smartFaultParam()
			seed, err := cp.chooseProxyDialer(param)
			require.NoError(t, err)
			require.NotNil(t, seed.SmartTicket)
			seed.SmartTicket.Response(5 * time.Millisecond)
			selected := seed.Dialer
			selectedIdx := reauditControlMemberIndex(g, selected)
			require.GreaterOrEqual(t, selectedIdx, 0)
			var selectedUnderlay, otherUnderlay *reauditControlFuncDialer
			if selectedIdx == 0 {
				selectedUnderlay, otherUnderlay = uA, uB
			} else {
				selectedUnderlay, otherUnderlay = uB, uA
			}
			selectedUnderlay.set(func(context.Context, string, string) (netproxy.Conn, error) {
				return nil, tc.err
			})
			otherUnderlay.set(func(context.Context, string, string) (netproxy.Conn, error) {
				return nil, stderrors.New("backup must not be dialed")
			})

			beforeStats := g.SmartStats()
			beforeEvents := len(reauditControlEvents(g))
			beforeSnap, err := g.SmartDecisions(0, 8, 8)
			require.NoError(t, err)
			require.NotEmpty(t, beforeSnap.Sites)

			_, _, err = cp.routeDial(context.Background(), param)
			require.ErrorIs(t, err, tc.err)
			require.Equal(t, 1, selectedUnderlay.count())
			require.Zero(t, otherUnderlay.count(), "local resource errors must not exclude the node")
			require.Equal(t, beforeStats["failure_samples"], g.SmartStats()["failure_samples"])
			require.Len(t, reauditControlEvents(g), beforeEvents)

			afterSnap, err := g.SmartDecisions(0, 8, 8)
			require.NoError(t, err)
			require.Len(t, afterSnap.Sites, len(beforeSnap.Sites))
			require.Equal(t, beforeSnap.Sites[0].Buckets[0].Member, afterSnap.Sites[0].Buckets[0].Member)
			require.Equal(t, beforeSnap.Sites[0].Buckets[0].Confirmed, afterSnap.Sites[0].Buckets[0].Confirmed)
			require.Equal(t, beforeSnap.Sites[0].Buckets[0].Failures, afterSnap.Sites[0].Buckets[0].Failures)
		})
	}
}

func TestReauditControlP207LocalResourceErrorKeepsNodeAndEventsUDP(t *testing.T) {
	uA := &reauditControlFuncDialer{}
	uB := &reauditControlFuncDialer{fn: func(context.Context, string, string) (netproxy.Conn, error) {
		return &udpReuseSimulationConn{reads: make(chan scriptedPacketRead), closeCh: make(chan struct{})}, nil
	}}
	a := newReviewProxyDialer("hysteria2", "192.0.2.21:443", uA)
	b := newReviewProxyDialer("hysteria2", "192.0.2.22:443", uB)
	t.Cleanup(func() { _ = a.Close(); _ = b.Close() })
	g := smartFaultGroup(a, b)
	t.Cleanup(func() { g.Close() })
	cp := newTestDialControlPlane(g)
	cp.log = reviewQuietLogger()
	cp.ctx = context.Background()

	param := smartFaultParam()
	param.Network = "udp"
	seed, err := cp.chooseProxyDialer(param)
	require.NoError(t, err)
	require.NotNil(t, seed.SmartTicket)
	seed.SmartTicket.Response(5 * time.Millisecond)
	selectedIdx := reauditControlMemberIndex(g, seed.Dialer)
	require.GreaterOrEqual(t, selectedIdx, 0)
	var selectedUnderlay, otherUnderlay *reauditControlFuncDialer
	if selectedIdx == 0 {
		selectedUnderlay, otherUnderlay = uA, uB
	} else {
		selectedUnderlay, otherUnderlay = uB, uA
	}
	selectedUnderlay.set(func(context.Context, string, string) (netproxy.Conn, error) {
		return nil, syscall.EADDRINUSE
	})
	otherUnderlay.set(func(context.Context, string, string) (netproxy.Conn, error) {
		return &udpReuseSimulationConn{reads: make(chan scriptedPacketRead), closeCh: make(chan struct{})}, nil
	})

	beforeStats := g.SmartStats()
	beforeEvents := len(reauditControlEvents(g))
	beforeSnap, err := g.SmartDecisions(2, 8, 8)
	require.NoError(t, err)
	require.NotEmpty(t, beforeSnap.Sites)

	pool := NewUdpEndpointPool()
	defer pool.Close()
	_, _, err = reviewUDPGetOrCreate(cp, pool, context.Background())
	require.ErrorIs(t, err, syscall.EADDRINUSE)
	require.Equal(t, 1, selectedUnderlay.count())
	require.Zero(t, otherUnderlay.count(), "UDP local resource errors must not exclude the node")
	require.Equal(t, beforeStats["failure_samples"], g.SmartStats()["failure_samples"])
	require.Len(t, reauditControlEvents(g), beforeEvents)

	afterSnap, err := g.SmartDecisions(2, 8, 8)
	require.NoError(t, err)
	require.Len(t, afterSnap.Sites, len(beforeSnap.Sites))
	require.Equal(t, beforeSnap.Sites[0].Buckets[2].Member, afterSnap.Sites[0].Buckets[2].Member)
	require.Equal(t, beforeSnap.Sites[0].Buckets[2].Confirmed, afterSnap.Sites[0].Buckets[2].Confirmed)
	require.Equal(t, beforeSnap.Sites[0].Buckets[2].Failures, afterSnap.Sites[0].Buckets[2].Failures)
}

func TestReauditControlP207ZeroBudgetRetryNoBackupFailureTCP(t *testing.T) {
	uA := &reauditControlFuncDialer{}
	uB := &reauditControlFuncDialer{}
	a := newReviewProxyDialer("shadowsocks", "192.0.2.41:443", uA)
	b := newReviewProxyDialer("shadowsocks", "192.0.2.42:443", uB)
	t.Cleanup(func() { _ = a.Close(); _ = b.Close() })
	g := smartFaultGroup(a, b)
	t.Cleanup(func() { g.Close() })
	cp := newTestDialControlPlane(g)
	cp.log = reviewQuietLogger()
	cp.ctx = context.Background()

	param := smartFaultParam()
	seed, err := cp.chooseProxyDialer(param)
	require.NoError(t, err)
	seed.SmartTicket.Response(5 * time.Millisecond)
	selectedIdx := reauditControlMemberIndex(g, seed.Dialer)
	require.GreaterOrEqual(t, selectedIdx, 0)
	var selectedUnderlay, otherUnderlay *reauditControlFuncDialer
	if selectedIdx == 0 {
		selectedUnderlay, otherUnderlay = uA, uB
	} else {
		selectedUnderlay, otherUnderlay = uB, uA
	}
	selectedUnderlay.set(func(context.Context, string, string) (netproxy.Conn, error) {
		return nil, stderrors.New("connection refused")
	})
	otherUnderlay.set(func(context.Context, string, string) (netproxy.Conn, error) {
		return nil, stderrors.New("backup must not be dialed")
	})

	withReviewSmartDialBudget(t, 0)
	beforeStats := g.SmartStats()
	beforeEvents := len(reauditControlEvents(g))
	beforeSnap, err := g.SmartDecisions(0, 8, 8)
	require.NoError(t, err)
	require.NotEmpty(t, beforeSnap.Sites)

	_, _, err = cp.routeDial(context.Background(), param)
	require.Error(t, err)
	require.Equal(t, 1, selectedUnderlay.count())
	require.Zero(t, otherUnderlay.count(), "zero budget must not exclude the node or select a backup")
	require.Equal(t, beforeStats["failure_samples"], g.SmartStats()["failure_samples"], "zero dial time must not record Failure")
	require.Len(t, reauditControlEvents(g), beforeEvents)
	afterSnap, err := g.SmartDecisions(0, 8, 8)
	require.NoError(t, err)
	require.Len(t, afterSnap.Sites, len(beforeSnap.Sites))
	require.Equal(t, beforeSnap.Sites[0].Buckets[0].Member, afterSnap.Sites[0].Buckets[0].Member)
	require.Equal(t, beforeSnap.Sites[0].Buckets[0].Failures, afterSnap.Sites[0].Buckets[0].Failures)
}

func TestReauditControlP207ReselectBudgetExpiryNoBackupFailureUDP(t *testing.T) {
	errConnRefused := stderrors.New("connection refused")
	uA := &reauditControlFuncDialer{}
	uB := &reauditControlFuncDialer{}
	a := newReviewProxyDialer("hysteria2", "192.0.2.51:443", uA)
	b := newReviewProxyDialer("hysteria2", "192.0.2.52:443", uB)
	t.Cleanup(func() { _ = a.Close(); _ = b.Close() })
	g := smartFaultGroup(a, b)
	t.Cleanup(func() { g.Close() })
	cp := newTestDialControlPlane(g)
	cp.log = reviewQuietLogger()
	cp.ctx = context.Background()

	param := smartFaultParam()
	param.Network = "udp"
	seed, err := cp.chooseProxyDialer(param)
	require.NoError(t, err)
	seed.SmartTicket.Response(5 * time.Millisecond)
	selectedIdx := reauditControlMemberIndex(g, seed.Dialer)
	require.GreaterOrEqual(t, selectedIdx, 0)
	var selectedUnderlay, otherUnderlay *reauditControlFuncDialer
	if selectedIdx == 0 {
		selectedUnderlay, otherUnderlay = uA, uB
	} else {
		selectedUnderlay, otherUnderlay = uB, uA
	}
	selectedUnderlay.set(func(context.Context, string, string) (netproxy.Conn, error) {
		return nil, errConnRefused
	})
	otherUnderlay.set(func(context.Context, string, string) (netproxy.Conn, error) {
		return nil, stderrors.New("backup must not be dialed")
	})

	withReviewSmartDialBudget(t, 60*time.Millisecond)
	beforeEvents := reauditControlEvents(g)
	beforeFailures := g.SmartStats()["failure_samples"]
	pool := NewUdpEndpointPool()
	defer pool.Close()
	calls := 0
	var mu sync.Mutex
	_, _, err = pool.GetOrCreate(UdpEndpointKey{Src: param.Src}, &UdpEndpointOptions{
		Ctx:     context.Background(),
		Log:     reviewQuietLogger(),
		Handler: func(*UdpEndpoint, []byte, netip.AddrPort) error { return nil },
		GetDialOption: func(ctx context.Context) (*DialOption, error) {
			mu.Lock()
			calls++
			call := calls
			mu.Unlock()
			if call > 1 {
				time.Sleep(120 * time.Millisecond)
			}
			res, err := cp.chooseProxyDialerContext(ctx, param)
			if err != nil {
				return nil, err
			}
			param.ExcludedList = append(param.ExcludedList, res.Dialer)
			return &DialOption{
				Target:      res.DialTarget,
				Dialer:      res.Dialer,
				Outbound:    res.Outbound,
				Network:     res.Network,
				NetworkType: res.SelectionNetworkTypeObj,
				SmartTicket: res.SmartTicket,
			}, nil
		},
	})
	require.Error(t, err)
	require.ErrorIs(t, err, errConnRefused)
	require.Equal(t, 1, selectedUnderlay.count())
	require.Zero(t, otherUnderlay.count(), "backup with no remaining dial time must not be dialed")
	require.EqualValues(t, beforeFailures+1, g.SmartStats()["failure_samples"], "backup with no dial time must not record Failure")
	require.Zero(t, g.SmartStats()["retries"])
	require.Equal(t, beforeEvents, reauditControlEvents(g), "expired ranking cannot emit a switch")
	snap, err := g.SmartDecisions(2, 8, 8)
	require.NoError(t, err)
	require.NotEmpty(t, snap.Sites)
	require.True(t, snap.Sites[0].Buckets[2].Confirmed)
	require.Equal(t, selectedIdx, snap.Sites[0].Buckets[2].Member)
}

func TestReauditControlP207AttemptClassificationPriority(t *testing.T) {
	parentCanceled, cancel := context.WithCancel(context.Background())
	cancel()
	require.False(t, smartDialAttemptFailed(syscall.EMFILE, true, context.Background()))
	require.False(t, smartDialAttemptFailed(syscall.EADDRINUSE, true, context.Background()))
	require.False(t, smartDialAttemptFailed(context.Canceled, true, context.Background()))
	require.False(t, smartDialAttemptFailed(stderrors.New("peer down"), true, parentCanceled))
	require.False(t, smartDialAttemptFailed(syscall.EMFILE, false, context.Background()))
	require.True(t, smartDialAttemptFailed(context.DeadlineExceeded, true, context.Background()))
	require.True(t, smartDialAttemptFailed(stderrors.New("peer down"), false, context.Background()))
}

func TestReauditControlP209OuterFamilyFallbackAttribution(t *testing.T) {
	tcp4 := &componentdialer.NetworkType{L4Proto: consts.L4ProtoStr_TCP, IpVersion: consts.IpVersionStr_4}

	t.Run("success_feedback_not_in_admission_bucket", func(t *testing.T) {
		uA := &reauditControlFuncDialer{fn: func(context.Context, string, string) (netproxy.Conn, error) {
			return &reauditSmartReplyConn{}, nil
		}}
		a := newReviewProxyDialer("shadowsocks", "192.0.2.61:443", uA)
		t.Cleanup(func() { _ = a.Close() })
		a.ReportUnavailableForced(tcp4, stderrors.New("tcp4 down"))
		g := smartFaultGroup(a)
		t.Cleanup(func() { g.Close() })
		cp := newTestDialControlPlane(g)
		cp.log = reviewQuietLogger()
		cp.ctx = context.Background()
		cp.dialMode = consts.DialMode_Ip

		param := smartFaultParam()
		param.Domain = ""
		param.Dest = netip.MustParseAddrPort("198.51.100.20:443")
		conn, res, err := cp.routeDial(context.Background(), param)
		require.NoError(t, err)
		require.NotNil(t, res)
		require.NotNil(t, res.SelectionNetworkTypeObj)
		require.Equal(t, consts.IpVersionStr_4, res.SelectionNetworkTypeObj.IpVersion, "real target family must be preserved")
		require.NotNil(t, res.AdmissionNetworkTypeObj)
		require.Equal(t, consts.IpVersionStr_6, res.AdmissionNetworkTypeObj.IpVersion)
		require.Equal(t, "198.51.100.20:443", res.DialTarget)
		require.True(t, res.IsDialIp)

		observed := res.observeTCP(context.Background(), conn)
		_, err = observed.Write([]byte("request"))
		require.NoError(t, err)
		buf := make([]byte, 8)
		_, err = observed.Read(buf)
		require.NoError(t, err)
		require.NoError(t, observed.Close())

		stats := g.SmartStats()
		require.Zero(t, stats["response_samples_tcp6"], "feedback must not pollute the admission bucket")
		require.Zero(t, stats["response_samples_tcp4"], "feedback must not pollute the target bucket when unattributable")
		require.NotZero(t, stats["missing_unknown_network"], "unattributable feedback must be recorded as missing")
		require.Zero(t, stats["response_samples"])
	})

	t.Run("failure_feedback_not_in_admission_bucket", func(t *testing.T) {
		uA := &reauditControlFuncDialer{fn: func(context.Context, string, string) (netproxy.Conn, error) {
			return nil, stderrors.New("connection refused")
		}}
		a := newReviewProxyDialer("shadowsocks", "192.0.2.62:443", uA)
		t.Cleanup(func() { _ = a.Close() })
		a.ReportUnavailableForced(tcp4, stderrors.New("tcp4 down"))
		g := smartFaultGroup(a)
		t.Cleanup(func() { g.Close() })
		cp := newTestDialControlPlane(g)
		cp.log = reviewQuietLogger()
		cp.ctx = context.Background()
		cp.dialMode = consts.DialMode_Ip

		param := smartFaultParam()
		param.Domain = ""
		param.Dest = netip.MustParseAddrPort("198.51.100.20:443")
		_, res, err := cp.routeDial(context.Background(), param)
		require.Error(t, err)
		require.NotNil(t, res)
		require.NotNil(t, res.SelectionNetworkTypeObj)
		require.Equal(t, consts.IpVersionStr_4, res.SelectionNetworkTypeObj.IpVersion)
		require.NotNil(t, res.AdmissionNetworkTypeObj)
		require.Equal(t, consts.IpVersionStr_6, res.AdmissionNetworkTypeObj.IpVersion)

		stats := g.SmartStats()
		require.Zero(t, stats["failure_samples"], "failure must not be attributed to the wrong bucket")
		require.NotZero(t, stats["missing_unknown_network"])
		snap, err := g.SmartDecisions(1, 8, 8)
		require.NoError(t, err)
		for _, site := range snap.Sites {
			require.False(t, site.Buckets[1].Present, "tcp6 bucket must not learn from a tcp4 target")
		}
	})
}

type reauditSmartReplyConn struct {
	mu       sync.Mutex
	readDone bool
	closed   bool
}

func (c *reauditSmartReplyConn) Read(b []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.readDone && len(b) > 0 {
		c.readDone = true
		b[0] = 'r'
		return 1, nil
	}
	return 0, io.EOF
}

func (c *reauditSmartReplyConn) Write(b []byte) (int, error) { return len(b), nil }
func (c *reauditSmartReplyConn) Close() error {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	return nil
}
func (c *reauditSmartReplyConn) LocalAddr() net.Addr              { return nil }
func (c *reauditSmartReplyConn) RemoteAddr() net.Addr             { return nil }
func (c *reauditSmartReplyConn) SetDeadline(time.Time) error      { return nil }
func (c *reauditSmartReplyConn) SetReadDeadline(time.Time) error  { return nil }
func (c *reauditSmartReplyConn) SetWriteDeadline(time.Time) error { return nil }

func TestReauditControlP302SmartUDPTerminalDialErrorCountsOnce(t *testing.T) {
	newPacketConn := func() netproxy.Conn {
		return &udpReuseSimulationConn{reads: make(chan scriptedPacketRead), closeCh: make(chan struct{})}
	}

	t.Run("fixed_node", func(t *testing.T) {
		uA := &reauditControlFuncDialer{fn: func(context.Context, string, string) (netproxy.Conn, error) {
			return nil, io.ErrUnexpectedEOF
		}}
		uB := &reauditControlFuncDialer{fn: func(context.Context, string, string) (netproxy.Conn, error) {
			return newPacketConn(), nil
		}}
		a := newReviewProxyDialer("hysteria2", "192.0.2.71:443", uA)
		b := newReviewProxyDialer("hysteria2", "192.0.2.72:443", uB)
		t.Cleanup(func() { _ = a.Close(); _ = b.Close() })
		g := smartFaultGroup(a, b)
		t.Cleanup(func() { g.Close() })
		counters := &ob.Counters{}
		g.SetCounters(counters)
		_, err := g.SetOverride(ob.SelectionNetworkUDP, 0)
		require.NoError(t, err)
		cp := newTestDialControlPlane(g)
		cp.log = reviewQuietLogger()
		cp.ctx = context.Background()
		pool := NewUdpEndpointPool()
		defer pool.Close()

		_, _, err = reviewUDPGetOrCreate(cp, pool, context.Background())
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		require.Equal(t, 1, uA.count())
		require.Zero(t, uB.count())
		require.EqualValues(t, 1, counters.Errors())
	})

	t.Run("budget_exhausted", func(t *testing.T) {
		withReviewSmartDialBudget(t, 60*time.Millisecond)
		slowDial := func(ctx context.Context, _ string, _ string) (netproxy.Conn, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		uA := &reauditControlFuncDialer{fn: slowDial}
		uB := &reauditControlFuncDialer{fn: slowDial}
		a := newReviewProxyDialer("hysteria2", "192.0.2.73:443", uA)
		b := newReviewProxyDialer("hysteria2", "192.0.2.74:443", uB)
		t.Cleanup(func() { _ = a.Close(); _ = b.Close() })
		g := smartFaultGroup(a, b)
		t.Cleanup(func() { g.Close() })
		counters := &ob.Counters{}
		g.SetCounters(counters)
		cp := newTestDialControlPlane(g)
		cp.log = reviewQuietLogger()
		cp.ctx = context.Background()
		pool := NewUdpEndpointPool()
		defer pool.Close()

		_, _, err := reviewUDPGetOrCreate(cp, pool, context.Background())
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, 1, uA.count()+uB.count())
		require.EqualValues(t, 1, counters.Errors())
	})

	t.Run("three_candidates_all_fail", func(t *testing.T) {
		uA := &reauditControlFuncDialer{fn: func(context.Context, string, string) (netproxy.Conn, error) {
			return nil, io.ErrUnexpectedEOF
		}}
		uB := &reauditControlFuncDialer{fn: func(context.Context, string, string) (netproxy.Conn, error) {
			return nil, io.ErrUnexpectedEOF
		}}
		uC := &reauditControlFuncDialer{fn: func(context.Context, string, string) (netproxy.Conn, error) {
			return nil, io.ErrUnexpectedEOF
		}}
		a := newReviewProxyDialer("hysteria2", "192.0.2.75:443", uA)
		b := newReviewProxyDialer("hysteria2", "192.0.2.76:443", uB)
		c := newReviewProxyDialer("hysteria2", "192.0.2.77:443", uC)
		t.Cleanup(func() { _ = a.Close(); _ = b.Close(); _ = c.Close() })
		g := smartFaultGroup(a, b, c)
		t.Cleanup(func() { g.Close() })
		counters := &ob.Counters{}
		g.SetCounters(counters)
		cp := newTestDialControlPlane(g)
		cp.log = reviewQuietLogger()
		cp.ctx = context.Background()
		pool := NewUdpEndpointPool()
		defer pool.Close()

		_, _, err := reviewUDPGetOrCreate(cp, pool, context.Background())
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		require.Equal(t, 1, uA.count())
		require.Equal(t, 1, uB.count())
		require.Equal(t, 1, uC.count())
		require.EqualValues(t, 2, g.SmartStats()["retries"])
		require.EqualValues(t, 1, counters.Errors())
	})

	t.Run("successful_fallback_zero_errors", func(t *testing.T) {
		var calls atomic.Int32
		dial := func(context.Context, string, string) (netproxy.Conn, error) {
			if calls.Add(1) == 1 {
				return nil, io.ErrUnexpectedEOF
			}
			return newPacketConn(), nil
		}
		uA := &reauditControlFuncDialer{fn: dial}
		uB := &reauditControlFuncDialer{fn: dial}
		a := newReviewProxyDialer("hysteria2", "192.0.2.78:443", uA)
		b := newReviewProxyDialer("hysteria2", "192.0.2.79:443", uB)
		t.Cleanup(func() { _ = a.Close(); _ = b.Close() })
		g := smartFaultGroup(a, b)
		t.Cleanup(func() { g.Close() })
		counters := &ob.Counters{}
		g.SetCounters(counters)
		cp := newTestDialControlPlane(g)
		cp.log = reviewQuietLogger()
		cp.ctx = context.Background()
		pool := NewUdpEndpointPool()
		defer pool.Close()

		ue, _, err := reviewUDPGetOrCreate(cp, pool, context.Background())
		require.NoError(t, err)
		require.NotNil(t, ue)
		require.Equal(t, 2, uA.count()+uB.count())
		require.Equal(t, 1, uA.count())
		require.Equal(t, 1, uB.count())
		require.Zero(t, counters.Errors())
	})

	t.Run("retry_selection_failure_not_double_counted", func(t *testing.T) {
		withReviewDefaultUdpPool(t)
		uA := &reauditControlFuncDialer{fn: func(context.Context, string, string) (netproxy.Conn, error) {
			return nil, io.ErrUnexpectedEOF
		}}
		uB := &reauditControlFuncDialer{fn: func(context.Context, string, string) (netproxy.Conn, error) {
			return nil, io.ErrUnexpectedEOF
		}}
		a := newReviewProxyDialer("hysteria2", "192.0.2.80:443", uA)
		b := newReviewProxyDialer("hysteria2", "192.0.2.81:443", uB)
		t.Cleanup(func() { _ = a.Close(); _ = b.Close() })
		g := smartFaultGroup(a, b)
		t.Cleanup(func() { g.Close() })
		registry := ob.NewCounterRegistry()
		cp := newUdpReuseSimulationControlPlane(g)
		cp.attachOutboundCounters(registry)
		counters := g.Counters()
		require.NotNil(t, counters)

		src := netip.MustParseAddrPort("192.0.2.82:53001")
		dst := netip.MustParseAddrPort("198.51.100.82:23002")
		payload := []byte{1, 2, 3, 4}
		_ = cp.handlePktWithPrefetch(payload, src, dst,
			&bpfRoutingResult{Outbound: uint8(consts.OutboundUserDefinedMin)},
			ClassifyUdpFlow(src, dst, payload), nil, UdpEndpointKey{}, false)
		require.Equal(t, 1, uA.count())
		require.Equal(t, 1, uB.count())
		require.EqualValues(t, 1, counters.Errors(), "retry selection failure must be counted once at the terminal exit")
	})
}
