package control

import (
	"context"
	"io"
	"net/netip"
	"syscall"
	"testing"
	"time"

	"github.com/daeuniverse/dae/common/consts"
	ob "github.com/daeuniverse/dae/component/outbound"
	"github.com/daeuniverse/dae/component/outbound/dialer"
	"github.com/sirupsen/logrus"
)

func smartFaultGroup(ds ...*dialer.Dialer) *ob.DialerGroup {
	logger := logrus.New()
	logger.SetOutput(io.Discard)
	ann := make([]*dialer.Annotation, len(ds))
	for i := range ann {
		ann[i] = &dialer.Annotation{}
	}
	return ob.NewDialerGroup(&dialer.GlobalOption{Log: logger, CheckInterval: time.Second}, "smart-fault", ds, ann, ob.DialerSelectionPolicy{Policy: consts.DialerSelectionPolicy_Smart}, func(bool, *dialer.NetworkType, bool) {})
}
func smartFaultParam() *proxyDialParam {
	return &proxyDialParam{Outbound: consts.OutboundUserDefinedMin, Src: netip.MustParseAddrPort("192.0.2.10:1234"), Dest: netip.MustParseAddrPort("198.51.100.20:443"), Domain: "example.com", Network: "tcp"}
}
func TestSmartRouteDialTriesTwoDistinctCandidates(t *testing.T) {
	a, ua := newTestEndpointErrorDialer("shadowsocks", "192.0.2.1:443", io.ErrUnexpectedEOF)
	b, ub := newTestEndpointErrorDialer("shadowsocks", "192.0.2.2:443", io.ErrUnexpectedEOF)
	g := smartFaultGroup(a, b)
	defer g.Close()
	cp := newTestDialControlPlane(g)
	_, _, err := cp.routeDial(context.Background(), smartFaultParam())
	if g.SmartStats()["retries"] != 1 {
		t.Fatal(g.SmartStats())
	}
	if err == nil || ua.calls.Load() != 1 || ub.calls.Load() != 1 {
		t.Fatalf("err=%v calls=%d,%d", err, ua.calls.Load(), ub.calls.Load())
	}
}
func TestSmartRouteDialHonorsPinAndCancellation(t *testing.T) {
	a, ua := newTestEndpointErrorDialer("shadowsocks", "192.0.2.1:443", context.Canceled)
	b, ub := newTestEndpointErrorDialer("shadowsocks", "192.0.2.2:443", context.Canceled)
	g := smartFaultGroup(a, b)
	defer g.Close()
	if _, err := g.SetOverride(ob.SelectionNetworkTCP, 0); err != nil {
		t.Fatal(err)
	}
	cp := newTestDialControlPlane(g)
	_, _, err := cp.routeDial(context.Background(), smartFaultParam())
	if err != context.Canceled || ua.calls.Load() != 1 || ub.calls.Load() != 0 {
		t.Fatalf("err=%v calls=%d,%d", err, ua.calls.Load(), ub.calls.Load())
	}
}
func TestSmartDNSDoesNotCreateLearningTicket(t *testing.T) {
	a, _ := newTestEndpointErrorDialer("shadowsocks", "192.0.2.1:443", io.EOF)
	g := smartFaultGroup(a)
	defer g.Close()
	cp := newTestDialControlPlane(g)
	p := smartFaultParam()
	p.Dest = netip.MustParseAddrPort("198.51.100.20:53")
	res, err := cp.chooseProxyDialer(p)
	if err != nil {
		t.Fatal(err)
	}
	if res.SmartTicket != nil {
		t.Fatal("DNS created learning ticket")
	}
}

func TestSmartRouteDialTriesThreeDistinctCandidates(t *testing.T) {
	a, ua := newTestEndpointErrorDialer("shadowsocks", "192.0.2.1:443", io.ErrUnexpectedEOF)
	b, ub := newTestEndpointErrorDialer("shadowsocks", "192.0.2.2:443", io.ErrUnexpectedEOF)
	c, uc := newTestEndpointErrorDialer("shadowsocks", "192.0.2.3:443", io.ErrUnexpectedEOF)
	g := smartFaultGroup(a, b, c)
	defer g.Close()
	cp := newTestDialControlPlane(g)
	_, _, err := cp.routeDial(context.Background(), smartFaultParam())
	if err == nil || ua.calls.Load() != 1 || ub.calls.Load() != 1 || uc.calls.Load() != 1 {
		t.Fatalf("err=%v calls=%d,%d,%d", err, ua.calls.Load(), ub.calls.Load(), uc.calls.Load())
	}
	if g.SmartStats()["retries"] != 2 {
		t.Fatal(g.SmartStats())
	}
}

func TestSmartUDPDialFailureTriesTwoDistinctCandidates(t *testing.T) {
	a, ua := newTestEndpointErrorDialer("shadowsocks", "192.0.2.1:443", io.ErrUnexpectedEOF)
	b, ub := newTestEndpointErrorDialer("shadowsocks", "192.0.2.2:443", io.ErrUnexpectedEOF)
	g := smartFaultGroup(a, b)
	defer g.Close()
	cp := newTestDialControlPlane(g)
	pool := NewUdpEndpointPool()
	defer pool.Close()
	param := smartFaultParam()
	param.Network = "udp"
	_, _, err := pool.GetOrCreate(UdpEndpointKey{Src: param.Src}, &UdpEndpointOptions{
		Ctx: context.Background(), Log: logrus.New(), Handler: func(*UdpEndpoint, []byte, netip.AddrPort) error { return nil },
		GetDialOption: func(context.Context) (*DialOption, error) {
			res, err := cp.chooseProxyDialer(param)
			if err != nil {
				return nil, err
			}
			param.ExcludedList = append(param.ExcludedList, res.Dialer)
			return &DialOption{Target: res.DialTarget, Dialer: res.Dialer, Outbound: res.Outbound, Network: res.Network, NetworkType: res.SelectionNetworkTypeObj, SmartTicket: res.SmartTicket}, nil
		},
	})
	if err == nil || ua.calls.Load() != 1 || ub.calls.Load() != 1 {
		t.Fatalf("err=%v calls=%d,%d", err, ua.calls.Load(), ub.calls.Load())
	}
}

func TestSmartUDPDialFailureTriesThreeDistinctCandidates(t *testing.T) {
	a, ua := newTestEndpointErrorDialer("shadowsocks", "192.0.2.1:443", io.ErrUnexpectedEOF)
	b, ub := newTestEndpointErrorDialer("shadowsocks", "192.0.2.2:443", io.ErrUnexpectedEOF)
	c, uc := newTestEndpointErrorDialer("shadowsocks", "192.0.2.3:443", io.ErrUnexpectedEOF)
	g := smartFaultGroup(a, b, c)
	defer g.Close()
	cp := newTestDialControlPlane(g)
	pool := NewUdpEndpointPool()
	defer pool.Close()
	param := smartFaultParam()
	param.Network = "udp"
	_, _, err := pool.GetOrCreate(UdpEndpointKey{Src: param.Src}, &UdpEndpointOptions{
		Ctx: context.Background(), Log: logrus.New(), Handler: func(*UdpEndpoint, []byte, netip.AddrPort) error { return nil },
		GetDialOption: func(context.Context) (*DialOption, error) {
			res, err := cp.chooseProxyDialer(param)
			if err != nil {
				return nil, err
			}
			param.ExcludedList = append(param.ExcludedList, res.Dialer)
			return &DialOption{Target: res.DialTarget, Dialer: res.Dialer, Outbound: res.Outbound, Network: res.Network, NetworkType: res.SelectionNetworkTypeObj, SmartTicket: res.SmartTicket}, nil
		},
	})
	if err == nil || ua.calls.Load() != 1 || ub.calls.Load() != 1 || uc.calls.Load() != 1 || g.SmartStats()["retries"] != 2 {
		t.Fatalf("err=%v calls=%d,%d,%d stats=%v", err, ua.calls.Load(), ub.calls.Load(), uc.calls.Load(), g.SmartStats())
	}
}

type smartPartialUDPConn struct{ *udpReuseSimulationConn }

func (c *smartPartialUDPConn) WriteTo(b []byte, _ string) (int, error) {
	c.writeCalls.Add(1)
	return len(b) / 2, io.ErrUnexpectedEOF
}
func TestSmartUDPPartialWriteIsNotReplayed(t *testing.T) {
	old := DefaultUdpEndpointPool
	DefaultUdpEndpointPool = NewUdpEndpointPool()
	defer func() { DefaultUdpEndpointPool.Close(); DefaultUdpEndpointPool = old }()
	raw := &smartPartialUDPConn{&udpReuseSimulationConn{reads: make(chan scriptedPacketRead), closeCh: make(chan struct{})}}
	a, ua := newCountingProxyEndpointDialer("hysteria2", "192.0.2.1:443", raw)
	b, ub := newCountingProxyEndpointDialer("hysteria2", "192.0.2.2:443", raw)
	g := smartFaultGroup(a, b)
	defer g.Close()
	cp := newUdpReuseSimulationControlPlane(g)
	src := netip.MustParseAddrPort("192.0.2.10:1234")
	dst := netip.MustParseAddrPort("198.51.100.20:23002")
	payload := []byte{1, 2, 3, 4}
	err := cp.handlePktWithPrefetch(payload, src, dst, &bpfRoutingResult{Outbound: uint8(consts.OutboundUserDefinedMin)}, ClassifyUdpFlow(src, dst, payload), nil, UdpEndpointKey{}, false)
	if err != nil {
		t.Fatal(err)
	}
	if raw.writeCalls.Load() != 1 || ua.calls.Load()+ub.calls.Load() != 1 {
		t.Fatalf("writes=%d dials=%d,%d", raw.writeCalls.Load(), ua.calls.Load(), ub.calls.Load())
	}
}

func TestSmartSelectionSiteIdentity(t *testing.T) {
	if got := smartSelectionSite("example.com", netip.MustParseAddrPort("203.0.113.9:443")); got != "example.com" {
		t.Fatalf("domain changed: %q", got)
	}
	if got := smartSelectionSite("", netip.MustParseAddrPort("203.0.113.9:443")); got != "ip:203.0.113.9" {
		t.Fatalf("ipv4 site = %q", got)
	}
	if got := smartSelectionSite("", netip.MustParseAddrPort("[2001:db8::1]:443")); got != "ip:2001:db8::1" {
		t.Fatalf("ipv6 site = %q", got)
	}
	if got := smartSelectionSite("", netip.AddrPort{}); got != "" {
		t.Fatalf("invalid dst site = %q", got)
	}
}

func TestSmartLocalErrorsDoNotPenalizeNodes(t *testing.T) {
	for _, err := range []error{syscall.EMFILE, syscall.ENOMEM, syscall.ENOBUFS, syscall.ENETUNREACH, context.Canceled} {
		if smartPeerError(err) {
			t.Fatal(err)
		}
	}
}
