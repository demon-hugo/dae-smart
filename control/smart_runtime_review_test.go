/*
 * SPDX-License-Identifier: AGPL-3.0-only
 * Copyright (c) 2026, daeuniverse Organization <dae@v2raya.org>
 */

package control

import (
	"context"
	stderrors "errors"
	"fmt"
	"io"
	"net/netip"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/daeuniverse/dae/common/consts"
	ob "github.com/daeuniverse/dae/component/outbound"
	componentdialer "github.com/daeuniverse/dae/component/outbound/dialer"
	"github.com/daeuniverse/dae/config"
	D "github.com/daeuniverse/outbound/dialer"
	"github.com/daeuniverse/outbound/netproxy"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func reviewQuietLogger() *logrus.Logger {
	log := logrus.New()
	log.SetOutput(io.Discard)
	return log
}

func withReviewDefaultUdpPool(t *testing.T) *UdpEndpointPool {
	t.Helper()
	old := DefaultUdpEndpointPool
	pool := NewUdpEndpointPool()
	DefaultUdpEndpointPool = pool
	t.Cleanup(func() {
		DefaultUdpEndpointPool = old
		pool.Reset()
		pool.Close()
	})
	return pool
}

func newReviewProxyDialer(protocol, address string, underlay netproxy.Dialer) *componentdialer.Dialer {
	return componentdialer.NewDialerContext(context.Background(),
		underlay,
		&componentdialer.GlobalOption{
			Log:           reviewQuietLogger(),
			CheckInterval: time.Second,
		},
		componentdialer.InstanceOption{DisableCheck: true},
		&componentdialer.Property{
			Property: D.Property{
				Name:     protocol,
				Address:  address,
				Protocol: protocol,
			},
		},
	)
}

func insertReviewPooledUdpEndpoint(pool *UdpEndpointPool, key UdpEndpointKey, ue *UdpEndpoint) {
	shard := pool.shardFor(key)
	shard.mu.Lock()
	shard.pool[key] = ue
	shard.mu.Unlock()
}

func newReviewStaleUdpEndpoint(pool *UdpEndpointPool, key UdpEndpointKey, src, dst netip.AddrPort, g *ob.DialerGroup, d *componentdialer.Dialer, conn netproxy.PacketConn, sniffed string, owner udpConnStateOwner) *UdpEndpoint {
	ue := &UdpEndpoint{
		conn:              conn,
		lAddr:             src,
		DialTarget:        dst.String(),
		SniffedDomain:     sniffed,
		Outbound:          g,
		Dialer:            d,
		poolRef:           pool,
		poolKey:           key,
		udpConnStateOwner: owner,
		log:               reviewQuietLogger(),
	}
	if owner != nil {
		ue.TrackUdpConnStateTuplePair(src, dst)
	}
	ue.hasReply.Store(true)
	stale := time.Now().Add(-2 * ue.sendStaleTimeout()).UnixNano()
	ue.lastSendNano.Store(stale)
	ue.lastReplyNano.Store(stale)
	return ue
}

func TestReviewSmartUDPStaleRebuildFastPathDeliversExactlyOnce(t *testing.T) {
	pool := withReviewDefaultUdpPool(t)

	oldConn := &udpReuseSimulationConn{reads: make(chan scriptedPacketRead), closeCh: make(chan struct{})}
	newConn := &udpReuseSimulationConn{reads: make(chan scriptedPacketRead), closeCh: make(chan struct{})}
	d, underlay := newCountingProxyEndpointDialer("hysteria2", "proxy.example:443", newConn)
	g := smartFaultGroup(d)
	defer g.Close()
	cp := newUdpReuseSimulationControlPlane(g)

	src := mustParseAddrPort("192.0.2.10:1234")
	dst := mustParseAddrPort("198.51.100.20:23002")
	payload := []byte{1, 2, 3, 4}
	decision := ClassifyUdpFlow(src, dst, payload)
	key := decision.FullConeNatEndpointKey()
	old := newReviewStaleUdpEndpoint(pool, key, src, dst, g, d, oldConn, "example.com", nil)
	insertReviewPooledUdpEndpoint(pool, key, old)

	err := cp.handlePktWithPrefetch(payload, src, dst, &bpfRoutingResult{Outbound: uint8(consts.OutboundUserDefinedMin)}, decision, nil, UdpEndpointKey{}, false)
	require.NoError(t, err)
	require.Zero(t, oldConn.writeCalls.Load(), "stale endpoint must not receive the first packet")
	require.EqualValues(t, 1, underlay.calls.Load(), "stale fast-path endpoint must be redialed")
	require.EqualValues(t, 1, newConn.writeCalls.Load(), "first packet must be delivered exactly once to the replacement")
}

func TestReviewSmartUDPStaleRebuildSlowPathDeliversExactlyOnce(t *testing.T) {
	pool := withReviewDefaultUdpPool(t)

	oldConn := &udpReuseSimulationConn{reads: make(chan scriptedPacketRead), closeCh: make(chan struct{})}
	newConn := &udpReuseSimulationConn{reads: make(chan scriptedPacketRead), closeCh: make(chan struct{})}
	d, underlay := newCountingProxyEndpointDialer("hysteria2", "proxy.example:443", newConn)
	g := smartFaultGroup(d)
	defer g.Close()
	cp := newUdpReuseSimulationControlPlane(g)

	src := mustParseAddrPort("192.0.2.11:1235")
	dst := mustParseAddrPort("198.51.100.21:23002")
	payload := []byte{5, 6, 7, 8}
	decision := ClassifyUdpFlow(src, dst, payload)
	key := decision.FullConeNatEndpointKey()
	old := newReviewStaleUdpEndpoint(pool, key, src, dst, g, d, oldConn, "", nil)
	insertReviewPooledUdpEndpoint(pool, key, old)

	err := cp.handlePktWithPrefetch(payload, src, dst, &bpfRoutingResult{Outbound: uint8(consts.OutboundUserDefinedMin)}, decision, nil, UdpEndpointKey{}, false)
	require.NoError(t, err)
	require.Zero(t, oldConn.writeCalls.Load(), "stale endpoint must not receive the first packet")
	require.EqualValues(t, 1, underlay.calls.Load(), "stale slow-path endpoint must be redialed")
	require.EqualValues(t, 1, newConn.writeCalls.Load(), "first packet must be delivered exactly once to the replacement")
	replacement, ok := pool.Get(key)
	require.True(t, ok)
	require.NotSame(t, old, replacement)
	require.EqualValues(t, 1, newConn.writeCalls.Load(), "replacement must not replay the datagram")
}

type reviewBlockingUDPUnderlay struct {
	started chan struct{}
	release <-chan struct{}
	conn    netproxy.Conn
	calls   atomic.Int32
	once    sync.Once
}

func (d *reviewBlockingUDPUnderlay) DialContext(context.Context, string, string) (netproxy.Conn, error) {
	d.calls.Add(1)
	d.once.Do(func() { close(d.started) })
	<-d.release
	return d.conn, nil
}

func TestReviewSmartUDPStaleRebuildHoldsConnStatePinUntilReplacement(t *testing.T) {
	pool := withReviewDefaultUdpPool(t)
	manager := NewSessionManager(context.Background())
	t.Cleanup(func() { _ = manager.Close() })

	oldConn := &udpReuseSimulationConn{reads: make(chan scriptedPacketRead), closeCh: make(chan struct{})}
	newConn := &udpReuseSimulationConn{reads: make(chan scriptedPacketRead), closeCh: make(chan struct{})}
	started := make(chan struct{})
	release := make(chan struct{})
	underlay := &reviewBlockingUDPUnderlay{started: started, release: release, conn: newConn}
	d := newReviewProxyDialer("hysteria2", "proxy.example:443", underlay)
	t.Cleanup(func() { _ = d.Close() })
	g := smartFaultGroup(d)
	defer g.Close()
	cp := newUdpReuseSimulationControlPlane(g)
	cp.sessionManager = manager

	src := mustParseAddrPort("192.0.2.12:1236")
	dst := mustParseAddrPort("198.51.100.22:23002")
	payload := []byte{9, 10, 11, 12}
	decision := ClassifyUdpFlow(src, dst, payload)
	key := decision.FullConeNatEndpointKey()
	old := newReviewStaleUdpEndpoint(pool, key, src, dst, g, d, oldConn, "", manager)
	insertReviewPooledUdpEndpoint(pool, key, old)

	keys := []bpfTuplesKey{
		bpfTuplesKeyFromAddrPorts(src, dst, uint8(unix.IPPROTO_UDP)),
		bpfTuplesKeyFromAddrPorts(dst, src, uint8(unix.IPPROTO_UDP)),
	}
	done := make(chan error, 1)
	go func() {
		done <- cp.handlePktWithPrefetch(payload, src, dst, &bpfRoutingResult{Outbound: uint8(consts.OutboundUserDefinedMin)}, decision, nil, UdpEndpointKey{}, false)
	}()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("replacement dial was not attempted; stale first packet was likely swallowed")
	}
	for _, key := range keys {
		if got := pinnedUDPRefs(manager, key); got != 1 {
			t.Fatalf("pin refs while redialing for %+v = %d, want 1", key, got)
		}
	}
	close(release)
	require.NoError(t, <-done)
	require.EqualValues(t, 1, newConn.writeCalls.Load())
	for _, key := range keys {
		if got := pinnedUDPRefs(manager, key); got != 1 {
			t.Fatalf("pin refs after replacement handover for %+v = %d, want 1", key, got)
		}
	}

	pool.Reset()
	for _, key := range keys {
		if got := pinnedUDPRefs(manager, key); got != 0 {
			t.Fatalf("pin refs after closing replacement for %+v = %d, want 0", key, got)
		}
	}
}

func withReviewSmartDialBudget(t *testing.T, budget time.Duration) {
	t.Helper()
	old := smartDialBudget
	smartDialBudget = budget
	t.Cleanup(func() { smartDialBudget = old })
}

func TestReviewSmartTCPDialBudgetTimeoutRecordsFailure(t *testing.T) {
	withReviewSmartDialBudget(t, 120*time.Millisecond)
	a, _ := newTestEndpointErrorDialer("shadowsocks", "192.0.2.1:443", io.ErrUnexpectedEOF)
	b, _ := newTestEndpointErrorDialer("shadowsocks", "192.0.2.2:443", io.ErrUnexpectedEOF)
	var calls atomic.Int32
	dial := smartDialFunc(func(ctx context.Context) (netproxy.Conn, error) {
		calls.Add(1)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	a.Dialer, b.Dialer = dial, dial
	g := smartFaultGroup(a, b)
	defer g.Close()
	cp := newTestDialControlPlane(g)

	_, _, err := cp.routeDial(context.Background(), smartFaultParam())
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.EqualValues(t, 1, calls.Load(), "budget exhaustion must not retry")
	require.EqualValues(t, 1, g.SmartStats()["failure_samples"], "Smart's own exhausted budget must record Failure")
	require.Zero(t, g.SmartStats()["retries"])
}

func TestReviewSmartTCPDialParentCancellationDoesNotRecordFailure(t *testing.T) {
	withReviewSmartDialBudget(t, time.Second)
	a, _ := newTestEndpointErrorDialer("shadowsocks", "192.0.2.1:443", io.ErrUnexpectedEOF)
	b, _ := newTestEndpointErrorDialer("shadowsocks", "192.0.2.2:443", io.ErrUnexpectedEOF)
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	var calls atomic.Int32
	dial := smartDialFunc(func(ctx context.Context) (netproxy.Conn, error) {
		calls.Add(1)
		cancel()
		<-ctx.Done()
		return nil, ctx.Err()
	})
	a.Dialer, b.Dialer = dial, dial
	g := smartFaultGroup(a, b)
	defer g.Close()
	cp := newTestDialControlPlane(g)

	_, _, err := cp.routeDial(parent, smartFaultParam())
	require.ErrorIs(t, err, context.Canceled)
	require.EqualValues(t, 1, calls.Load())
	require.Zero(t, g.SmartStats()["failure_samples"])
	require.Zero(t, g.SmartStats()["retries"])
}

func TestReviewSmartTCPDialBackupResidualBudgetTimeoutRecordsFailure(t *testing.T) {
	withReviewSmartDialBudget(t, 600*time.Millisecond)
	a, _ := newTestEndpointErrorDialer("shadowsocks", "192.0.2.1:443", nil)
	b, _ := newTestEndpointErrorDialer("shadowsocks", "192.0.2.2:443", nil)
	c, _ := newTestEndpointErrorDialer("shadowsocks", "192.0.2.3:443", nil)
	preferredErr := stderrors.New("preferred failed")
	var calls atomic.Int32
	dial := smartDialFunc(func(ctx context.Context) (netproxy.Conn, error) {
		switch calls.Add(1) {
		case 1:
			select {
			case <-time.After(300 * time.Millisecond):
				return nil, preferredErr
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		case 2:
			<-ctx.Done()
			return nil, ctx.Err()
		default:
			return nil, stderrors.New("unexpected retry past Smart budget")
		}
	})
	a.Dialer, b.Dialer, c.Dialer = dial, dial, dial
	g := smartFaultGroup(a, b, c)
	defer g.Close()
	cp := newTestDialControlPlane(g)

	_, _, err := cp.routeDial(context.Background(), smartFaultParam())
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.EqualValues(t, 2, calls.Load(), "backup timeout must stop at the shared budget")
	require.EqualValues(t, 2, g.SmartStats()["failure_samples"], "backup timed out on Smart's residual budget and must record Failure")
	require.EqualValues(t, 1, g.SmartStats()["retries"])
}

func reviewUDPGetOrCreate(cp *ControlPlane, pool *UdpEndpointPool, parent context.Context) (*UdpEndpoint, bool, error) {
	param := smartFaultParam()
	param.Network = "udp"
	return pool.GetOrCreate(UdpEndpointKey{Src: param.Src}, &UdpEndpointOptions{
		Ctx:     parent,
		Log:     reviewQuietLogger(),
		Handler: func(*UdpEndpoint, []byte, netip.AddrPort) error { return nil },
		GetDialOption: func(ctx context.Context) (*DialOption, error) {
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
}

func TestReviewSmartUDPDialBudgetTimeoutRecordsFailure(t *testing.T) {
	withReviewSmartDialBudget(t, 120*time.Millisecond)
	a, _ := newTestEndpointErrorDialer("shadowsocks", "192.0.2.1:443", io.ErrUnexpectedEOF)
	b, _ := newTestEndpointErrorDialer("shadowsocks", "192.0.2.2:443", io.ErrUnexpectedEOF)
	var calls atomic.Int32
	dial := smartDialFunc(func(ctx context.Context) (netproxy.Conn, error) {
		calls.Add(1)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	a.Dialer, b.Dialer = dial, dial
	g := smartFaultGroup(a, b)
	defer g.Close()
	cp := newTestDialControlPlane(g)
	pool := NewUdpEndpointPool()
	defer pool.Close()

	_, _, err := reviewUDPGetOrCreate(cp, pool, context.Background())
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.EqualValues(t, 1, calls.Load(), "budget exhaustion must not retry")
	require.EqualValues(t, 1, g.SmartStats()["failure_samples"], "Smart's own exhausted budget must record Failure")
	require.Zero(t, g.SmartStats()["retries"])
}

func TestReviewSmartUDPDialParentCancellationDoesNotRecordFailure(t *testing.T) {
	withReviewSmartDialBudget(t, time.Second)
	a, _ := newTestEndpointErrorDialer("shadowsocks", "192.0.2.1:443", io.ErrUnexpectedEOF)
	b, _ := newTestEndpointErrorDialer("shadowsocks", "192.0.2.2:443", io.ErrUnexpectedEOF)
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	var calls atomic.Int32
	dial := smartDialFunc(func(ctx context.Context) (netproxy.Conn, error) {
		calls.Add(1)
		cancel()
		<-ctx.Done()
		return nil, ctx.Err()
	})
	a.Dialer, b.Dialer = dial, dial
	g := smartFaultGroup(a, b)
	defer g.Close()
	cp := newTestDialControlPlane(g)
	pool := NewUdpEndpointPool()
	defer pool.Close()

	_, _, err := reviewUDPGetOrCreate(cp, pool, parent)
	require.ErrorIs(t, err, context.Canceled)
	require.EqualValues(t, 1, calls.Load())
	require.Zero(t, g.SmartStats()["failure_samples"])
	require.Zero(t, g.SmartStats()["retries"])
}

func TestReviewSmartUDPDialBackupResidualBudgetTimeoutRecordsFailure(t *testing.T) {
	withReviewSmartDialBudget(t, 600*time.Millisecond)
	a, _ := newTestEndpointErrorDialer("shadowsocks", "192.0.2.1:443", nil)
	b, _ := newTestEndpointErrorDialer("shadowsocks", "192.0.2.2:443", nil)
	c, _ := newTestEndpointErrorDialer("shadowsocks", "192.0.2.3:443", nil)
	preferredErr := stderrors.New("preferred failed")
	var calls atomic.Int32
	dial := smartDialFunc(func(ctx context.Context) (netproxy.Conn, error) {
		switch calls.Add(1) {
		case 1:
			select {
			case <-time.After(300 * time.Millisecond):
				return nil, preferredErr
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		case 2:
			<-ctx.Done()
			return nil, ctx.Err()
		default:
			return nil, stderrors.New("unexpected retry past Smart budget")
		}
	})
	a.Dialer, b.Dialer, c.Dialer = dial, dial, dial
	g := smartFaultGroup(a, b, c)
	defer g.Close()
	cp := newTestDialControlPlane(g)
	pool := NewUdpEndpointPool()
	defer pool.Close()

	_, _, err := reviewUDPGetOrCreate(cp, pool, context.Background())
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.EqualValues(t, 2, calls.Load(), "backup timeout must stop at the shared budget")
	require.EqualValues(t, 2, g.SmartStats()["failure_samples"], "backup timed out on Smart's residual budget and must record Failure")
	require.EqualValues(t, 1, g.SmartStats()["retries"])
}

type reviewOrderedErrorDialer struct {
	id    string
	err   error
	mu    *sync.Mutex
	order *[]string
	calls atomic.Int32
}

func (d *reviewOrderedErrorDialer) DialContext(context.Context, string, string) (netproxy.Conn, error) {
	d.calls.Add(1)
	d.mu.Lock()
	*d.order = append(*d.order, d.id)
	d.mu.Unlock()
	return nil, d.err
}

func TestReviewSmartUDPDialExhaustionPreservesLastError(t *testing.T) {
	a, _ := newTestEndpointErrorDialer("shadowsocks", "192.0.2.1:443", nil)
	b, _ := newTestEndpointErrorDialer("shadowsocks", "192.0.2.2:443", nil)
	errA := stderrors.New("dial error A")
	errB := stderrors.New("dial error B")
	var mu sync.Mutex
	var order []string
	ua := &reviewOrderedErrorDialer{id: "a", err: errA, mu: &mu, order: &order}
	ub := &reviewOrderedErrorDialer{id: "b", err: errB, mu: &mu, order: &order}
	a.Dialer, b.Dialer = ua, ub
	g := smartFaultGroup(a, b)
	defer g.Close()
	cp := newTestDialControlPlane(g)
	pool := NewUdpEndpointPool()
	defer pool.Close()

	_, _, err := reviewUDPGetOrCreate(cp, pool, context.Background())
	require.Error(t, err)
	require.False(t, stderrors.Is(err, ob.ErrNoAliveDialer), "candidate exhaustion must not overwrite the last dial error")
	mu.Lock()
	require.Len(t, order, 2)
	last := order[1]
	mu.Unlock()
	if last == "a" {
		require.ErrorIs(t, err, errA)
	} else {
		require.ErrorIs(t, err, errB)
	}
	require.EqualValues(t, 1, ua.calls.Load())
	require.EqualValues(t, 1, ub.calls.Load())
	require.EqualValues(t, 1, g.SmartStats()["retries"])
	require.EqualValues(t, 2, g.SmartStats()["failure_samples"])

	// The preserved real dial error is cacheable; ErrNoAliveDialer is not.
	_, _, err = reviewUDPGetOrCreate(cp, pool, context.Background())
	require.ErrorIs(t, err, ErrEndpointFailed)
	require.EqualValues(t, 1, ua.calls.Load())
	require.EqualValues(t, 1, ub.calls.Load())
}

func TestReviewSmartUDPInitialNoHealthyCandidateReturnsNoAlive(t *testing.T) {
	a, ua := newTestEndpointErrorDialer("shadowsocks", "192.0.2.1:443", stderrors.New("must not dial"))
	b, ub := newTestEndpointErrorDialer("shadowsocks", "192.0.2.2:443", stderrors.New("must not dial"))
	logger := reviewQuietLogger()
	policy, err := ob.NewDialerSelectionPolicyFromGroupParam(&config.Group{Policy: "smart", SmartDisabled: ".*"})
	require.NoError(t, err)
	g := ob.NewDialerGroup(&componentdialer.GlobalOption{Log: logger, CheckInterval: time.Second},
		"smart-disabled", []*componentdialer.Dialer{a, b},
		[]*componentdialer.Annotation{{}, {}}, *policy, func(bool, *componentdialer.NetworkType, bool) {})
	defer g.Close()
	cp := newTestDialControlPlane(g)
	pool := NewUdpEndpointPool()
	defer pool.Close()

	_, _, err = reviewUDPGetOrCreate(cp, pool, context.Background())
	require.ErrorIs(t, err, ob.ErrNoAliveDialer)
	require.Zero(t, ua.calls.Load())
	require.Zero(t, ub.calls.Load())
	// Initial selection failure is not a flow-local cached endpoint failure.
	_, _, err = reviewUDPGetOrCreate(cp, pool, context.Background())
	require.ErrorIs(t, err, ob.ErrNoAliveDialer)
}

func TestReviewSmartLocalErrorsDoNotPenalizeNodes(t *testing.T) {
	errs := []error{
		syscall.EADDRINUSE,
		syscall.EADDRNOTAVAIL,
		syscall.EAGAIN,
		fmt.Errorf("write: %w", syscall.EADDRINUSE),
		stderrors.New("listen udp 0.0.0.0:1234: bind: address already in use"),
	}
	for _, err := range errs {
		require.Falsef(t, smartPeerError(err), "local error %v must not penalize a Smart node", err)
		require.Truef(t, isTransientLocalUdpDialCreateError(err), "local error %v must be classified as local resource pressure", err)
	}
}

func TestReviewSmartUDPToleratedWriteErrorKeepsObservation(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "transient", err: stderrors.New("temporary transport write failure")},
		{name: "local_resource", err: fmt.Errorf("send: %w", syscall.EADDRINUSE)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, sink := testSmartFlow()
			fail := true
			mock := &mockPacketConn{
				writeToFn: func(p []byte, _ string) (int, error) {
					if fail {
						return 0, tc.err
					}
					return len(p), nil
				},
			}
			ue := &UdpEndpoint{conn: mock, smartObservation: f, DialTarget: "192.0.2.1:53"}
			_, err := ue.WriteTo([]byte("hello"), "192.0.2.1:53")
			require.Error(t, err)
			require.True(t, isUdpEndpointWriteTolerated(err))
			require.Zero(t, sink.failures, "tolerated write error must not record Failure")
			require.False(t, f.finished.Load(), "tolerated write error must keep first-response observation open")

			fail = false
			_, err = ue.WriteTo([]byte("hello"), "192.0.2.1:53")
			require.NoError(t, err)
			f.response(time.Now())
			require.Equal(t, 1, sink.responses)
			require.Zero(t, sink.failures)
		})
	}
}

func TestReviewSmartUDPBatchToleratedFlushErrorKeepsObservation(t *testing.T) {
	f, sink := testSmartFlow()
	rec := &batchRecorder{err: stderrors.New("temporary batch flush failure")}
	ue := &UdpEndpoint{conn: rec, smartObservation: f}
	agg := newUDPWriteBatchAggregator(ue)
	ue.writeBatch = agg
	require.NoError(t, agg.Append([]byte("queued"), "192.0.2.1:53"))
	agg.Close()
	require.Zero(t, sink.failures)
	require.False(t, f.finished.Load())
}

type reviewBlockingWriteReceiverConn struct {
	*receiverConn
	writeStarted chan struct{}
	writeRelease chan struct{}
	writeOnce    sync.Once
}

func (c *reviewBlockingWriteReceiverConn) WriteTo(b []byte, _ string) (int, error) {
	c.writeOnce.Do(func() { close(c.writeStarted) })
	<-c.writeRelease
	return len(b), nil
}

func newReviewSmartReceiverEndpoint(conn netproxy.PacketConn, flow *smartFlow, d *componentdialer.Dialer) *UdpEndpoint {
	return &UdpEndpoint{
		conn:             conn,
		handler:          func(*UdpEndpoint, []byte, netip.AddrPort) error { return nil },
		poolKey:          UdpEndpointKey{Dst: receiverTestFrom()},
		DialTarget:       receiverTestFrom().String(),
		smartObservation: flow,
		Dialer:           d,
		log:              reviewQuietLogger(),
	}
}

func TestReviewSmartUDPRegistrationOldReplyNotCountedAsFirstResponse(t *testing.T) {
	conn := &receiverConn{deliverOnRegister: true}
	f, sink := testSmartFlow()
	ue := newReviewSmartReceiverEndpoint(conn, f, nil)
	require.True(t, ue.startTransportReceiver())
	t.Cleanup(func() { _ = ue.Close() })

	_, err := ue.WriteTo([]byte("first-write"), receiverTestFrom().String())
	require.NoError(t, err)
	require.Zero(t, sink.responses, "reply received during registration must not confirm the next first write")
	require.False(t, f.finished.Load())
	require.Zero(t, sink.failures)

	require.True(t, conn.deliver(1))
	require.Equal(t, 1, sink.responses)
	require.Positive(t, sink.delay)
	require.Zero(t, sink.failures)
}

func TestReviewSmartUDPInFlightWriteReplyIsCounted(t *testing.T) {
	raw := &receiverConn{}
	conn := &reviewBlockingWriteReceiverConn{
		receiverConn: raw,
		writeStarted: make(chan struct{}),
		writeRelease: make(chan struct{}),
	}
	f, sink := testSmartFlow()
	ue := newReviewSmartReceiverEndpoint(conn, f, nil)
	require.True(t, ue.startTransportReceiver())
	t.Cleanup(func() { _ = ue.Close() })

	done := make(chan error, 1)
	go func() {
		_, err := ue.WriteTo([]byte("in-flight"), receiverTestFrom().String())
		done <- err
	}()
	select {
	case <-conn.writeStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("write did not begin")
	}
	require.True(t, raw.deliver(0), "reply during in-flight write must be delivered")
	close(conn.writeRelease)
	require.NoError(t, <-done)
	require.Equal(t, 1, sink.responses)
	require.Positive(t, sink.delay)
	require.Zero(t, sink.failures)
}

func TestReviewSmartUDPWatcherExplicitRejectRecordsFailure(t *testing.T) {
	conn := &receiverConn{}
	f, sink := testSmartFlow()
	d := newReviewProxyDialer("hysteria2", "proxy.example:443", &errorDialer{err: io.EOF})
	t.Cleanup(func() { _ = d.Close() })
	ue := newReviewSmartReceiverEndpoint(conn, f, d)
	require.True(t, ue.startTransportReceiver())
	t.Cleanup(func() { _ = ue.Close() })

	packet := netproxy.NewReceivedPacket(nil, receiverTestFrom(), stderrors.New("upstream explicitly rejected"), func() {})
	require.False(t, ue.handleReceivedPacket(packet))
	require.Equal(t, 1, sink.failures, "explicit read rejection before first response must record Failure")
	require.True(t, f.finished.Load())
	require.True(t, ue.dead.Load())
}

func TestReviewSmartUDPWatcherNormalCloseCancelsSilenceWithoutFailure(t *testing.T) {
	conn := &receiverConn{}
	f, sink := testSmartFlow()
	f.sentAt(time.Now())
	d := newReviewProxyDialer("hysteria2", "proxy.example:443", &errorDialer{err: io.EOF})
	t.Cleanup(func() { _ = d.Close() })
	ue := newReviewSmartReceiverEndpoint(conn, f, d)
	require.True(t, ue.startTransportReceiver())
	t.Cleanup(func() { _ = ue.Close() })

	packet := netproxy.NewReceivedPacket(nil, receiverTestFrom(), io.EOF, func() {})
	require.False(t, ue.handleReceivedPacket(packet))
	require.Zero(t, sink.failures, "normal close must not record Failure")
	require.Zero(t, sink.silences)
	require.True(t, ue.dead.Load())
	require.Eventually(t, func() bool {
		smartSilenceDeadlines.mu.Lock()
		defer smartSilenceDeadlines.mu.Unlock()
		return f.finished.Load() && f.deadline.IsZero()
	}, 2*time.Second, time.Millisecond)
}

func TestReviewSmartTCPReadEOFAttribution(t *testing.T) {
	t.Run("unsent_eof_is_not_failure", func(t *testing.T) {
		f, sink := testSmartFlow()
		c := &smartTCPConn{Conn: &smartWriteErrorConn{}, observation: f}
		n, err := c.Read(make([]byte, 8))
		require.Zero(t, n)
		require.ErrorIs(t, err, io.EOF)
		require.Zero(t, sink.failures, "zero-byte EOF without a sent request must not penalize the node")
		require.True(t, f.finished.Load(), "normal close must end observation")
		_ = c.Close()
	})

	t.Run("sent_eof_without_response_is_failure", func(t *testing.T) {
		f, sink := testSmartFlow()
		f.sentAt(time.Now())
		c := &smartTCPConn{Conn: &smartWriteErrorConn{}, observation: f}
		_, err := c.Read(make([]byte, 8))
		require.ErrorIs(t, err, io.EOF)
		require.Equal(t, 1, sink.failures)
		require.True(t, f.finished.Load())
		_ = c.Close()
	})

	t.Run("replied_eof_is_not_failure", func(t *testing.T) {
		f, sink := testSmartFlow()
		f.sentAt(time.Now())
		f.response(time.Now())
		c := &smartTCPConn{Conn: &smartWriteErrorConn{}, observation: f}
		_, err := c.Read(make([]byte, 8))
		require.ErrorIs(t, err, io.EOF)
		require.Equal(t, 1, sink.responses)
		require.Zero(t, sink.failures)
		_ = c.Close()
	})
}
