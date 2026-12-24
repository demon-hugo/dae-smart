// SPDX-License-Identifier: AGPL-3.0-only

package control

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/daeuniverse/dae/common/consts"
	"github.com/daeuniverse/dae/component/outbound/dialer"
	"github.com/daeuniverse/outbound/netproxy"
	"github.com/stretchr/testify/require"
)

func TestReview28CachedBackupDeathStillReservesCForRetry(t *testing.T) {
	withReviewSmartDialBudget(t, 600*time.Millisecond)
	var aCalls, bCalls, cCalls atomic.Int32
	dialA := smartDialFunc(func(ctx context.Context) (netproxy.Conn, error) {
		aCalls.Add(1)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	dialB := smartDialFunc(func(context.Context) (netproxy.Conn, error) {
		bCalls.Add(1)
		return nil, errors.New("dead backup must not be dialed")
	})
	dialC := smartDialFunc(func(context.Context) (netproxy.Conn, error) {
		cCalls.Add(1)
		return &reauditSmartReplyConn{}, nil
	})
	a := newReviewProxyDialer("shadowsocks", "192.0.2.101:443", dialA)
	b := newReviewProxyDialer("shadowsocks", "192.0.2.102:443", dialB)
	c := newReviewProxyDialer("shadowsocks", "192.0.2.103:443", dialC)
	g := smartFaultGroup(a, b, c)
	t.Cleanup(func() { _ = g.Close() })
	nt4 := &dialer.NetworkType{L4Proto: consts.L4ProtoStr_TCP, IpVersion: consts.IpVersionStr_4}
	g.RecordSmartProbe(0, nt4, 100*time.Millisecond)
	g.RecordSmartProbe(1, nt4, 200*time.Millisecond)
	g.RecordSmartProbe(2, nt4, 300*time.Millisecond)

	cp := newTestDialControlPlane(g)
	cp.log = reviewQuietLogger()
	param := smartFaultParam()
	seed, err := cp.chooseProxyDialer(param)
	require.NoError(t, err)
	require.NotNil(t, seed.SmartTicket)
	seed.SmartTicket.Response(time.Millisecond)

	// B was the cached backup; it dies while C remains alive.
	b.ReportUnavailableForced(nt4, errors.New("offline"))
	started := time.Now()
	conn, res, err := cp.routeDial(context.Background(), param)
	elapsed := time.Since(started)
	require.NoError(t, err)
	require.NotNil(t, conn)
	require.Equal(t, c, res.Dialer)
	require.EqualValues(t, 1, aCalls.Load())
	require.Zero(t, bCalls.Load())
	require.EqualValues(t, 1, cCalls.Load())
	require.Less(t, elapsed, 550*time.Millisecond, "stale backup hint consumed full budget without trying C")
}

func TestReview28ControlFallbackKeepsHealthyFamilyLease(t *testing.T) {
	aDial := smartDialFunc(func(context.Context) (netproxy.Conn, error) {
		return nil, io.ErrUnexpectedEOF
	})
	bDial := smartDialFunc(func(context.Context) (netproxy.Conn, error) {
		return &reauditSmartReplyConn{}, nil
	})
	a := newReviewProxyDialer("shadowsocks", "192.0.2.211:443", aDial)
	b := newReviewProxyDialer("shadowsocks", "192.0.2.212:443", bDial)
	g := smartFaultGroup(a, b)
	t.Cleanup(func() { _ = g.Close() })
	nt4 := &dialer.NetworkType{L4Proto: consts.L4ProtoStr_TCP, IpVersion: consts.IpVersionStr_4}
	nt6 := &dialer.NetworkType{L4Proto: consts.L4ProtoStr_TCP, IpVersion: consts.IpVersionStr_6}
	for _, nt := range []*dialer.NetworkType{nt4, nt6} {
		g.RecordSmartProbe(0, nt, 100*time.Millisecond)
		g.RecordSmartProbe(1, nt, 200*time.Millisecond)
		d, _, _, tk, err := g.SelectSmart("example.com", nt, true, nil)
		require.NoError(t, err)
		require.Same(t, a, d)
		require.NotNil(t, tk)
		tk.Response(100 * time.Millisecond)
	}
	// After an IPv4 failure retry, only B is alive as an IPv6 backup.
	b.ReportUnavailableForced(nt4, errors.New("tcp4 offline"))
	cp := newTestDialControlPlane(g)
	cp.log = reviewQuietLogger()
	cp.ctx = context.Background()
	cp.dialMode = consts.DialMode_Ip
	param := smartFaultParam()
	conn, res, err := cp.routeDial(context.Background(), param)
	require.NoError(t, err)
	require.NotNil(t, conn)
	require.Same(t, b, res.Dialer)

	// The healthy IPv6 lease of A must not have been rewritten by borrowing B.
	d, _, _, tk, err := g.SelectSmart("example.com", nt6, true, nil)
	require.NoError(t, err)
	require.Same(t, a, d)
	require.NotNil(t, tk)
}
