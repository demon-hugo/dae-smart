// SPDX-License-Identifier: AGPL-3.0-only
package control

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/daeuniverse/dae/common"
	"github.com/daeuniverse/dae/common/consts"
	"github.com/daeuniverse/dae/component/outbound/dialer"
	"github.com/daeuniverse/outbound/netproxy"
	"github.com/stretchr/testify/require"
)

func TestSmartFirstTimeoutLeavesTimeForBackup(t *testing.T) {
	for _, proto := range []string{"tcp", "udp"} {
		t.Run(proto, func(t *testing.T) {
			withReviewSmartDialBudget(t, 800*time.Millisecond)
			a, _ := newTestEndpointErrorDialer("shadowsocks", "192.0.2.1:443", nil)
			b, _ := newTestEndpointErrorDialer("shadowsocks", "192.0.2.2:443", nil)
			defer a.Close()
			defer b.Close()
			var deadlines []time.Time
			dial := smartDialFunc(func(ctx context.Context) (netproxy.Conn, error) {
				end, ok := ctx.Deadline()
				require.True(t, ok)
				deadlines = append(deadlines, end)
				if len(deadlines) == 1 {
					<-ctx.Done()
					return nil, ctx.Err()
				}
				require.NoError(t, ctx.Err())
				return nil, io.ErrUnexpectedEOF
			})
			a.Dialer, b.Dialer = dial, dial
			g := smartFaultGroup(a, b)
			defer g.Close()
			cp := newTestDialControlPlane(g)
			var err error
			if proto == "tcp" {
				_, _, err = cp.routeDial(context.Background(), smartFaultParam())
			} else {
				pool := NewUdpEndpointPool()
				defer pool.Close()
				_, _, err = reviewUDPGetOrCreate(cp, pool, context.Background())
			}
			require.ErrorIs(t, err, io.ErrUnexpectedEOF)
			require.Len(t, deadlines, 2)
			require.Greater(t, deadlines[1].Sub(deadlines[0]), 250*time.Millisecond)
			require.EqualValues(t, 1, g.SmartStats()["retries"])
			require.EqualValues(t, 2, g.SmartStats()["failure_samples"])
		})
	}
}

func TestSmartUDPInnerFamilyFallbackKeepsLiteralTarget(t *testing.T) {
	d, _ := newTestEndpointErrorDialer("hysteria2", "192.0.2.1:443", nil)
	defer d.Close()
	g := smartFaultGroup(d)
	defer g.Close()
	cp := newTestDialControlPlane(g)
	cp.log = reviewQuietLogger()
	cp.dialMode = consts.DialMode_DomainPlus
	for _, key := range dialer.StandardHealthKeys() {
		nt := key.NetworkType()
		if nt.IpVersion == consts.IpVersionStr_4 {
			d.ReportUnavailableForced(nt, errors.New("offline"))
		}
	}
	p := smartFaultParam()
	p.Network = "udp"
	res, err := cp.chooseProxyDialer(p)
	require.NoError(t, err)
	require.False(t, res.IsDialIp)
	require.Equal(t, consts.IpVersionStr_6, res.AdmissionNetworkTypeObj.IpVersion)
	require.Equal(t, consts.IpVersionStr_4, res.SelectionNetworkTypeObj.IpVersion)
	require.Equal(t, common.MagicNetworkWithIPVersion("udp", res.Mark, false, string(consts.IpVersionStr_4)), res.Network)
	require.True(t, res.SmartTicketUnattributed)
	res.failSmartTicket()
	sink := res.smartObservationSink()
	sink.Response(time.Millisecond)
	sink.Silent()
	stats := g.SmartStats()
	require.EqualValues(t, 1, stats["missing_unknown_network"])
	require.Zero(t, stats["response_samples"])
	require.Zero(t, stats["failure_samples"])
	require.Zero(t, stats["silent_observed_udp6"])
}
