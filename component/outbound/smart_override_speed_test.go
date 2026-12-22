// SPDX-License-Identifier: AGPL-3.0-only

package outbound

import (
	"testing"
	"time"

	"github.com/daeuniverse/dae/common/consts"
	"github.com/daeuniverse/dae/component/outbound/smart"
	"github.com/stretchr/testify/require"
)

func TestSmartOverrideInvalidatesSpeedWithoutNewTraffic(t *testing.T) {
	for _, mode := range []string{"tcp", "tcp6", "both", "inflight", "udp", "rejected"} {
		t.Run(mode, func(t *testing.T) {
			g := smartFixture(t, "^A:0.1", "", "A", "B")
			network := *TestNetworkType
			if mode == "tcp6" {
				network.IpVersion = consts.IpVersionStr_6
			}
			pick := func(want int) *smart.Ticket {
				t.Helper()
				d, _, _, ticket, err := g.SelectSmart("video.youtube.com", &network, true, nil)
				require.NoError(t, err)
				require.Same(t, g.Dialers[want], d)
				ticket.Response(100 * time.Millisecond)
				return ticket
			}
			for range 3 {
				pick(0).Transfer(100 * time.Millisecond)
			}
			for range 3 {
				pick(0).Transfer(time.Second)
			}
			require.Equal(t, uint64(1), g.SmartStats()["speed_suspected"])
			pick(1).Transfer(150 * time.Millisecond)
			var stale *smart.Ticket
			if mode == "inflight" {
				stale = pick(1)
			}
			var err error
			switch mode {
			case "both":
				_, err = g.SetOverrideBoth(1)
			case "udp":
				_, err = g.SetOverride(SelectionNetworkUDP, 1)
			case "rejected":
				_, err = g.SetOverride(SelectionNetworkTCP, 2)
				require.Error(t, err)
				pick(1)
				return
			default:
				_, err = g.SetOverride(SelectionNetworkTCP, 1)
			}
			require.NoError(t, err)
			if stale != nil {
				stale.Transfer(150 * time.Millisecond)
			}
			_, err = g.ClearOverrideBoth()
			require.NoError(t, err)
			require.Zero(t, g.SmartStats()["speed_degraded"])
			if mode == "udp" {
				pick(1)
			} else {
				pick(0)
			}
		})
	}
}
