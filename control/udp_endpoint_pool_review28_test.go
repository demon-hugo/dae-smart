// SPDX-License-Identifier: AGPL-3.0-only

package control

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/daeuniverse/outbound/netproxy"
	"github.com/stretchr/testify/require"
)

func TestReview28UdpCallerCancellationIsNotCached(t *testing.T) {
	for _, mode := range []string{"cancel", "deadline"} {
		t.Run(mode, func(t *testing.T) {
			var calls atomic.Int32
			var cancel context.CancelFunc
			parent := context.Background()
			if mode == "cancel" {
				var p context.Context
				p, cancel = context.WithCancel(context.Background())
				parent = p
			} else {
				var p context.Context
				p, cancel = context.WithTimeout(context.Background(), 20*time.Millisecond)
				parent = p
			}
			defer cancel()

			dial := smartDialFunc(func(ctx context.Context) (netproxy.Conn, error) {
				if calls.Add(1) == 1 {
					if mode == "cancel" {
						cancel()
					} else {
						<-ctx.Done()
					}
					return nil, ctx.Err()
				}
				return &udpReuseSimulationConn{reads: make(chan scriptedPacketRead), closeCh: make(chan struct{})}, nil
			})
			a := newReviewProxyDialer("hysteria2", "192.0.2.90:443", dial)
			b := newReviewProxyDialer("hysteria2", "192.0.2.91:443", dial)
			g := smartFaultGroup(a, b)
			t.Cleanup(func() { _ = g.Close() })
			cp := newTestDialControlPlane(g)
			pool := NewUdpEndpointPool()
			defer pool.Close()

			_, _, err := reviewUDPGetOrCreate(cp, pool, parent)
			require.Error(t, err)
			if mode == "cancel" {
				require.ErrorIs(t, err, context.Canceled)
			} else {
				require.ErrorIs(t, err, context.DeadlineExceeded)
			}

			// A request cancellation must not poison the next request's key
			// with a two-second negative cache entry.
			_, _, err = reviewUDPGetOrCreate(cp, pool, context.Background())
			require.NoError(t, err)
			require.EqualValues(t, 2, calls.Load(), "cancelled creation was cached")
		})
	}
}
