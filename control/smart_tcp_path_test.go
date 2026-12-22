// SPDX-License-Identifier: AGPL-3.0-only

package control

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/daeuniverse/outbound/netproxy"
	"github.com/stretchr/testify/require"
)

type smartDialFunc func(context.Context) (netproxy.Conn, error)

func (d smartDialFunc) DialContext(ctx context.Context, _, _ string) (netproxy.Conn, error) {
	return d(ctx)
}

func TestSmartDialBudget(t *testing.T) {
	for _, mode := range []string{"retry", "parent deadline", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			a, _ := newTestEndpointErrorDialer("socks5", "192.0.2.1:1080", nil)
			b, _ := newTestEndpointErrorDialer("socks5", "192.0.2.2:1080", nil)
			parent, cancel := context.WithCancel(context.Background())
			defer cancel()
			if mode == "parent deadline" {
				ctx, stop := context.WithTimeout(parent, time.Second)
				defer stop()
				parent = ctx
			}
			started := time.Now()
			var attempts []context.Context
			dial := smartDialFunc(func(ctx context.Context) (netproxy.Conn, error) {
				if len(attempts) > 0 {
					require.ErrorIs(t, attempts[0].Err(), context.Canceled)
				}
				require.NoError(t, ctx.Err())
				attempts = append(attempts, ctx)
				if mode == "cancel" {
					cancel()
				}
				return nil, io.ErrUnexpectedEOF
			})
			a.Dialer, b.Dialer = dial, dial
			g := smartFaultGroup(a, b)
			defer g.Close()
			param := smartFaultParam()
			_, _, err := newTestDialControlPlane(g).routeDial(parent, param)
			require.ErrorIs(t, err, io.ErrUnexpectedEOF)
			require.Nil(t, param.Excluded)
			if mode == "cancel" {
				require.Len(t, attempts, 1)
				require.Zero(t, g.SmartStats()["retries"])
				return
			}
			require.Len(t, attempts, 2)
			first, ok := attempts[0].Deadline()
			require.True(t, ok)
			second, ok := attempts[1].Deadline()
			require.True(t, ok)
			require.True(t, first.Before(second), "first attempt must leave time for a backup")
			require.True(t, first.After(started))
			require.False(t, second.After(time.Now().Add(smartDialBudget)), "backup must not extend the budget")
			if deadline, ok := parent.Deadline(); ok {
				require.Equal(t, deadline, second)
			}
			require.ErrorIs(t, attempts[1].Err(), context.Canceled)
		})
	}
}

func TestSmartFinishRetransExactlyOnce(t *testing.T) {
	f, _ := testSmartFlow()
	var calls atomic.Int32
	raw := &smartWriteErrorConn{}
	c := &smartTCPConn{Conn: raw, observation: f, finishRetrans: func() { calls.Add(1) }}
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(c.finish)
		wg.Go(func() { _ = c.Close() })
	}
	wg.Wait()
	require.EqualValues(t, 1, calls.Load())
	require.Equal(t, 1, raw.closes)
}

// Keep selection, deadlines and per-connection feedback in the measurement,
// but remove kernel and proxy handshake latency.
func BenchmarkSmartTCPDial(b *testing.B) {
	a, _ := newTestEndpointErrorDialer("socks5", "192.0.2.1:1080", nil)
	raw := &smartWriteErrorConn{}
	a.Dialer = smartDialFunc(func(ctx context.Context) (netproxy.Conn, error) {
		if _, ok := ctx.Deadline(); !ok {
			return nil, errors.New("missing deadline")
		}
		return raw, nil
	})
	g := smartFaultGroup(a)
	defer g.Close()
	cp, param := newTestDialControlPlane(g), smartFaultParam()
	b.ReportAllocs()
	for b.Loop() {
		_, res, err := cp.routeDial(context.Background(), param)
		if err != nil {
			b.Fatal(err)
		}
		res.SmartTicket.Response(time.Millisecond)
	}
}
