//go:build linux

// SPDX-License-Identifier: AGPL-3.0-only
package control

import (
	"bytes"
	"context"
	"io"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/daeuniverse/dae/component/sniffing"
	"github.com/daeuniverse/outbound/netproxy"
	"github.com/stretchr/testify/require"
)

func smartTCPPair(t *testing.T) (*net.TCPConn, *net.TCPConn) {
	t.Helper()
	ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	defer ln.Close()
	a, err := net.DialTCP("tcp4", nil, ln.Addr().(*net.TCPAddr))
	require.NoError(t, err)
	t.Cleanup(func() { _ = a.Close() })
	b, err := ln.AcceptTCP()
	require.NoError(t, err)
	t.Cleanup(func() { _ = b.Close() })
	for _, c := range []*net.TCPConn{a, b} {
		require.NoError(t, c.SetDeadline(time.Now().Add(5*time.Second)))
	}
	return a, b
}

func TestSmartSplice(t *testing.T) {
	for _, direction := range []string{"download", "upload"} {
		t.Run(direction, func(t *testing.T) {
			sender, in := smartTCPPair(t)
			out, receiver := smartTCPPair(t)
			flow, sink := testSmartFlow()
			flow.start = time.Now()
			observed := &smartTCPConn{observation: flow}
			defer observed.finish()
			var src, dst netproxy.Conn = in, out
			if direction == "download" {
				observed.Conn = in
				src = observed
			} else {
				observed.Conn = out
				dst = observed
			}
			require.True(t, shouldUseRelayFastPath(dst, src))
			// Other users of raw sockets must not bypass the observer.
			_, exposed := unwrapRelayTCPConn(observed)
			require.False(t, exposed)
			require.False(t, shouldUseRelayFastPath(out, &smartTCPConn{Conn: &smartWriteErrorConn{}}))
			payload := bytes.Repeat([]byte("smart-splice-0123456789"), 96000)
			writeErr := make(chan error, 1)
			go func() {
				_, err := sender.Write(payload)
				if err == nil {
					err = sender.CloseWrite()
				}
				writeErr <- err
			}()
			type result struct {
				n, recorded, active int64
				err                 error
			}
			done := make(chan result, 1)
			go func() {
				var r result
				r.n, r.err = (defaultRelayCopyEngine{}).Copy(context.Background(), dst, src, func(n int64) { r.recorded += n }, func(n int64) { r.active += n })
				_ = out.CloseWrite()
				done <- r
			}()
			data, err := io.ReadAll(receiver)
			require.NoError(t, err)
			require.NoError(t, <-writeErr)
			r := <-done
			require.NoError(t, r.err)
			require.Equal(t, int64(len(payload)), r.n)
			require.Equal(t, r.n, r.recorded)
			require.Equal(t, r.n, r.active)
			require.True(t, bytes.Equal(payload, data))
			if direction == "download" {
				require.Equal(t, 1, sink.responses)
				require.Equal(t, 1, sink.transfers)
				require.Positive(t, sink.elapsed)
				require.Zero(t, sink.failures)
			} else {
				require.True(t, flow.sent)
				require.Zero(t, sink.responses)
				require.Zero(t, sink.transfers)
			}
		})
	}
}

// Even if the caller requests no traffic callbacks, the first reply must
// reach the observer before EOF. Exercise pipe setup fallback independently.
func TestSmartSpliceOpenStream(t *testing.T) {
	for _, mode := range []string{"splice", "fallback"} {
		t.Run(mode, func(t *testing.T) {
			sender, in := smartTCPPair(t)
			out, receiver := smartTCPPair(t)
			flow, sink := testSmartFlow()
			flow.start = time.Now()
			src := &smartTCPConn{Conn: in, observation: flow}
			defer src.finish()
			result := make(chan error, 1)
			go func() {
				var err error
				if mode == "splice" {
					_, err = relayFastCopy(context.Background(), out, src, nil, nil)
				} else {
					_, err = relaySpliceFallback(context.Background(), out, in, nil, nil, src, nil)
				}
				result <- err
			}()
			_, err := sender.Write([]byte("hello"))
			require.NoError(t, err)
			data := make([]byte, 5)
			_, err = io.ReadFull(receiver, data)
			require.NoError(t, err)
			require.Equal(t, "hello", string(data))
			flow.mu.Lock()
			replied := flow.replied
			flow.mu.Unlock()
			require.True(t, replied, "first response was not observed before EOF")
			require.NoError(t, sender.CloseWrite())
			require.NoError(t, <-result)
			require.Equal(t, 1, sink.responses)
			require.Zero(t, sink.transfers)
			require.Zero(t, sink.failures)
		})
	}
}

func TestSmartSpliceCancelledBeforeWrite(t *testing.T) {
	_, in := smartTCPPair(t)
	out, _ := smartTCPPair(t)
	flow, sink := testSmartFlow()
	dst := &smartTCPConn{Conn: out, observation: flow}
	defer dst.finish()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	n, err := relayFastCopy(ctx, dst, in, nil, nil)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, n)
	require.False(t, flow.sent)
	require.True(t, flow.deadline.IsZero())
	require.Zero(t, sink.failures)
}

// Isolate the copy engine from transparent interception, proxy handshakes,
// scoring and Python load generation. All paths use the same TCP endpoints
// and accounting callbacks. The buffered case reproduces the former path.
func BenchmarkSmartRelay(b *testing.B) {
	payload := make([]byte, 2<<20)
	for _, mode := range []string{"plain", "buffered", "observed"} {
		b.Run(mode, func(b *testing.B) {
			ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
			require.NoError(b, err)
			defer ln.Close()
			pair := func() (*net.TCPConn, *net.TCPConn) {
				a, err := net.DialTCP("tcp4", nil, ln.Addr().(*net.TCPAddr))
				require.NoError(b, err)
				c, err := ln.AcceptTCP()
				require.NoError(b, err)
				return a, c
			}
			b.SetBytes(int64(len(payload)))
			b.ReportAllocs()
			for b.Loop() {
				sender, in := pair()
				out, receiver := pair()
				completion := make(chan error, 1)
				go func() {
					_, err := sender.Write(payload)
					if err == nil {
						err = sender.CloseWrite()
					}
					completion <- err
				}()
				read := make(chan error, 1)
				go func() {
					_, err := io.CopyN(io.Discard, receiver, int64(len(payload)))
					read <- err
				}()
				ctx := context.Background()
				var n int64
				var copyErr error
				if mode == "plain" {
					n, copyErr = relayFastCopy(ctx, out, in, noopTrafficRecord, noopTrafficRecord)
				} else {
					flow, _ := testSmartFlow()
					flow.start = time.Now()
					src := &smartTCPConn{Conn: in, observation: flow}
					if mode == "buffered" {
						n, copyErr = relaySpliceFallback(ctx, out, in, noopTrafficRecord, noopTrafficRecord, src, nil)
					} else {
						n, copyErr = relayFastCopy(ctx, out, src, noopTrafficRecord, noopTrafficRecord)
					}
					src.finish()
				}
				_ = out.Close()
				_ = in.Close()
				require.NoError(b, <-completion)
				require.NoError(b, <-read)
				_ = sender.Close()
				_ = receiver.Close()
				require.NoError(b, copyErr)
				require.Equal(b, int64(len(payload)), n)
			}
		})
	}
}

// Fragment the prefix deterministically by waiting for delivery before
// sending more. A switch to splice must neither duplicate nor skip a byte.
func TestSmartTCPPrefixBoundary(t *testing.T) {
	for _, size := range []int{0, 1, smartRelayPrefixSize - 1, smartRelayPrefixSize, smartRelayPrefixSize + 1, smartRelayPrefixSize * 3} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			sender, in := smartTCPPair(t)
			out, receiver := smartTCPPair(t)
			flow, sink := testSmartFlow()
			flow.start = time.Now()
			observed := &smartTCPConn{Conn: in, observation: flow}
			defer observed.finish()
			var written, recorded, active int64
			done := make(chan error, 1)
			go func() {
				var err error
				written, err = relayFastCopy(context.Background(), out, observed, func(n int64) { recorded += n }, func(n int64) { active += n })
				_ = out.CloseWrite()
				done <- err
			}()
			data := make([]byte, size)
			for i := range data {
				data[i] = byte(i % 251)
			}
			if size > 0 {
				n := min(37, size)
				_, err := sender.Write(data[:n])
				require.NoError(t, err)
				first := make([]byte, n)
				_, err = io.ReadFull(receiver, first)
				require.NoError(t, err)
				require.Equal(t, data[:n], first)
				_, err = sender.Write(data[n:])
				require.NoError(t, err)
				data = data[n:]
			}
			require.NoError(t, sender.CloseWrite())
			rest, err := io.ReadAll(receiver)
			require.NoError(t, err)
			require.NoError(t, <-done)
			require.True(t, bytes.Equal(data, rest))
			require.EqualValues(t, size, written)
			require.Equal(t, written, recorded)
			require.Equal(t, written, active)
			require.Equal(t, min(1, size), sink.responses)
			require.Zero(t, sink.failures)
			require.Zero(t, sink.transfers)
		})
	}
}

func TestSmartTCPPrefixWriteFailure(t *testing.T) {
	sender, in := smartTCPPair(t)
	out, _ := smartTCPPair(t)
	require.NoError(t, out.CloseWrite())
	flow, sink := testSmartFlow()
	observed := &smartTCPConn{Conn: out, observation: flow}
	defer observed.finish()
	_, err := sender.Write([]byte("one request"))
	require.NoError(t, err)
	var recorded int64
	n, err := relayFastCopy(context.Background(), observed, in, func(n int64) { recorded += n }, nil)
	require.Error(t, err)
	require.Zero(t, n)
	require.Zero(t, recorded)
	require.False(t, flow.sent)
	require.Zero(t, sink.responses)
}

func TestSmartSniffedTCP(t *testing.T) {
	for _, mode := range []string{"prefix", "body", "cancel", "write-error"} {
		t.Run(mode, func(t *testing.T) {
			sender, in := smartTCPPair(t)
			out, receiver := smartTCPPair(t)
			flow, _ := testSmartFlow()
			dst := &smartTCPConn{Conn: out, observation: flow}
			defer dst.finish()
			prefix := []byte("POST / HTTP/1.1\r\nHost: test.example\r\nContent-Length: 4\r\n\r\n")
			_, err := sender.Write(prefix)
			require.NoError(t, err)
			src := sniffing.NewConnSniffer(in, time.Second)
			defer src.Close()
			domain, err := src.SniffTcp()
			require.NoError(t, err)
			require.Equal(t, "test.example", domain)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			want := prefix
			switch mode {
			case "cancel":
				cancel()
				want = nil
			case "write-error":
				require.NoError(t, out.CloseWrite())
				want = nil
			case "body":
				_, err = sender.Write([]byte("data"))
				require.NoError(t, err)
				want = append(want, "data"...)
			}
			require.NoError(t, sender.CloseWrite())
			var recorded int64
			n, err, handled := tryRelayGatherWrite(ctx, dst, src, func(n int64) { recorded += n }, nil)
			require.True(t, handled)
			switch mode {
			case "cancel":
				require.ErrorIs(t, err, context.Canceled)
			case "write-error":
				require.Error(t, err)
			default:
				require.NoError(t, err)
			}
			if mode != "write-error" {
				require.NoError(t, out.CloseWrite())
			}
			data, err := io.ReadAll(receiver)
			require.NoError(t, err)
			require.True(t, bytes.Equal(want, data))
			require.EqualValues(t, len(want), n)
			require.Equal(t, n, recorded)
			require.Equal(t, len(want) > 0, flow.sent)
		})
	}
}
