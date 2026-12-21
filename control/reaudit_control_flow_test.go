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
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestReauditControlP206DelayedOldReplyDoesNotBeatRealResponse(t *testing.T) {
	f, sink := testSmartFlow()
	start := time.Now()
	oldReply := start.Add(-time.Millisecond)
	f.beginWrite(start)
	f.sentAt(start)
	// Timestamp sampled before the write, delivered only after sentAt.
	f.response(oldReply)
	require.Zero(t, sink.responses, "pre-write reply must not confirm the active send")
	f.response(start.Add(20 * time.Millisecond))
	require.Equal(t, 1, sink.responses)
	require.Equal(t, 20*time.Millisecond, sink.delay)
	require.Zero(t, sink.failures)
	f.close()
}

func TestReauditControlP206InFlightReplyStillCounted(t *testing.T) {
	f, sink := testSmartFlow()
	start := time.Now()
	f.beginWrite(start)
	f.response(start.Add(5 * time.Millisecond))
	f.sentAt(start)
	require.Equal(t, 1, sink.responses)
	require.Equal(t, 5*time.Millisecond, sink.delay)
	require.Zero(t, sink.failures)
	f.close()
}

type reauditMockConn struct {
	mu         sync.Mutex
	readFn     func([]byte) (int, error)
	writeFn    func([]byte) (int, error)
	readCalls  atomic.Int32
	writeCalls atomic.Int32
	deadline   atomic.Int64
	closed     atomic.Bool
	closeOnce  sync.Once
	closeCh    chan struct{}
}

func newReauditMockConn() *reauditMockConn {
	return &reauditMockConn{closeCh: make(chan struct{})}
}

func (c *reauditMockConn) Read(b []byte) (int, error) {
	c.readCalls.Add(1)
	c.mu.Lock()
	fn := c.readFn
	c.mu.Unlock()
	if fn != nil {
		return fn(b)
	}
	return c.blockRead()
}

func (c *reauditMockConn) blockRead() (int, error) {
	for {
		if c.closed.Load() {
			return 0, net.ErrClosed
		}
		if dl := c.deadline.Load(); dl != 0 && time.Now().UnixNano() >= dl {
			return 0, os.ErrDeadlineExceeded
		}
		select {
		case <-c.closeCh:
			return 0, net.ErrClosed
		case <-time.After(time.Millisecond):
		}
	}
}

func (c *reauditMockConn) Write(b []byte) (int, error) {
	c.writeCalls.Add(1)
	c.mu.Lock()
	fn := c.writeFn
	c.mu.Unlock()
	if fn != nil {
		return fn(b)
	}
	return len(b), nil
}

func (c *reauditMockConn) Close() error {
	c.closed.Store(true)
	c.closeOnce.Do(func() { close(c.closeCh) })
	return nil
}

func (c *reauditMockConn) SetDeadline(t time.Time) error { return c.SetReadDeadline(t) }
func (c *reauditMockConn) SetReadDeadline(t time.Time) error {
	if t.IsZero() {
		c.deadline.Store(0)
		return nil
	}
	c.deadline.Store(t.UnixNano())
	return nil
}
func (c *reauditMockConn) SetWriteDeadline(time.Time) error { return nil }

func reauditMockWithReadFn(fn func([]byte) (int, error)) *reauditMockConn {
	c := newReauditMockConn()
	c.readFn = fn
	return c
}

func TestReauditControlP208EmptyClientFINHalfCloseTimeoutNoFailure(t *testing.T) {
	left := reauditMockWithReadFn(func([]byte) (int, error) { return 0, io.EOF })
	rightRaw := newReauditMockConn()
	f, sink := testSmartFlow()
	right := &smartTCPConn{Conn: rightRaw, observation: f}

	rc := newRelayCore(left, right, nil, nil)
	rc.halfCloseTimeout = 30 * time.Millisecond
	rc.idleTimeout = time.Hour
	rc.idleCheckPeriod = time.Hour

	done := make(chan error, 1)
	go func() { done <- rc.run(context.Background()) }()
	select {
	case err := <-done:
		_ = err
	case <-time.After(2 * time.Second):
		t.Fatal("relay did not finish after empty FIN and half-close timeout")
	}
	require.Zero(t, sink.failures, "local half-close deadline must not penalize the node")
	require.Zero(t, sink.silences)
	require.Zero(t, sink.responses)
	require.True(t, f.finished.Load())
}

func TestReauditControlP208ActiveCancelNoFailure(t *testing.T) {
	left := newReauditMockConn()
	rightRaw := newReauditMockConn()
	f, sink := testSmartFlow()
	right := &smartTCPConn{Conn: rightRaw, observation: f}

	rc := newRelayCore(left, right, nil, nil)
	rc.halfCloseTimeout = time.Hour
	rc.idleTimeout = time.Hour
	rc.idleCheckPeriod = time.Hour

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- rc.run(ctx) }()
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("relay did not finish after cancellation")
	}
	require.Zero(t, sink.failures, "local cancellation must not penalize the node")
	require.Zero(t, sink.silences)
	require.True(t, f.finished.Load())
}

func TestReauditControlP208UpstreamWriteErrorRecordedOnceNoReplay(t *testing.T) {
	for _, tc := range []struct {
		name    string
		writeN  int
		writeEr error
	}{
		{name: "partial_write_error", writeN: 2, writeEr: stderrors.New("remote write reset")},
		{name: "zero_write_epipe", writeN: 0, writeEr: syscall.EPIPE},
		{name: "short_write_no_error", writeN: 2, writeEr: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var leftReads atomic.Int32
			var left *reauditMockConn
			left = reauditMockWithReadFn(func(b []byte) (int, error) {
				if leftReads.Add(1) == 1 {
					copy(b, "request-body")
					return len("request-body"), nil
				}
				return left.blockRead()
			})
			rightRaw := newReauditMockConn()
			rightRaw.writeFn = func(b []byte) (int, error) {
				return tc.writeN, tc.writeEr
			}
			f, sink := testSmartFlow()
			right := &smartTCPConn{Conn: rightRaw, observation: f}

			rc := newRelayCore(left, right, nil, nil)
			rc.halfCloseTimeout = 30 * time.Millisecond
			rc.idleTimeout = time.Hour
			rc.idleCheckPeriod = time.Hour

			done := make(chan error, 1)
			go func() { done <- rc.run(context.Background()) }()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("relay did not finish after upstream write error")
			}
			require.Equal(t, 1, sink.failures, "explicit upstream write error must record Failure once")
			require.EqualValues(t, 1, rightRaw.writeCalls.Load(), "write error must not be replayed")
			require.Zero(t, sink.responses)
			require.True(t, f.finished.Load())
		})
	}
}

func TestReauditControlP208WrappedWriteFailureAttribution(t *testing.T) {
	t.Run("partial_write", func(t *testing.T) {
		raw := newReauditMockConn()
		raw.writeFn = func(b []byte) (int, error) { return 3, io.ErrUnexpectedEOF }
		f, sink := testSmartFlow()
		c := &smartTCPConn{Conn: raw, observation: f}
		n, err := c.Write([]byte("abcdef"))
		require.Equal(t, 3, n)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		require.Equal(t, 1, sink.failures)
		require.EqualValues(t, 1, raw.writeCalls.Load())
		require.True(t, f.finished.Load())
	})

	t.Run("short_write", func(t *testing.T) {
		raw := newReauditMockConn()
		raw.writeFn = func(b []byte) (int, error) { return 2, nil }
		f, sink := testSmartFlow()
		c := &smartTCPConn{Conn: raw, observation: f}
		n, err := c.Write([]byte("abcdef"))
		require.Equal(t, 2, n)
		require.NoError(t, err)
		require.Equal(t, 1, sink.failures)
		require.EqualValues(t, 1, raw.writeCalls.Load())
		require.True(t, f.finished.Load())
	})

	t.Run("later_write_error_after_first_send", func(t *testing.T) {
		raw := newReauditMockConn()
		var writes atomic.Int32
		raw.writeFn = func(b []byte) (int, error) {
			if writes.Add(1) == 1 {
				return len(b), nil
			}
			return 0, syscall.EPIPE
		}
		f, sink := testSmartFlow()
		c := &smartTCPConn{Conn: raw, observation: f}
		_, err := c.Write([]byte("first"))
		require.NoError(t, err)
		require.Zero(t, sink.failures)
		_, err = c.Write([]byte("second"))
		require.ErrorIs(t, err, syscall.EPIPE)
		require.Equal(t, 1, sink.failures)
		require.EqualValues(t, 2, raw.writeCalls.Load())
		require.True(t, f.finished.Load())
	})

	t.Run("local_write_timeout_no_failure", func(t *testing.T) {
		raw := newReauditMockConn()
		raw.writeFn = func([]byte) (int, error) { return 0, os.ErrDeadlineExceeded }
		f, sink := testSmartFlow()
		c := &smartTCPConn{Conn: raw, observation: f}
		_, err := c.Write([]byte("request"))
		require.ErrorIs(t, err, os.ErrDeadlineExceeded)
		require.Zero(t, sink.failures)
		require.True(t, f.finished.Load())
	})
}

func TestReauditControlP208WrappedReadAttribution(t *testing.T) {
	t.Run("deadline_timeout_no_failure", func(t *testing.T) {
		raw := newReauditMockConn()
		raw.readFn = func([]byte) (int, error) { return 0, os.ErrDeadlineExceeded }
		f, sink := testSmartFlow()
		f.sentAt(time.Now())
		c := &smartTCPConn{Conn: raw, observation: f}
		_, err := c.Read(make([]byte, 8))
		require.ErrorIs(t, err, os.ErrDeadlineExceeded)
		require.Zero(t, sink.failures)
		require.True(t, f.finished.Load())
		smartSilenceDeadlines.mu.Lock()
		deadline := f.deadline
		smartSilenceDeadlines.mu.Unlock()
		require.True(t, deadline.IsZero())
	})

	t.Run("canceled_context_peer_error_no_failure", func(t *testing.T) {
		raw := newReauditMockConn()
		raw.readFn = func([]byte) (int, error) { return 0, syscall.ECONNRESET }
		f, sink := testSmartFlow()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		f.ctx = ctx
		f.sentAt(time.Now())
		c := &smartTCPConn{Conn: raw, observation: f}
		_, err := c.Read(make([]byte, 8))
		require.ErrorIs(t, err, syscall.ECONNRESET)
		require.Zero(t, sink.failures)
		require.True(t, f.finished.Load())
	})

	t.Run("explicit_peer_read_error_once", func(t *testing.T) {
		raw := newReauditMockConn()
		raw.readFn = func([]byte) (int, error) { return 0, syscall.ECONNRESET }
		f, sink := testSmartFlow()
		f.sentAt(time.Now())
		c := &smartTCPConn{Conn: raw, observation: f}
		_, err := c.Read(make([]byte, 8))
		require.ErrorIs(t, err, syscall.ECONNRESET)
		require.Equal(t, 1, sink.failures)
		_, _ = c.Read(make([]byte, 8))
		require.Equal(t, 1, sink.failures)
		require.True(t, f.finished.Load())
	})
}
