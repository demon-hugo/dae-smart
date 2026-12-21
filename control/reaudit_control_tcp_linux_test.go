//go:build linux

/*
 * SPDX-License-Identifier: AGPL-3.0-only
 * Copyright (c) 2026, daeuniverse Organization <dae@v2raya.org>
 */

package control

import (
	"context"
	stderrors "errors"
	"net"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func waitReauditLinuxTCPReset(t *testing.T, conn *net.TCPConn) {
	t.Helper()
	buf := make([]byte, 1)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		_ = conn.SetReadDeadline(time.Now().Add(20 * time.Millisecond))
		_, err := conn.Read(buf)
		if err == nil {
			continue
		}
		var netErr net.Error
		if stderrors.As(err, &netErr) && netErr.Timeout() {
			continue
		}
		if stderrors.Is(err, os.ErrDeadlineExceeded) {
			continue
		}
		_ = conn.SetReadDeadline(time.Time{})
		return
	}
	t.Fatal("peer reset was not observed")
}

func TestReauditControlP208LinuxEmptyFINHalfCloseTimeoutNoFailure(t *testing.T) {
	client, clientPeer := reviewTCPPair(t)
	proxy, _ := reviewTCPPair(t)
	f, sink := testSmartFlow()
	right := &smartTCPConn{Conn: proxy, observation: f}
	rc := newRelayCore(client, right, nil, nil)
	rc.halfCloseTimeout = 80 * time.Millisecond
	rc.idleTimeout = time.Hour
	rc.idleCheckPeriod = time.Hour

	done := make(chan error, 1)
	go func() { done <- rc.run(context.Background()) }()
	require.NoError(t, clientPeer.CloseWrite())
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("relay did not finish after empty FIN and half-close timeout")
	}
	require.Zero(t, sink.failures, "local half-close deadline must not penalize the node")
	require.Zero(t, sink.silences)
	require.Zero(t, sink.responses)
	require.True(t, f.finished.Load())
}

func TestReauditControlP208LinuxActiveCancelNoFailure(t *testing.T) {
	client, _ := reviewTCPPair(t)
	proxy, _ := reviewTCPPair(t)
	f, sink := testSmartFlow()
	right := &smartTCPConn{Conn: proxy, observation: f}
	rc := newRelayCore(client, right, nil, nil)
	rc.halfCloseTimeout = time.Hour
	rc.idleTimeout = time.Hour
	rc.idleCheckPeriod = time.Hour

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- rc.run(ctx) }()
	time.Sleep(30 * time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("relay did not finish after cancellation")
	}
	require.Zero(t, sink.failures, "local cancellation must not penalize the node")
	require.Zero(t, sink.silences)
	require.True(t, f.finished.Load())
}

func TestReauditControlP208LinuxCopyWriteErrorRecordsFailureOnce(t *testing.T) {
	t.Run("relay_smart_tcp", func(t *testing.T) {
		src, srcPeer := reviewTCPPair(t)
		dst, dstPeer := reviewTCPPair(t)
		_, err := srcPeer.Write([]byte("payload"))
		require.NoError(t, err)
		require.NoError(t, dstPeer.SetLinger(0))
		require.NoError(t, dstPeer.Close())
		waitReauditLinuxTCPReset(t, dst)

		f, sink := testSmartFlow()
		up := &smartTCPConn{Conn: dst, observation: f}
		_, err = relaySmartTCP(context.Background(), dst, src, nil, nil, nil, up)
		require.Error(t, err)
		require.Equal(t, 1, sink.failures, "explicit upstream write error must record Failure once")
		require.Zero(t, sink.responses)
		require.True(t, f.finished.Load())
	})

	t.Run("relay_splice_observed", func(t *testing.T) {
		src, srcPeer := reviewTCPPair(t)
		dst, dstPeer := reviewTCPPair(t)
		_, err := srcPeer.Write([]byte("payload"))
		require.NoError(t, err)
		require.NoError(t, dstPeer.SetLinger(0))
		require.NoError(t, dstPeer.Close())
		waitReauditLinuxTCPReset(t, dst)

		f, sink := testSmartFlow()
		up := &smartTCPConn{Conn: dst, observation: f}
		_, err = relaySpliceObserved(context.Background(), dst, src, nil, nil, nil, up)
		require.Error(t, err)
		require.Equal(t, 1, sink.failures, "splice write error must record Failure once")
		require.Zero(t, sink.responses)
		require.True(t, f.finished.Load())
	})
}
