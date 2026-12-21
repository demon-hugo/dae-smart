//go:build linux

/*
 * SPDX-License-Identifier: AGPL-3.0-only
 * Copyright (c) 2026, daeuniverse Organization <dae@v2raya.org>
 */

package control

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func reviewTCPPair(t *testing.T) (*net.TCPConn, *net.TCPConn) {
	t.Helper()
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	require.NoError(t, err)
	accepted := make(chan *net.TCPConn, 1)
	go func() {
		conn, err := listener.AcceptTCP()
		if err != nil {
			accepted <- nil
			return
		}
		accepted <- conn
	}()
	client, err := net.DialTCP("tcp4", nil, listener.Addr().(*net.TCPAddr))
	require.NoError(t, err)
	server := <-accepted
	require.NotNil(t, server)
	t.Cleanup(func() {
		_ = listener.Close()
		_ = client.Close()
		_ = server.Close()
	})
	return client, server
}

func TestReviewSmartLinuxCopyEOFAttribution(t *testing.T) {
	relay := func(ctx context.Context, dst, src *net.TCPConn, down *smartTCPConn) (int64, error) {
		n, err := relaySmartTCP(ctx, dst, src, nil, nil, down, nil)
		if err == io.EOF {
			return n, nil
		}
		return n, err
	}
	if testing.Short() {
		t.Skip("uses real TCP sockets and splice")
	}
	cases := []struct {
		name    string
		sent    bool
		failure int
		path    string
	}{
		{name: "smart_relay_unsent_eof", sent: false, failure: 0, path: "smart"},
		{name: "smart_relay_sent_eof", sent: true, failure: 1, path: "smart"},
		{name: "splice_unsent_eof", sent: false, failure: 0, path: "splice"},
		{name: "splice_sent_eof", sent: true, failure: 1, path: "splice"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			src, srcPeer := reviewTCPPair(t)
			dst, _ := reviewTCPPair(t)
			f, sink := testSmartFlow()
			if tc.sent {
				f.sentAt(time.Now())
			}
			down := &smartTCPConn{Conn: src, observation: f}
			if err := srcPeer.Close(); err != nil {
				t.Fatalf("close peer: %v", err)
			}
			var n int64
			var err error
			if tc.path == "smart" {
				n, err = relay(context.Background(), dst, src, down)
			} else {
				n, err = relaySpliceObserved(context.Background(), dst, src, nil, nil, down, nil)
			}
			require.NoError(t, err)
			require.Zero(t, n)
			require.Equal(t, tc.failure, sink.failures)
			f.close()
		})
	}
}
