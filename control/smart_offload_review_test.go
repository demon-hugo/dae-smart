//go:build linux

// SPDX-License-Identifier: AGPL-3.0-only
package control

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/cilium/ebpf"
	"github.com/daeuniverse/dae/component/outbound/smart"
)

type relayPrefixMockConn struct {
	*blockingMockConn
	prefix []byte
}

func (c *relayPrefixMockConn) TakeRelayPrefix() []byte {
	p := c.prefix
	c.prefix = nil
	return p
}

type relayShortWriteMockConn struct {
	*blockingMockConn
	err error
}

func (c *relayShortWriteMockConn) Write(b []byte) (int, error) {
	return 1, c.err
}

func TestSmartOffloadPrefixFailureFeedsBackOnce(t *testing.T) {
	engine := smart.New()
	_, ticket := engine.Pick("example.com", 0, []smart.Candidate{{ID: "a", Index: 0}})
	cp := &ControlPlane{core: &controlPlaneCore{}}
	cp.core.bpf.Store(&bpfObjects{bpfMaps: bpfMaps{
		FastSock:        new(ebpf.Map),
		TcpOffloadPause: new(ebpf.Map),
		TcpOffloadSent:  new(ebpf.Map),
	}})
	cp.core.tcpSockmapOffloadReady.Store(true)
	left := &relayPrefixMockConn{blockingMockConn: &blockingMockConn{}, prefix: []byte("client-prefix")}
	right := &relayShortWriteMockConn{blockingMockConn: &blockingMockConn{}, err: io.ErrShortWrite}
	var uploaded int64
	ok, reason, err := cp.tryOffloadTCPRelay(context.Background(), left, right,
		func(int64) {}, func(n int64) { uploaded += n })
	if ok || reason != "prefix flush failed" || err == nil || !errors.Is(err, errTCPRelayPrefixFlush) {
		t.Fatalf("ok=%v reason=%q err=%v", ok, reason, err)
	}
	if uploaded == 0 {
		t.Fatal("partial prefix bytes were not accounted")
	}
	res := &proxyDialResult{SmartTicket: ticket}
	res.noteSmartOffloadError(err)
	res.noteSmartOffloadError(err)
	if got := engine.Stats()["failure_samples"]; got != 1 {
		t.Fatalf("failure_samples=%d want 1", got)
	}

	// A local write deadline/cancellation is not a node failure.
	engine2 := smart.New()
	_, ticket2 := engine2.Pick("example.com", 0, []smart.Candidate{{ID: "a", Index: 0}})
	right.err = context.DeadlineExceeded
	_, _, err = cp.tryOffloadTCPRelay(context.Background(), &relayPrefixMockConn{blockingMockConn: &blockingMockConn{}, prefix: []byte("client-prefix")}, right,
		func(int64) {}, func(int64) {})
	res = &proxyDialResult{SmartTicket: ticket2}
	res.noteSmartOffloadError(err)
	if got := engine2.Stats()["failure_samples"]; got != 0 {
		t.Fatalf("local timeout failure_samples=%d want 0", got)
	}
}
