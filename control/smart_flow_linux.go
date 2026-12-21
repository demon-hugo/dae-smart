//go:build linux

/*
 * SPDX-License-Identifier: AGPL-3.0-only
 */
package control

import (
	"net"

	"github.com/daeuniverse/dae/component/outbound/smart"
	"github.com/daeuniverse/outbound/netproxy"
)

// A concrete TCPConn proves this is an exclusive plain socket. Unwrapping
// protocol transports could observe a multiplexed tunnel shared by other flows.
func (c *smartTCPConn) initRetrans(conn netproxy.Conn, t *smart.Ticket) {
	if t == nil {
		return
	}
	socket, ok := conn.(*net.TCPConn)
	if !ok {
		t.Missing("retrans_shared_or_opaque")
		return
	}
	initial, err := tcpConnInfo(socket)
	if err != nil {
		t.Missing("retrans_unavailable")
		return
	}
	c.retransConn = socket
	c.retransTicket = t
	c.retransStart = initial.Total_retrans
	c.retransSegments = initial.Data_segs_out
	c.retransReady = true
}

func (c *smartTCPConn) finishRetransSampling() {
	if !c.retransReady || c.retransTicket == nil || c.retransConn == nil {
		return
	}
	final, err := tcpConnInfo(c.retransConn)
	if err != nil || final.Total_retrans < c.retransStart || final.Data_segs_out < c.retransSegments {
		c.retransTicket.Missing("retrans_unavailable")
		return
	}
	segments := final.Data_segs_out - c.retransSegments
	if segments < 20 {
		c.retransTicket.Missing("retrans_short")
		return
	}
	ratio := float64(final.Total_retrans-c.retransStart) / float64(segments)
	if ratio > 0.2 {
		ratio = 0.2
	}
	c.retransTicket.Retrans(ratio)
}
