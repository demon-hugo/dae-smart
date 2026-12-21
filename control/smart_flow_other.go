//go:build !linux

package control

import (
	"github.com/daeuniverse/dae/component/outbound/smart"
	"github.com/daeuniverse/outbound/netproxy"
)

func (c *smartTCPConn) initRetrans(_ netproxy.Conn, t *smart.Ticket) {
	if t != nil {
		t.Missing("retrans_platform")
	}
}

func (c *smartTCPConn) finishRetransSampling() {}
