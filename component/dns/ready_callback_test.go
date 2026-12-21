/*
 * SPDX-License-Identifier: AGPL-3.0-only
 */

package dns

import (
	"testing"
	"time"

	"github.com/daeuniverse/dae/config"
	"github.com/sirupsen/logrus"
)

func TestNoUpstreamInvokesReadyCallbackWithNil(t *testing.T) {
	done := make(chan struct{})
	called := make(chan bool, 1)
	var d *Dns
	var err error
	d, err = New(&config.Dns{Routing: config.DnsRouting{
		Request:  config.DnsRequestRouting{Fallback: "reject"},
		Response: config.DnsResponseRouting{Fallback: "accept"},
	}}, &NewOption{
		Logger: logrus.New(),
		UpstreamReadyCallback: func(upstream *Upstream) error {
			called <- upstream == nil
			close(done)
			return nil
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	_ = d
	select {
	case nilUpstream := <-called:
		if !nilUpstream {
			t.Fatal("no-upstream callback received a non-nil upstream")
		}
	case <-time.After(time.Second):
		t.Fatal("no-upstream configuration never signaled readiness")
	}
	<-done
}

func TestNoUpstreamWithNilReadyCallbackIsSafe(t *testing.T) {
	if _, err := New(&config.Dns{Routing: config.DnsRouting{
		Request:  config.DnsRequestRouting{Fallback: "reject"},
		Response: config.DnsResponseRouting{Fallback: "accept"},
	}}, &NewOption{Logger: logrus.New()}); err != nil {
		t.Fatalf("New: %v", err)
	}
	// Give the no-upstream readiness goroutine a chance to dereference a nil
	// callback; a panic here crashes the test process.
	time.Sleep(20 * time.Millisecond)
}
