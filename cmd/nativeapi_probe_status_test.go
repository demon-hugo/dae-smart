// SPDX-License-Identifier: AGPL-3.0-only
package cmd

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/daeuniverse/dae/component/outbound/dialer"
	"github.com/daeuniverse/outbound/netproxy"
	"github.com/sirupsen/logrus"
)

type localTestDialer struct{}

func (localTestDialer) DialContext(ctx context.Context, network, address string) (netproxy.Conn, error) {
	d := &net.Dialer{}
	conn, err := d.DialContext(ctx, "tcp", address)
	if err != nil {
		return nil, err
	}
	return conn, nil
}

func TestProbeHTTPRejectsUnexpectedGenerateStatus(t *testing.T) {
	status := http.StatusForbidden
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/generate_204" {
			w.WriteHeader(status)
			return
		}
		_, _ = w.Write([]byte("ok"))
	}))
	defer server.Close()
	option := &dialer.GlobalOption{Log: logrus.New(), CheckInterval: time.Minute}
	d := dialer.NewDialerContext(context.Background(), localTestDialer{}, option,
		dialer.InstanceOption{DisableCheck: true}, &dialer.Property{})
	defer d.Close()
	targets := probeCheckTargets{http: []string{server.URL + "/generate_204"}, httpMethod: http.MethodGet}
	if _, err := probeHTTP(context.Background(), &probeConnRegistry{}, d, 0, "ipv4", targets); err == nil {
		t.Fatal("HTTP 403 generate_204 page accepted as a valid probe sample")
	}
	status = http.StatusNoContent
	if _, err := probeHTTP(context.Background(), &probeConnRegistry{}, d, 0, "ipv4", targets); err != nil {
		t.Fatalf("valid 204 probe rejected: %v", err)
	}
}
