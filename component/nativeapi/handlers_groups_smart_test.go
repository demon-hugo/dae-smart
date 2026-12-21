/*
 * SPDX-License-Identifier: AGPL-3.0-only
 * Copyright (c) 2022-2026, daeuniverse Organization <dae@v2raya.org>
 */

package nativeapi

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
)

type fakeSmartGroupProvider struct {
	fakeGroupProvider
	decisions   *SmartDecisions
	smartErr    error
	smartGroup  string
	siteLimit   int
	eventLimit  int
	smartCalled bool
}

func (p *fakeSmartGroupProvider) GetGroupSmartDecisions(ctx context.Context, groupID string, siteLimit, eventLimit int) (*SmartDecisions, error) {
	p.smartCalled = true
	p.smartGroup = groupID
	p.siteLimit, p.eventLimit = siteLimit, eventLimit
	if p.smartErr != nil {
		return nil, p.smartErr
	}
	return p.decisions, nil
}

func newSmartGroupTestServer(t *testing.T, provider GroupProvider) *Server {
	t.Helper()
	server := newTestServer(t, Config{AllowAnonymousLoopback: true}, fakeRuntimeProvider{runtime: testRuntime()})
	server.SetGroupProvider(provider)
	return server
}

func TestGroupSmartDecisionsEndpoint(t *testing.T) {
	member := "n_0123456789ab"
	avg := 42.3
	used := "2026-12-20T09:59:59Z"
	updated := "2026-12-20T09:59:50Z"
	slow := 3
	best := 80.0
	remote := "127.0.0.1:1234"
	provider := &fakeSmartGroupProvider{decisions: &SmartDecisions{
		ObservedAt: "2026-12-20T10:00:00Z",
		Sites: []SmartDecisionSite{{
			SiteID: "a1b2c3d4e5f6",
			Site:   "example.com",
			UsedAt: used,
			TCP4: &SmartDecisionBucket{
				MemberID: &member, AverageResponseMs: &avg, Samples: 12, UpdatedAt: &updated,
				Failures: 0, SlowWindows: 0, Confirmed: true,
			},
		}},
		Events: []SmartDecisionEvent{{
			At: "2026-12-20T09:58:00Z", SiteID: "a1b2c3d4e5f6", Site: "example.com", Bucket: "tcp4",
			FromMemberID: &member, ToMemberID: &member, Reason: "faster_member", BestMs: &best, SlowWindows: &slow,
		}},
	}}
	server := newSmartGroupTestServer(t, provider)
	response := doRequest(server, http.MethodGet, "/api/v1/groups/g_0123456789ab/smart-decisions?site_limit=5&event_limit=7", remote, nil)
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d: %s", response.Code, response.Body.String())
	}
	if !provider.smartCalled || provider.smartGroup != "g_0123456789ab" || provider.siteLimit != 5 || provider.eventLimit != 7 {
		t.Fatalf("provider call = %+v", provider)
	}
	var body SmartDecisions
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.ObservedAt != "2026-12-20T10:00:00Z" || len(body.Sites) != 1 || len(body.Events) != 1 {
		t.Fatalf("body = %+v", body)
	}
	site := body.Sites[0]
	if site.SiteID != "a1b2c3d4e5f6" || site.Site != "example.com" || site.UsedAt != used || site.TCP4 == nil || site.TCP4.MemberID == nil || *site.TCP4.MemberID != member {
		t.Fatalf("site = %+v", site)
	}
	if site.TCP4.AverageResponseMs == nil || *site.TCP4.AverageResponseMs != avg || site.TCP4.Samples != 12 || site.TCP4.UpdatedAt == nil || *site.TCP4.UpdatedAt != updated || !site.TCP4.Confirmed {
		t.Fatalf("bucket = %+v", site.TCP4)
	}
	event := body.Events[0]
	if event.Reason != "faster_member" || event.Bucket != "tcp4" || event.SlowWindows == nil || *event.SlowWindows != 3 || event.BestMs == nil || *event.BestMs != 80 {
		t.Fatalf("event = %+v", event)
	}

	// Defaults.
	response = doRequest(server, http.MethodGet, "/api/v1/groups/g_0123456789ab/smart-decisions", remote, nil)
	if response.Code != http.StatusOK || provider.siteLimit != SmartDecisionsDefaultSiteLimit || provider.eventLimit != SmartDecisionsDefaultEventLimit {
		t.Fatalf("defaults status=%d limits=%d/%d", response.Code, provider.siteLimit, provider.eventLimit)
	}
}

func TestGroupSmartDecisionsErrors(t *testing.T) {
	remote := "127.0.0.1:1234"
	provider := &fakeSmartGroupProvider{}
	server := newSmartGroupTestServer(t, provider)
	for _, query := range []string{"site_limit=0", "site_limit=501", "event_limit=0", "event_limit=513", "site_limit=x", "event_limit=-1"} {
		response := doRequest(server, http.MethodGet, "/api/v1/groups/g_0123456789ab/smart-decisions?"+query, remote, nil)
		if response.Code != http.StatusBadRequest {
			t.Fatalf("%s status = %d: %s", query, response.Code, response.Body.String())
		}
		if code := errorCode(t, response); code != codeInvalidRequest {
			t.Fatalf("%s code = %s", query, code)
		}
	}
	if provider.smartCalled {
		t.Fatal("invalid query reached provider")
	}
	post := doRequest(server, http.MethodPost, "/api/v1/groups/g_0123456789ab/smart-decisions", remote, nil)
	if post.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST status = %d", post.Code)
	}
	// A provider that does not implement the optional interface.
	plain := &fakeSmartGroupProvider{}
	_ = plain
	plainGroup := newGroupTestServer(t, &fakeGroupProvider{})
	nodecisions := doRequest(plainGroup, http.MethodGet, "/api/v1/groups/g_0123456789ab/smart-decisions", remote, nil)
	if nodecisions.Code != http.StatusNotFound || errorCode(t, nodecisions) != codeCapabilityNotSupported {
		t.Fatalf("missing capability status=%d body=%s", nodecisions.Code, nodecisions.Body.String())
	}
	// Provider errors are passed through.
	provider.smartErr = NewAPIError(http.StatusNotFound, codeResourceNotFound, "group not found")
	missing := doRequest(server, http.MethodGet, "/api/v1/groups/g_missing/smart-decisions", remote, nil)
	if missing.Code != http.StatusNotFound || errorCode(t, missing) != codeResourceNotFound {
		t.Fatalf("provider error status=%d body=%s", missing.Code, missing.Body.String())
	}
}
