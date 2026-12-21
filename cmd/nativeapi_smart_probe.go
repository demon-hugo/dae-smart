/*
 * SPDX-License-Identifier: AGPL-3.0-only
 */
package cmd

import (
	"github.com/daeuniverse/dae/common/consts"
	"github.com/daeuniverse/dae/component/nativeapi"
	"github.com/daeuniverse/dae/component/outbound/dialer"
	"github.com/daeuniverse/dae/control"
	"time"
)

func smartProbeDisabled(plane *control.ControlPlane, request nativeapi.ProbeRequest, member probeMember) bool {
	if request.Target.Type != "group" {
		return false
	}
	if member.group != nil {
		return member.group.IsSmart() && member.group.SmartDisabled(member.index)
	}
	if plane == nil {
		return false
	}
	for _, g := range plane.OutboundGroups() {
		if g == nil || !g.IsSmart() || groupIDOf(g.Name) != request.Target.GroupID {
			continue
		}
		for i, d := range g.Dialers {
			if d == member.dialer {
				return g.SmartDisabled(i)
			}
		}
	}
	return false
}

func recordSmartManualProbe(plane *control.ControlPlane, request nativeapi.ProbeRequest, member probeMember, item nativeapi.ProbeResultItem) {
	// TCP-connect tests measure only the proxy server. DNS tests exercise the
	// DNS health domain, so neither is a data-path latency observation.
	if request.Kind != "http" || item.State != "healthy" || item.LatencyMs == nil {
		return
	}
	nt := &dialer.NetworkType{L4Proto: consts.L4ProtoStr_TCP, IpVersion: consts.IpVersionStr_4}
	if item.IPVersion == "ipv6" {
		nt.IpVersion = consts.IpVersionStr_6
	}
	latency := time.Duration(*item.LatencyMs * float64(time.Millisecond))
	if member.group != nil {
		g := member.group
		if !g.IsSmart() {
			return
		}
		if request.Target.Type == "group" && groupIDOf(g.Name) != request.Target.GroupID {
			return
		}
		if member.index < 0 || member.index >= len(g.Dialers) || g.Dialers[member.index] != member.dialer {
			return
		}
		if g.SmartDisabled(member.index) {
			return
		}
		g.RecordSmartProbe(member.index, nt, latency)
		return
	}
	if plane == nil {
		return
	}
	// Fallback for callers without owning-group metadata: score only the
	// groups holding this exact instance.
	for _, g := range plane.OutboundGroups() {
		if g == nil || !g.IsSmart() {
			continue
		}
		if request.Target.Type == "group" && groupIDOf(g.Name) != request.Target.GroupID {
			continue
		}
		for i, d := range g.Dialers {
			if d == member.dialer && !g.SmartDisabled(i) {
				g.RecordSmartProbe(i, nt, latency)
			}
		}
	}
}
