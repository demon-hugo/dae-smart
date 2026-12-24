/*
 * SPDX-License-Identifier: AGPL-3.0-only
 * Copyright (c) 2022-2026, daeuniverse Organization <dae@v2raya.org>
 */

package control

import (
	"context"
	stderrors "errors"
	"fmt"
	"net/netip"
	"time"

	"github.com/daeuniverse/dae/common"
	"github.com/daeuniverse/dae/common/consts"
	commonerrors "github.com/daeuniverse/dae/common/errors"
	ob "github.com/daeuniverse/dae/component/outbound"
	"github.com/daeuniverse/dae/component/outbound/dialer"
	"github.com/daeuniverse/dae/component/outbound/smart"
	"github.com/daeuniverse/outbound/netproxy"
)

type proxyRouteDecision struct {
	pinned        bool
	outboundIndex consts.OutboundIndex
	mark          uint32
	must          bool
	dialTarget    string
	dialIp        bool
}

type proxyDialParam struct {
	Outbound     consts.OutboundIndex
	Must         bool
	Domain       string
	Mac          [6]uint8
	Dscp         uint8
	ProcessName  [16]uint8
	Src          netip.AddrPort
	Dest         netip.AddrPort
	Mark         uint32
	Network      string           // e.g. "tcp", "udp"
	Excluded     *dialer.Dialer   // Dialer to exclude in selection
	ExcludedList []*dialer.Dialer // Additional failed Smart candidates for ordered retry
	route        *proxyRouteDecision
	pinnedRoute  proxyRouteDecision
}

type proxyDialResult struct {
	SmartTicket             *smart.Ticket
	SmartStarted            time.Time
	OutboundIndex           consts.OutboundIndex
	Outbound                *ob.DialerGroup
	Dialer                  *dialer.Dialer
	DialTarget              string
	Network                 string
	Mark                    uint32
	Must                    bool
	SniffedDomain           string
	IsDialIp                bool
	OrigNetworkType         string
	SelectionNetworkType    string
	OrigNetworkTypeObj      *dialer.NetworkType
	SelectionNetworkTypeObj *dialer.NetworkType
	AdmissionNetworkTypeObj *dialer.NetworkType
	SmartTicketUnattributed bool
}

func (r *proxyDialResult) failSmartTicket() {
	if r == nil || r.SmartTicket == nil || r.SmartTicketUnattributed {
		return
	}
	r.SmartTicket.Failure()
}

// noteSmartOffloadError attributes an offload-time upstream failure to the
// Smart observation before the userspace observer is installed. Local
// cancellation, timeout and resource errors are not node failures.
func (r *proxyDialResult) noteSmartOffloadError(err error) {
	if r == nil || r.SmartTicket == nil || err == nil || r.SmartTicketUnattributed {
		return
	}
	if stderrors.Is(err, errTCPRelayPrefixFlush) && !isLocalRelayStopError(err) && smartPeerError(err) {
		r.failSmartTicket()
		return
	}
	if stderrors.Is(err, errTCPRelayDataDrain) && !isLocalRelayStopError(err) && smartPeerError(err) {
		r.failSmartTicket()
	}
}

func (r *proxyDialResult) smartObservationSink() smartObservationSink {
	if r == nil || r.SmartTicket == nil {
		return nil
	}
	if r.SmartTicketUnattributed {
		return suppressedSmartTicket{ticket: r.SmartTicket}
	}
	return r.SmartTicket
}

func shouldForceMarkUnavailableOnProxyDialError(err error) bool {
	if err == nil {
		return false
	}
	return commonerrors.IsNetworkUnreachable(err) || commonerrors.IsAddressNotSuitable(err)
}

func notifyProxyDialerHealthCheck(d *dialer.Dialer, l4proto consts.L4ProtoStr, err error) {
	if d == nil || err == nil {
		return
	}
	if commonerrors.IsCanceledOrClosed(err) || !isProxyBackedDialer(d) {
		return
	}
	if l4proto == consts.L4ProtoStr_UDP {
		d.NotifyCheckDnsUdp()
		return
	}
	d.NotifyCheckTcp()
}

func alternateNetworkType(networkType *dialer.NetworkType) *dialer.NetworkType {
	if networkType == nil {
		return nil
	}
	switch networkType.IpVersion {
	case consts.IpVersionStr_4:
		alt := *networkType
		alt.IpVersion = consts.IpVersionStr_6
		return &alt
	case consts.IpVersionStr_6:
		alt := *networkType
		alt.IpVersion = consts.IpVersionStr_4
		return &alt
	default:
		return nil
	}
}

func endpointNetworkTypeForSelection(requestedNetworkType *dialer.NetworkType, admissionNetworkType *dialer.NetworkType) *dialer.NetworkType {
	if requestedNetworkType == nil {
		return nil
	}
	endpointType := *requestedNetworkType
	if admissionNetworkType != nil && admissionNetworkType.IpVersion != "" {
		endpointType.IpVersion = admissionNetworkType.IpVersion
	}
	if endpointType.L4Proto == consts.L4ProtoStr_UDP {
		endpointType.IsDns = false
		endpointType.UdpHealthDomain = dialer.UdpHealthDomainData
	}
	return &endpointType
}

func (c *ControlPlane) chooseProxyDialer(p *proxyDialParam) (*proxyDialResult, error) {
	return c.chooseProxyDialerContext(context.Background(), p)
}

func (c *ControlPlane) chooseProxyDialerContext(ctx context.Context, p *proxyDialParam) (*proxyDialResult, error) {
	outboundIndex := p.Outbound
	domain := p.Domain
	src := p.Src
	dst := p.Dest
	mark := p.Mark
	must := p.Must

	route := p.route
	if route == nil {
		route = &p.pinnedRoute
	}
	var dialTarget string
	var dialIp bool
	if route.pinned {
		outboundIndex = route.outboundIndex
		mark = route.mark
		must = route.must
		dialTarget = route.dialTarget
		dialIp = route.dialIp
	} else {
		var shouldReroute bool
		dialTarget, shouldReroute, dialIp = c.ChooseDialTarget(outboundIndex, dst, domain)
		if shouldReroute {
			outboundIndex = consts.OutboundControlPlaneRouting
		}

		if outboundIndex == consts.OutboundControlPlaneRouting {
			routingResult := &bpfRoutingResult{
				Mark:     mark,
				Mac:      p.Mac,
				Outbound: uint8(p.Outbound),
				Pname:    p.ProcessName,
				Dscp:     p.Dscp,
			}
			var newMark uint32
			var err error
			proto := consts.L4ProtoType_TCP
			if p.Network == "udp" {
				proto = consts.L4ProtoType_UDP
			}
			if outboundIndex, newMark, must, err = c.Route(
				src,
				dst,
				domain,
				proto,
				routingResult,
			); err != nil {
				return nil, err
			}
			mark = newMark
			// Reset dialTarget.
			dialTarget, _, dialIp = c.ChooseDialTarget(outboundIndex, dst, domain)
			c.log.Tracef("outbound rerouted: %v => %v",
				consts.OutboundControlPlaneRouting.String(),
				outboundIndex.String(),
			)
		}

		if mark == 0 {
			mark = c.soMarkFromDae
		}
		route.pinned = true
		route.outboundIndex = outboundIndex
		route.mark = mark
		route.must = must
		route.dialTarget = dialTarget
		route.dialIp = dialIp
	}

	if int(outboundIndex) >= len(c.outbounds) {
		if len(c.outbounds) == int(consts.OutboundUserDefinedMin) {
			return nil, fmt.Errorf("traffic was dropped due to no-load configuration")
		}
		return nil, fmt.Errorf("outbound id from bpf is out of range: %v not in [0, %v]", outboundIndex, len(c.outbounds)-1)
	}

	outbound := c.outbounds[outboundIndex]
	networkType := &dialer.NetworkType{
		L4Proto:         consts.L4ProtoStr(p.Network),
		IpVersion:       consts.IpVersionFromAddr(dst.Addr()),
		IsDns:           false,
		UdpHealthDomain: dialer.UdpHealthDomainData,
	}

	// For UDP, ensure dialer's address family matches client's to prevent
	// "non-IPv4/IPv6 address" errors when writing responses.
	selectionNetworkType := networkType
	if p.Network == "udp" {
		if clientIpVersion := consts.IpVersionFromAddr(src.Addr()); clientIpVersion != networkType.IpVersion {
			selectionNetworkType = &dialer.NetworkType{
				L4Proto:         networkType.L4Proto,
				IpVersion:       clientIpVersion,
				IsDns:           false,
				UdpHealthDomain: dialer.UdpHealthDomainData,
			}
		}
	}

	strictIpVersion := dialIp
	smartSite := smartSelectionSite(domain, dst)
	selectCandidate := func(nt *dialer.NetworkType, strict, borrowed bool) (*dialer.Dialer, time.Duration, *dialer.NetworkType, *smart.Ticket, error) {
		if dst.Port() == 53 {
			d, latency, selected, err := outbound.SelectWithExclusionResult(nt, strict, p.Excluded)
			return d, latency, selected, nil, err
		}
		if len(p.ExcludedList) == 0 {
			if borrowed {
				return outbound.SelectSmartBorrowedContext(ctx, smartSite, nt, strict)
			}
			return outbound.SelectSmart(smartSite, nt, strict, p.Excluded)
		}
		excluded := make([]*dialer.Dialer, 0, len(p.ExcludedList)+1)
		if p.Excluded != nil {
			excluded = append(excluded, p.Excluded)
		}
		for _, d := range p.ExcludedList {
			if d == nil {
				continue
			}
			dup := false
			for _, seen := range excluded {
				if seen == d {
					dup = true
					break
				}
			}
			if !dup {
				excluded = append(excluded, d)
			}
		}
		if borrowed {
			return outbound.SelectSmartBorrowedExcludingContext(ctx, smartSite, nt, strict, excluded)
		}
		return outbound.SelectSmartExcludingContext(ctx, smartSite, nt, strict, excluded)
	}
	requestedSelectionNetworkType := selectionNetworkType
	usedOuterFallback := false
	d, _, admissionNetworkType, ticket, err := selectCandidate(selectionNetworkType, strictIpVersion, false)
	if stderrors.Is(err, ob.ErrNoAliveDialer) {
		// Fallback for UDP/TCP: if selection failed (probably due to health check fail),
		// try the other IP version if strictIpVersion is not absolutely required by domain routing.
		if altType := alternateNetworkType(selectionNetworkType); altType != nil {
			d, _, admissionNetworkType, ticket, err = selectCandidate(altType, false, true)
			if err == nil {
				usedOuterFallback = true
			}
		}
	}

	if err != nil {
		return &proxyDialResult{
			OutboundIndex:           outboundIndex,
			Outbound:                outbound,
			Must:                    must,
			IsDialIp:                strictIpVersion,
			OrigNetworkType:         networkType.StringWithoutDns(),
			SelectionNetworkType:    selectionNetworkType.StringWithoutDns(),
			OrigNetworkTypeObj:      networkType,
			SelectionNetworkTypeObj: selectionNetworkType,
			AdmissionNetworkTypeObj: admissionNetworkType,
		}, fmt.Errorf("select dialer from group %v (orig:%v sel:%v src:%v): %w",
			outbound.Name,
			networkType.StringWithoutDns(),
			selectionNetworkType.StringWithoutDns(),
			p.Src.String(),
			err,
		)
	}

	smartTicketUnattributed := false
	if usedOuterFallback || (ticket != nil && p.Network == "udp") {
		// UDP always writes the original destination literal, even when a
		// sniffed domain allows inner family fallback. Keep its true family for
		// MagicNetwork and the endpoint; the other family only admitted the dial.
		target := requestedSelectionNetworkType
		if ticket != nil && p.Network == "udp" {
			target = networkType
		}
		if ticket != nil && admissionNetworkType != nil && admissionNetworkType.IpVersion != "" && admissionNetworkType.IpVersion != target.IpVersion {
			ticket.Missing("unknown_network")
			smartTicketUnattributed = true
		}
		selectionNetworkType = endpointNetworkTypeForSelection(target, nil)
	} else {
		selectionNetworkType = endpointNetworkTypeForSelection(selectionNetworkType, admissionNetworkType)
	}

	return &proxyDialResult{
		OutboundIndex: outboundIndex,
		Outbound:      outbound,
		Dialer:        d,
		SmartTicket:   ticket,
		DialTarget:    dialTarget,
		Network: func() string {
			if p.Network == "udp" {
				return common.MagicNetworkWithIPVersion(p.Network, mark, c.mptcp, string(selectionNetworkType.IpVersion))
			}
			return common.MagicNetwork(p.Network, mark, c.mptcp)
		}(),
		SniffedDomain:           domain,
		Mark:                    mark,
		Must:                    must,
		IsDialIp:                strictIpVersion,
		OrigNetworkType:         networkType.StringWithoutDns(),
		SelectionNetworkType:    selectionNetworkType.StringWithoutDns(),
		OrigNetworkTypeObj:      networkType,
		SelectionNetworkTypeObj: selectionNetworkType,
		AdmissionNetworkTypeObj: admissionNetworkType,
		SmartTicketUnattributed: smartTicketUnattributed,
	}, nil
}

// smartDialBudget is the shared Smart dial budget. It is a variable so tests
// can exercise budget exhaustion without waiting the full production window.
var smartDialBudget = consts.DefaultDialTimeout

// Reserve half the usable time for a distinct fallback on the first
// Smart dial only. Very short budgets cannot support two useful attempts.
// This never extends the caller's deadline or changes a single-node dial.
func smartFirstDeadline(parent context.Context, deadline time.Time, ticket *smart.Ticket) time.Time {
	if !ticket.HasBackup() {
		return deadline
	}
	if d, ok := parent.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	if left := time.Until(deadline); left >= 500*time.Millisecond {
		return deadline.Add(-left / 2)
	}
	return deadline
}

// smartDialAttemptFailed reports whether a failed Smart dial attempt should be
// attributed to the selected node. A cancelled/expired parent context and
// explicit cancellation are not node failures. An attempt whose own deadline
// expired while the parent still allows work is Smart's shared budget being
// exhausted and must be fed back, including a fallback that only had a small
// residual budget left.
func smartContextExpired(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	if ctx.Err() != nil {
		return true
	}
	deadline, ok := ctx.Deadline()
	return ok && !time.Now().Before(deadline)
}

func smartDialAttemptFailed(err error, attemptExpired bool, parent context.Context) bool {
	if err == nil || smartContextExpired(parent) {
		return false
	}
	if isLocalResourceError(err) || commonerrors.IsCanceledOrClosed(err) ||
		commonerrors.IsNetworkUnreachable(err) || commonerrors.IsAddressNotSuitable(err) {
		return false
	}
	return attemptExpired || smartPeerError(err)
}

func (c *ControlPlane) routeDial(ctx context.Context, p *proxyDialParam) (netproxy.Conn, *proxyDialResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	// Smart attempts share one budget. Preserve ordinary policies' timeout behavior.
	copyParam := *p
	p = &copyParam
	p.route = &proxyRouteDecision{}
	var lastRes *proxyDialResult
	var lastErr error
	var budget time.Time
	var failedSmartTicket *smart.Ticket
	smartRetries := 0
	for attempt := 0; ; attempt++ {
		retrying := failedSmartTicket != nil
		if retrying {
			// Recheck the shared budget before selecting another member so an
			// expired budget cannot exclude the failed node or rewrite site state.
			if smartContextExpired(ctx) || (!budget.IsZero() && !time.Now().Before(budget)) {
				failedSmartTicket = nil
				if lastRes != nil {
					c.noteOutboundDialError(lastRes)
				}
				return nil, lastRes, lastErr
			}
		}
		var res *proxyDialResult
		var err error
		if retrying {
			selectionCtx, stop := context.WithDeadline(ctx, budget)
			res, err = c.chooseProxyDialerContext(selectionCtx, p)
			stop()
		} else {
			res, err = c.chooseProxyDialer(p)
		}
		if err != nil {
			if failedSmartTicket != nil && lastErr != nil {
				// No further distinct candidate is available; report the last
				// dial error rather than masking it with selection exhaustion.
				c.noteOutboundDialError(lastRes)
				return nil, lastRes, lastErr
			}
			if res != nil {
				c.noteOutboundDialError(res)
			} else if p.Outbound != consts.OutboundBlock {
				c.noteOutboundDialErrorIndex(p.Outbound)
			}
			return nil, res, err
		}
		// Anchor the Smart deadline once. Each failed dial still loses its
		// own context immediately, without nesting two timers on success.
		if attempt == 0 && res.Outbound.IsSmart() {
			budget = time.Now().Add(smartDialBudget)
		}
		deadline := budget
		if deadline.IsZero() {
			deadline = time.Now().Add(smartDialBudget)
		}
		if retrying {
			// Selection may consume the remaining budget. Recheck before
			// retrying or attributing any failure to the backup candidate.
			if smartContextExpired(ctx) || !time.Now().Before(deadline) {
				failedSmartTicket = nil
				if lastRes != nil {
					c.noteOutboundDialError(lastRes)
				}
				return nil, lastRes, lastErr
			}
			if res.SmartTicket != nil {
				res.SmartTicket.Retry()
			}
			failedSmartTicket = nil
			smartRetries++
		}
		lastRes = res
		noDialTime := res.SmartTicket != nil && !time.Now().Before(deadline)
		attemptDeadline := deadline
		if !retrying {
			attemptDeadline = smartFirstDeadline(ctx, deadline, res.SmartTicket)
		}
		dialCtx, cancel := context.WithDeadline(ctx, attemptDeadline)
		if res.SmartTicket != nil {
			res.SmartStarted = time.Now()
		}
		conn, err := res.Dialer.DialContext(dialCtx, res.Network, res.DialTarget)
		expired := err != nil && smartContextExpired(dialCtx)
		cancel()
		if err == nil {
			return conn, res, nil
		}
		lastErr = err
		if res.SmartTicket != nil {
			if !noDialTime && smartDialAttemptFailed(err, expired, ctx) {
				res.failSmartTicket()
			}
			if smartRetries < 2 && !noDialTime && !smartContextExpired(ctx) &&
				time.Now().Before(deadline) && !commonerrors.IsCanceledOrClosed(err) &&
				!isLocalResourceError(err) && !res.Outbound.PinsSelection(selectionSlot(p.Network)) {
				failedSmartTicket = res.SmartTicket
				p.ExcludedList = append(p.ExcludedList, res.Dialer)
				continue
			}
			c.noteOutboundDialError(res)
			return nil, res, err
		}
		if attempt > 0 || !shouldForceMarkUnavailableOnProxyDialError(err) {
			l4proto := consts.L4ProtoStr(p.Network)
			if res.SelectionNetworkTypeObj != nil {
				l4proto = res.SelectionNetworkTypeObj.L4Proto
			}
			notifyProxyDialerHealthCheck(res.Dialer, l4proto, err)
			c.noteOutboundDialError(res)
			return nil, res, err
		}
		if res.SelectionNetworkTypeObj != nil {
			res.Dialer.ReportUnavailableForced(
				res.SelectionNetworkTypeObj,
				fmt.Errorf("proxy dial failed: %w", err),
			)
		}
	}
}

// noteOutboundDialError counts a failed dial against the selected outbound.
// A block outbound is policy, not failure, so it is excluded.
func (c *ControlPlane) noteOutboundDialError(res *proxyDialResult) {
	if c == nil || res == nil || res.OutboundIndex == consts.OutboundBlock {
		return
	}
	counters := (*ob.Counters)(nil)
	if res.Outbound != nil {
		counters = res.Outbound.Counters()
	}
	if counters == nil {
		counters = c.outboundCountersForIndex(res.OutboundIndex)
	}
	counters.AddError()
}

func (c *ControlPlane) noteOutboundDialErrorIndex(index consts.OutboundIndex) {
	if c == nil || index == consts.OutboundBlock {
		return
	}
	counters := c.outboundCountersForIndex(index)
	if counters == nil && int(index) < len(c.outbounds) && c.outbounds[index] != nil {
		counters = c.outbounds[index].Counters()
	}
	counters.AddError()
}

func selectionSlot(network string) ob.SelectionNetwork {
	if network == "udp" {
		return ob.SelectionNetworkUDP
	}
	return ob.SelectionNetworkTCP
}

// smartSelectionSite keeps the sniffed domain for site memory and gives
// domainless connections a stable per-destination-IP identity instead of
// rotating tied exits on every selection.
func smartSelectionSite(domain string, dst netip.AddrPort) string {
	if domain != "" {
		return domain
	}
	if !dst.IsValid() || !dst.Addr().IsValid() {
		return ""
	}
	addr := dst.Addr()
	if addr.Is4In6() {
		addr = addr.Unmap()
	}
	if addr.Zone() != "" {
		addr = addr.WithZone("")
	}
	return "ip:" + addr.String()
}
