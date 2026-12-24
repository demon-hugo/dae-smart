// SPDX-License-Identifier: AGPL-3.0-only

package outbound

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/daeuniverse/dae/common/consts"
	"github.com/daeuniverse/dae/component/outbound/dialer"
	"github.com/daeuniverse/dae/component/outbound/smart"
)

var ErrNotSmartGroup = errors.New("group policy is not smart")

type SmartBucketDecision struct {
	Present     bool
	Member      int
	AverageMs   float64
	Samples     uint64
	UpdatedAt   time.Time
	Failures    int
	Slow        int
	Confirmed   bool
	SlowSamples int
	SlowCount   int
	SlowRatio   float64
	SlowP50Ms   float64
	SlowP95Ms   float64
}

type SmartSiteDecision struct {
	SiteID  string
	Label   string
	UsedAt  time.Time
	Buckets [4]SmartBucketDecision
}

type SmartDecisionEvent struct {
	At            time.Time
	SiteID        string
	Label         string
	Bucket        int
	From, To      int
	Reason        string
	LatencyMs     float64
	BestMs        float64
	SlowWindows   int
	Failures      int
	TrialRevision uint64
}

type SmartDecisionsSnapshot struct {
	ObservedAt time.Time
	Sites      []SmartSiteDecision
	Events     []SmartDecisionEvent
}

type smartRule struct {
	pattern *regexp.Regexp
	factor  float64
}
type smartOptions struct {
	rules    []smartRule
	disabled *regexp.Regexp
}

func parseSmartOptions(priority, disabled string) (*smartOptions, error) {
	opt := new(smartOptions)
	if disabled != "" {
		re, err := regexp.Compile(disabled)
		if err != nil {
			return nil, fmt.Errorf("smart_disabled: %w", err)
		}
		opt.disabled = re
	}
	if priority != "" {
		for _, pair := range strings.Split(priority, ";") {
			i := strings.LastIndexByte(pair, ':')
			if i <= 0 || strings.TrimSpace(pair[:i]) == "" {
				return nil, fmt.Errorf("smart_priority: expected regex:factor")
			}
			re, err := regexp.Compile(strings.TrimSpace(pair[:i]))
			if err != nil {
				return nil, fmt.Errorf("smart_priority: %w", err)
			}
			factor, err := strconv.ParseFloat(strings.TrimSpace(pair[i+1:]), 64)
			if err != nil || factor <= 0 || math.IsNaN(factor) || math.IsInf(factor, 0) {
				return nil, fmt.Errorf("smart_priority: expected positive finite multiplier")
			}
			opt.rules = append(opt.rules, smartRule{re, factor})
		}
	}
	return opt, nil
}

// MarkReloadedProbe seeds the member-side probe cursor from a health snapshot
// restored by reload inheritance. The restored observation keeps its original
// CheckedAt and must not be imported again as a fresh sample.
func (g *DialerGroup) MarkReloadedProbe(index int) {
	if g == nil {
		return
	}
	s := g.smart.Load()
	if s == nil || index < 0 || index >= len(s.members) || index >= len(g.Dialers) {
		return
	}
	d := g.Dialers[index]
	if d == nil {
		return
	}
	m := &s.members[index]
	for _, ip := range []consts.IpVersionStr{consts.IpVersionStr_4, consts.IpVersionStr_6} {
		nt := &dialer.NetworkType{L4Proto: consts.L4ProtoStr_TCP, IpVersion: ip}
		_, ref := d.AliveAndProbeRef(nt)
		if idx := nt.Index(); idx >= 0 && idx < len(m.seenProbe) {
			m.seenProbe[idx].Store(ref)
		}
	}
}

type smartMember struct {
	candidate  smart.Candidate
	disabled   bool
	probeIndex int
	seenProbe  [8]atomic.Pointer[dialer.DialerProbeObservationSnapshot]
	// Each slot packs a 32-bit minute with 16-bit TCP and UDP counts. CAS
	// updates keep selection hot paths free of a per-member mutex and shrink
	// the ring to 240 bytes per member.
	usage [30]atomic.Uint64
}
type smartGroup struct {
	engine  *smart.Engine
	scope   *smart.LeaseScope
	members []smartMember
	// Private to this fixed membership. Only the backing array is reused.
	// Health, overrides and exclusions are evaluated again on every call.
	buffers sync.Pool
}

func (g *DialerGroup) newSmartGroup(opt *smartOptions) *smartGroup {
	s := &smartGroup{engine: smart.New(), scope: new(smart.LeaseScope), members: make([]smartMember, len(g.Dialers))}
	// A deduplicated probe and automatic selection must refer to the same
	// instance. Otherwise an unprobed alias starts alive and can bypass a
	// failed probe. Prefer the best enabled name rule, breaking ties by order.
	type probeKey struct{ node, config string }
	keys := make([]probeKey, len(g.Dialers))
	best := make(map[probeKey]int, len(g.Dialers))
	for i, d := range g.Dialers {
		m := &s.members[i]
		p := d.Property()
		key := p.StableNodeKey()
		m.candidate = smart.Candidate{Index: i, ID: fmt.Sprintf("%x", sha256.Sum256([]byte(key))), Priority: 1}
		if opt != nil {
			m.disabled = opt.disabled != nil && opt.disabled.MatchString(p.Name)
			for _, r := range opt.rules {
				if r.pattern.MatchString(p.Name) {
					m.candidate.Priority = r.factor
					break
				}
			}
		}
		m.probeIndex = i
		if !m.disabled && key != "" {
			keys[i] = probeKey{key, d.ProbeConfigKey()}
			s.engine.BindProbeConfig(&m.candidate, keys[i].config)
			if prev, ok := best[keys[i]]; !ok || m.candidate.Priority < s.members[prev].candidate.Priority {
				best[keys[i]] = i
			}
		}
	}
	for i, key := range keys {
		if key.node != "" {
			s.members[i].probeIndex = best[key]
		}
	}
	return s
}

// SmartProbeRepresentative returns the automatic candidate for this probe
// identity. An explicit pin may still select a different enabled alias.
func (g *DialerGroup) SmartProbeRepresentative(index int) int {
	s := g.smart.Load()
	if s == nil || index < 0 || index >= len(s.members) || s.members[index].disabled {
		return -1
	}
	return s.members[index].probeIndex
}

// UsableMemberRepresentative returns the enabled member index shared by the
// API projection, group selection overrides, and manual/periodic probes.
func (g *DialerGroup) UsableMemberRepresentative(index int) int {
	if g == nil || index < 0 || index >= len(g.Dialers) || g.Dialers[index] == nil {
		return -1
	}
	if !g.IsSmart() {
		return index
	}
	return g.SmartProbeRepresentative(index)
}

func (g *DialerGroup) IsSmart() bool {
	return g != nil && g.GetSelectionPolicy() == consts.DialerSelectionPolicy_Smart
}
func (g *DialerGroup) SmartDisabled(index int) bool {
	s := g.smart.Load()
	return g.IsSmart() && s != nil && index >= 0 && index < len(s.members) && s.members[index].disabled
}
func (m *smartMember) use(slot int) {
	current := uint32(time.Now().Unix() / 60)
	cell := &m.usage[int(current%30)]
	for {
		old := cell.Load()
		tcp, udp := uint16(0), uint16(0)
		if uint32(old>>32) == current {
			tcp, udp = uint16(old>>16), uint16(old)
		}
		if slot == 0 {
			if tcp < 0xffff {
				tcp++
			}
		} else if udp < 0xffff {
			udp++
		}
		next := uint64(current)<<32 | uint64(tcp)<<16 | uint64(udp)
		if cell.CompareAndSwap(old, next) {
			return
		}
	}
}
func (m *smartMember) recent(slot int) uint64 {
	current := time.Now().Unix() / 60
	var n uint64
	for i := range m.usage {
		v := m.usage[i].Load()
		minute := int64(uint32(v >> 32))
		age := current - minute
		if minute == 0 || age < 0 || age >= 30 {
			continue
		}
		if slot < 0 {
			n += uint64(uint16(v>>16)) + uint64(uint16(v))
		} else if slot == 0 {
			n += uint64(uint16(v >> 16))
		} else {
			n += uint64(uint16(v))
		}
	}
	return n
}
func (g *DialerGroup) SmartUsage(index int) uint64 {
	s := g.smart.Load()
	if s == nil || index < 0 || index >= len(s.members) {
		return 0
	}
	return s.members[index].recent(-1)
}
func (g *DialerGroup) smartMostUsed(network SelectionNetwork) *dialer.Dialer {
	s := g.smart.Load()
	if s == nil {
		return nil
	}
	var winner *dialer.Dialer
	var best uint64
	for i := range s.members {
		if n := s.members[i].recent(selectionSlot(network)); n > best && !s.members[i].disabled {
			winner, best = g.Dialers[i], n
		}
	}
	return winner
}
func (g *DialerGroup) SmartStats() map[string]uint64 {
	if g.IsSmart() {
		if s := g.smart.Load(); s != nil {
			return s.engine.Stats()
		}
	}
	return nil
}

// SmartDecisions returns a bounded, in-memory view of Smart site choices and
// recent switch reasons. Engine node hashes are mapped back to member indices;
// unknown or evicted nodes map to -1.
// ResetSmartDecisions clears transient decision events after a new generation
// has been published. Prepared or rolled-back candidates must not call it.
func (g *DialerGroup) ResetSmartDecisions() {
	if g == nil {
		return
	}
	if s := g.smart.Load(); s != nil && s.engine != nil {
		s.engine.ResetDecisionEvents()
	}
}

func (g *DialerGroup) SmartDecisions(bucket, siteLimit, eventLimit int) (SmartDecisionsSnapshot, error) {
	if !g.IsSmart() {
		return SmartDecisionsSnapshot{}, ErrNotSmartGroup
	}
	s := g.smart.Load()
	if s == nil {
		return SmartDecisionsSnapshot{}, ErrNotSmartGroup
	}
	raw := s.engine.Decisions(bucket, siteLimit, eventLimit)
	nodeIndex := make(map[string]int, len(s.members))
	for i := range s.members {
		if s.members[i].disabled || s.members[i].probeIndex != i {
			continue
		}
		tag := s.engine.NodeTag(s.members[i].candidate.ID)
		if _, ok := nodeIndex[tag]; !ok {
			nodeIndex[tag] = i
		}
	}
	out := SmartDecisionsSnapshot{ObservedAt: raw.At, Sites: make([]SmartSiteDecision, 0, len(raw.Sites)), Events: make([]SmartDecisionEvent, 0, len(raw.Events))}
	for _, site := range raw.Sites {
		view := SmartSiteDecision{SiteID: site.SiteID, Label: site.Label, UsedAt: site.Used}
		for b := range view.Buckets {
			view.Buckets[b].Member = -1
			if !site.Buckets[b].Present {
				continue
			}
			member, ok := nodeIndex[site.Buckets[b].Node]
			if !ok {
				member = -1
			}
			view.Buckets[b] = SmartBucketDecision{
				Present: true, Member: member, AverageMs: site.Buckets[b].AverageMs, Samples: site.Buckets[b].Samples,
				UpdatedAt: site.Buckets[b].UpdatedAt, Failures: site.Buckets[b].Failures,
				Slow: site.Buckets[b].Slow, Confirmed: site.Buckets[b].Confirmed,
				SlowSamples: site.Buckets[b].SlowSamples, SlowCount: site.Buckets[b].SlowCount,
				SlowRatio: site.Buckets[b].SlowRatio, SlowP50Ms: site.Buckets[b].SlowP50Ms,
				SlowP95Ms: site.Buckets[b].SlowP95Ms,
			}
		}
		out.Sites = append(out.Sites, view)
	}
	for _, event := range raw.Events {
		from, to := -1, -1
		if event.From != "" {
			if index, ok := nodeIndex[event.From]; ok {
				from = index
			}
		}
		if event.To != "" {
			if index, ok := nodeIndex[event.To]; ok {
				to = index
			}
		}
		out.Events = append(out.Events, SmartDecisionEvent{
			At: event.At, SiteID: event.SiteID, Label: event.SiteLabel, Bucket: event.Bucket,
			From: from, To: to, Reason: event.Reason, LatencyMs: event.LatencyMs, BestMs: event.BestMs,
			SlowWindows: event.SlowWindows, Failures: event.Failures, TrialRevision: event.TrialRevision,
		})
	}
	return out, nil
}
func smartBucket(nt *dialer.NetworkType) int {
	n := 0
	if nt.L4Proto == consts.L4ProtoStr_UDP {
		n = 2
	}
	if nt.IpVersion == consts.IpVersionStr_6 {
		n++
	}
	return n
}
func (g *DialerGroup) RecordSmartProbe(index int, nt *dialer.NetworkType, latency time.Duration) {
	s := g.smart.Load()
	if s == nil || nt == nil || nt.IsDns || nt.L4Proto != consts.L4ProtoStr_TCP || index < 0 || index >= len(s.members) || latency <= 0 || s.members[index].disabled {
		return
	}
	s.engine.ObserveProbeAt(s.members[index].candidate, smartBucket(nt), latency, time.Now())
}

func (g *DialerGroup) SelectSmart(domain string, nt *dialer.NetworkType, strict bool, excluded *dialer.Dialer) (*dialer.Dialer, time.Duration, *dialer.NetworkType, *smart.Ticket, error) {
	if !g.IsSmart() || nt.IsDns || nt.IsDnsSemantic() {
		d, l, a, err := g.SelectWithExclusionResult(nt, strict, excluded)
		return d, l, a, nil, err
	}
	return g.selectSmart(domain, nt, strict, excluded, nil, true)
}

// SelectSmartExcluding is SelectSmart with an ordered failover exclusion list.
func (g *DialerGroup) SelectSmartExcluding(domain string, nt *dialer.NetworkType, strict bool, excluded []*dialer.Dialer) (*dialer.Dialer, time.Duration, *dialer.NetworkType, *smart.Ticket, error) {
	return g.SelectSmartExcludingContext(context.Background(), domain, nt, strict, excluded)
}

// SelectSmartExcludingContext propagates the shared deadline through retry ranking.
func (g *DialerGroup) SelectSmartExcludingContext(ctx context.Context, domain string, nt *dialer.NetworkType, strict bool, excluded []*dialer.Dialer) (*dialer.Dialer, time.Duration, *dialer.NetworkType, *smart.Ticket, error) {
	if !g.IsSmart() || nt.IsDns || nt.IsDnsSemantic() {
		var first *dialer.Dialer
		if len(excluded) > 0 {
			first = excluded[0]
		}
		d, l, a, err := g.SelectWithExclusionResult(nt, strict, first)
		return d, l, a, nil, err
	}
	return g.selectSmartContext(ctx, domain, nt, strict, nil, excluded, true, false)
}

// SelectSmartBorrowedContext performs a failover/fallback-family selection
// using healthy members from another admission family without mutating the
// borrowed family's healthy lease or learned site binding.
func (g *DialerGroup) SelectSmartBorrowedContext(ctx context.Context, domain string, nt *dialer.NetworkType, strict bool) (*dialer.Dialer, time.Duration, *dialer.NetworkType, *smart.Ticket, error) {
	return g.SelectSmartBorrowedExcludingContext(ctx, domain, nt, strict, nil)
}

// SelectSmartBorrowedExcludingContext is SelectSmartBorrowedContext with an
// ordered failover exclusion list.
func (g *DialerGroup) SelectSmartBorrowedExcludingContext(ctx context.Context, domain string, nt *dialer.NetworkType, strict bool, excluded []*dialer.Dialer) (*dialer.Dialer, time.Duration, *dialer.NetworkType, *smart.Ticket, error) {
	if !g.IsSmart() || nt.IsDns || nt.IsDnsSemantic() {
		var first *dialer.Dialer
		if len(excluded) > 0 {
			first = excluded[0]
		}
		d, l, a, err := g.SelectWithExclusionResult(nt, strict, first)
		return d, l, a, nil, err
	}
	return g.selectSmartContext(ctx, domain, nt, strict, nil, excluded, true, true)
}

// Keep the requested transport separate from UDP's DNS/TCP admission fallback.
// Control-plane queries and DNS preview the scores without acquiring a lease.
func (g *DialerGroup) selectSmart(domain string, nt *dialer.NetworkType, strict bool, excluded *dialer.Dialer, excludedExtra []*dialer.Dialer, learn bool) (*dialer.Dialer, time.Duration, *dialer.NetworkType, *smart.Ticket, error) {
	return g.selectSmartContext(context.Background(), domain, nt, strict, excluded, excludedExtra, learn, false)
}

func (g *DialerGroup) selectSmartContext(ctx context.Context, domain string, nt *dialer.NetworkType, strict bool, excluded *dialer.Dialer, excludedExtra []*dialer.Dialer, learn, borrow bool) (*dialer.Dialer, time.Duration, *dialer.NetworkType, *smart.Ticket, error) {
	s := g.smart.Load()
	if s == nil {
		return nil, 0, nil, nil, ErrNoAliveDialer
	}
	p := g.currentSelectionState().policy
	pin := g.pinnedIndex(nt, p)
	if pin >= 0 {
		// Temporary overrides must not replace the automatic service lease.
		domain = ""
	}
	var excludeBuf [3]string
	var excludeIDs []string
	if excluded != nil || len(excludedExtra) > 0 {
		excludeIDs = excludeBuf[:0]
		add := func(target *dialer.Dialer) {
			if target == nil {
				return
			}
			for i, d := range g.Dialers {
				if d != target {
					continue
				}
				id := s.members[i].candidate.ID
				for _, seen := range excludeIDs {
					if seen == id {
						return
					}
				}
				excludeIDs = append(excludeIDs, id)
				return
			}
		}
		add(excluded)
		for _, target := range excludedExtra {
			add(target)
		}
	}
	var scope *smart.LeaseScope
	if learn && !borrow && domain != "" && pin < 0 && excluded == nil && len(excludedExtra) == 0 {
		scope = s.scope
		bucket := smartBucket(nt)
		index, ticket := s.engine.Reuse(domain, bucket, scope, func(i int) (smart.Candidate, bool) {
			m := &s.members[i]
			return m.candidate, !m.disabled && m.probeIndex == i && g.Dialers[i].MustGetAlive(nt)
		})
		if index >= 0 {
			s.members[index].use(bucket / 2)
			// Reuse admits the exact requested network type; return the
			// existing immutable request instead of escaping a fresh copy.
			return g.Dialers[index], 0, nt, ticket, nil
		}
	}
	var local [16]smart.Candidate
	candidates := local[:0]
	if size := len(s.members); size > cap(candidates) {
		// Limit the size retained per worker for very large subscriptions.
		if size > 1024 {
			candidates = make([]smart.Candidate, 0, size)
		} else {
			buf, _ := s.buffers.Get().(*[]smart.Candidate)
			if buf == nil {
				fresh := make([]smart.Candidate, 0, size)
				buf = &fresh
			}
			defer s.buffers.Put(buf)
			candidates = (*buf)[:0]
		}
	}
	requested := *nt
	for family := 0; family < 2; family++ {
		if family == 1 {
			if strict {
				break
			}
			requested.IpVersion = (consts.IpVersion_X - nt.IpVersion.ToIpVersionType()).ToIpVersionStr()
		}
		bucket := smartBucket(&requested)
		readOnly := borrow || family != 0
		types, count := g.selectionNetworkTypes(&requested, p)
		for j := 0; j < count; j++ {
			admission := &types[j]
			if j != 0 {
				readOnly = true
			}
			candidates = candidates[:0]
			for i, d := range g.Dialers {
				m := &s.members[i]
				excludedMember := false
				for _, excludeID := range excludeIDs {
					if m.candidate.ID == excludeID {
						excludedMember = true
						break
					}
				}
				if excludedMember || m.disabled || (pin >= 0 && i != pin) || (pin < 0 && i != m.probeIndex) {
					continue
				}
				alive, probeRef := d.AliveAndProbeRef(admission)
				if pin < 0 && !alive {
					continue
				}
				if learn && !readOnly && bucket < 2 && probeRef != nil {
					idx := admission.Index()
					if idx >= 0 && idx < len(m.seenProbe) {
						prevRef := m.seenProbe[idx].Load()
						if prevRef != probeRef {
							probe := *probeRef
							if probe.Alive && probe.HasLatency {
								s.engine.ObserveProbeAt(m.candidate, bucket, probe.Latency, probe.CheckedAt)
							}
							m.seenProbe[idx].CompareAndSwap(prevRef, probeRef)
						}
					}
				}
				candidate := m.candidate
				candidate.Pinned = pin >= 0
				candidates = append(candidates, candidate)
			}
			if len(candidates) == 0 {
				continue
			}
			var index int
			var ticket *smart.Ticket
			if learn {
				// A fallback health domain or family must never authorize reuse.
				if readOnly {
					scope = nil
				}
				if readOnly {
					if ctx != nil {
						if err := ctx.Err(); err != nil {
							return nil, 0, nil, nil, err
						}
						if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
							return nil, 0, nil, nil, context.DeadlineExceeded
						}
					}
					index, ticket = s.engine.PickBorrowed(domain, bucket, candidates)
				} else {
					index, ticket = s.engine.PickWithScopeContext(ctx, domain, bucket, candidates, scope)
				}
				if index < 0 {
					if err := ctx.Err(); err != nil {
						return nil, 0, nil, nil, err
					}
					if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
						return nil, 0, nil, nil, context.DeadlineExceeded
					}
				}
			} else {
				index = s.engine.Preview(bucket, candidates)
			}
			if index < 0 {
				continue
			}
			if learn {
				s.members[index].use(bucket / 2)
			}
			var latency time.Duration
			if !learn {
				if pr := g.Dialers[index].SnapshotLastProbe(admission); pr.Alive && pr.HasLatency {
					latency = pr.Latency
				}
			}
			// Only the admitted network escapes, not all three fallback slots.
			// The common first requested network already equals nt, so reuse
			// the caller's read-only value without an allocation.
			if family == 0 && j == 0 {
				return g.Dialers[index], latency, nt, ticket, nil
			}
			selected := *admission
			return g.Dialers[index], latency, &selected, ticket, nil
		}
	}
	return nil, time.Hour, nil, nil, ErrNoAliveDialer
}
