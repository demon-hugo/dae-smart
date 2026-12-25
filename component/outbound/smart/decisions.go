// SPDX-License-Identifier: AGPL-3.0-only
package smart

import (
	"slices"
	"time"
)

const maxDecisionEvents = 512

const (
	ReasonConnectionFailure = "connection_failure"
	ReasonFasterMember      = "faster_member"
	ReasonSlowTransfer      = "slow_transfer"
	ReasonSiteLimited       = "site_limited"
)

// Decision is one in-memory routing change or attribution event. Identities
// are the engine's keyed hashes; SiteLabel is transient display metadata and
// is never persisted.
type Decision struct {
	At            time.Time
	SiteID        string
	SiteLabel     string
	Bucket        int
	From          string
	To            string
	Reason        string
	LatencyMs     float64
	BestMs        float64
	SlowWindows   int
	Failures      int
	TrialRevision uint64
}

type DecisionBucket struct {
	Present     bool
	Node        string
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

type DecisionSite struct {
	SiteID  string
	Label   string
	Used    time.Time
	Buckets [4]DecisionBucket
}

type DecisionSnapshot struct {
	At     time.Time
	Sites  []DecisionSite
	Events []Decision
}

type decisionRing struct {
	entries [maxDecisionEvents]Decision
	next    int
	count   int
}

func (r *decisionRing) add(d Decision) {
	r.entries[r.next] = d
	r.next = (r.next + 1) % maxDecisionEvents
	if r.count < maxDecisionEvents {
		r.count++
	}
}

func (e *Engine) recordDecision(d Decision) {
	if d.At.IsZero() {
		d.At = e.now()
	}
	if e.decisions == nil {
		e.decisions = new(decisionRing)
	}
	e.decisions.add(d)
}

// ResetDecisionEvents clears only the transient in-memory event ring. Site
// views and learned state stay intact for the next published generation.
func (e *Engine) ResetDecisionEvents() {
	e.mu.Lock()
	defer e.mu.Unlock()
	now := e.now()
	e.generation++
	e.decisions = nil
	e.pending = e.pending[:0]
	e.pendingNext = time.Time{}
	e.events = failureHistory{}
	e.successes = [4]successWindow{}
	e.recovery = [4]recovery{}
	// In-flight validation/preferences and unfinished slow sample sequences
	// belong to the retired generation. Keep the learned latency history, but
	// do not let the new generation inherit an unconfirmed decision.
	for _, s := range e.speeds {
		if !s.verifyUntil.IsZero() || !s.preferUntil.IsZero() {
			s.stop(now, 0)
		}
		s.slow = [3]speedPoint{}
		s.source = ""
		s.siteSeq = 0
	}
}

// NodeTag returns the keyed node identity used inside Tickets and Decisions.
func (e *Engine) NodeTag(candidateID string) string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.hash("node", candidateID)
}

// selectedAt reports the effective bucket selection without mutating state.
func (s *site) selectedAt(b int, now time.Time) string {
	if s == nil {
		return ""
	}
	if now.Before(s.candidateUntil[b]) {
		return s.Exceptions[b]
	}
	if now.Before(s.ConfirmedUntil[b]) {
		return s.confirmed[b]
	}
	return s.livePreferred(now)
}

// Decisions returns a bounded copy of current site views and recent events.
// A bucket outside 0..3 disables filtering. Access under the engine lock means
// no internal pointers escape and eviction cannot alias a returned record.
func (e *Engine) Decisions(bucket, siteLimit, eventLimit int) DecisionSnapshot {
	e.mu.Lock()
	defer e.mu.Unlock()
	now := e.now()
	snap := DecisionSnapshot{At: now}
	validFilter := validBucket(bucket)
	if siteLimit > 0 {
		type siteRef struct {
			id   string
			used time.Time
		}
		// Compare in Decisions output order: newer Used first, then SiteID.
		beforeRef := func(a, b siteRef) bool {
			if !a.used.Equal(b.used) {
				return a.used.After(b.used)
			}
			return a.id < b.id
		}
		sitePresent := func(s *site) bool {
			for b := 0; b < 4; b++ {
				if validFilter && b != bucket {
					continue
				}
				nodeID := s.selectedAt(b, now)
				if nodeID == "" {
					continue
				}
				r := s.Nodes[nodeID]
				if (nodeID == s.Exceptions[b] && s.Confirmed) ||
					(r != nil && (r.Real[b].Count > 0 || r.Fails[b] > 0 || s.Slow[b] > 0)) {
					return true
				}
			}
			return false
		}
		top := make([]siteRef, 0, min(siteLimit, len(e.sites)))
		sorted := false
		for elem := e.recency.Front(); elem != nil; elem = elem.Next() {
			id := elem.Value.(string)
			s := e.sites[id]
			if s == nil || !now.Before(s.Until) {
				continue
			}
			if sorted && s.Used.Before(top[len(top)-1].used) {
				break
			}
			if !sitePresent(s) {
				continue
			}
			ref := siteRef{id: id, used: s.Used}
			if len(top) < siteLimit {
				top = append(top, ref)
				if len(top) == siteLimit {
					slices.SortFunc(top, func(a, b siteRef) int {
						if beforeRef(a, b) {
							return -1
						}
						if beforeRef(b, a) {
							return 1
						}
						return 0
					})
					sorted = true
				}
				continue
			}
			if !beforeRef(ref, top[len(top)-1]) {
				continue
			}
			top[len(top)-1] = ref
			for i := len(top) - 1; i > 0 && beforeRef(top[i], top[i-1]); i-- {
				top[i], top[i-1] = top[i-1], top[i]
			}
		}
		if !sorted {
			slices.SortFunc(top, func(a, b siteRef) int {
				if beforeRef(a, b) {
					return -1
				}
				if beforeRef(b, a) {
					return 1
				}
				return 0
			})
		}
		views := make([]DecisionSite, 0, len(top))
		for _, ref := range top {
			s := e.sites[ref.id]
			view := DecisionSite{SiteID: ref.id, Label: s.label, Used: s.Used}
			for b := 0; b < 4; b++ {
				if validFilter && b != bucket {
					continue
				}
				nodeID := s.selectedAt(b, now)
				if nodeID == "" {
					continue
				}
				r := s.Nodes[nodeID]
				active := (nodeID == s.Exceptions[b] && s.Confirmed) ||
					(r != nil && (r.Real[b].Count > 0 || r.Fails[b] > 0 || s.Slow[b] > 0))
				if !active {
					continue
				}
				confirmed := s.confirmed[b] != "" && s.confirmed[b] == nodeID && now.Before(s.ConfirmedUntil[b])
				samples, slowCount := s.votes[b].counts()
				ratio := 0.0
				if samples > 0 {
					ratio = float64(slowCount) / float64(samples)
				}
				bv := DecisionBucket{
					Present: true, Node: nodeID, Confirmed: confirmed, Slow: s.Slow[b],
					SlowSamples: samples, SlowCount: slowCount, SlowRatio: ratio,
					SlowP50Ms: s.votes[b].quantile(.50), SlowP95Ms: s.votes[b].quantile(.95),
				}
				if r != nil {
					bv.AverageMs = r.Real[b].Value
					bv.Samples = r.Real[b].Count
					bv.UpdatedAt = r.Real[b].At
					bv.Failures = r.Fails[b]
				}
				view.Buckets[b] = bv
			}
			views = append(views, view)
		}
		snap.Sites = views
	}
	if eventLimit > 0 && e.decisions != nil && e.decisions.count > 0 {
		if eventLimit > maxDecisionEvents {
			eventLimit = maxDecisionEvents
		}
		events := make([]Decision, 0, min(eventLimit, e.decisions.count))
		for i := 0; i < e.decisions.count && len(events) < eventLimit; i++ {
			idx := (e.decisions.next - 1 - i + maxDecisionEvents*4) % maxDecisionEvents
			d := e.decisions.entries[idx]
			if validFilter && d.Bucket != bucket {
				continue
			}
			events = append(events, d)
		}
		snap.Events = events
	}
	return snap
}
