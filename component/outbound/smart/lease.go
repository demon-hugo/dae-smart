// SPDX-License-Identifier: AGPL-3.0-only

package smart

import (
	"math"
	"time"
)

// LeaseScope identifies one immutable membership and priority configuration.
// A non-zero size gives each generation a distinct address across hot reloads.
type LeaseScope struct{ marker byte }

type leaseHint struct {
	scope  *LeaseScope
	second int64
	index  int
	backup int
	span   int
	best   float64
	media  bool
}

func (r *record) cooling(b int, now time.Time) bool {
	return r != nil && r.Fails[b] >= 2 && (now.Sub(r.FailureAt[b]) < time.Minute || now.Before(r.TrialUntil[b]))
}

func (s *site) selected(bucket int) string {
	if id := s.Exceptions[bucket]; id != "" {
		return id
	}
	if !s.preferredConfirmed {
		return ""
	}
	return s.Preferred
}

// Reuse skips ranking only when the normal selection must keep the same exit.
// admit checks current health under the engine lock and must not call back
// into the engine. Each connection still receives its own observation ticket.
func (e *Engine) Reuse(domain string, b int, scope *LeaseScope, admit func(int) (Candidate, bool)) (int, *Ticket) {
	if scope == nil || domain == "" || !validBucket(b) {
		return -1, nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	now := e.now()
	if e.frozen[b] || now.Sub(e.pruned) >= time.Minute || (!e.pendingNext.IsZero() && !now.Before(e.pendingNext)) {
		return -1, nil
	}
	sid, key, label := e.siteIDs(domain, b)
	s := e.sites[sid]
	if s != nil {
		e.expireSiteBuckets(s, now)
	}
	if s == nil || !s.Confirmed || !now.Before(s.Until) || s.Slow[b] >= 3 || s.SlowWindow[b] != now.Unix()/10 {
		return -1, nil
	}
	if label != "" {
		s.label = label
	}
	h := s.recent[b]
	if h.scope != scope || h.second != now.Unix() || h.media != isMediaDomain(domain) {
		return -1, nil
	}
	id := s.selected(b)
	if id == "" || s.confirmed[b] != id || !now.Before(s.ConfirmedUntil[b]) {
		return -1, nil
	}
	n, r := e.nodes[id], s.Nodes[id]
	if n == nil || r == nil || r.Fails[b] != 0 || !r.TrialUntil[b].IsZero() {
		return -1, nil
	}
	var revision uint64
	if st := e.speeds[key]; st != nil {
		if !st.verifyUntil.IsZero() || !st.preferUntil.IsZero() {
			return -1, nil
		}
		revision = st.revision
	}
	c, ok := admit(h.index)
	if !ok || c.Pinned || c.Index != h.index || e.hash("node", c.ID) != id {
		return -1, nil
	}
	e.touchSite(s, now)
	n.Used = now
	e.hot.leaseHits++
	hasBackup := false
	if h.backup >= 0 {
		alt, alive := admit(h.backup)
		hasBackup = alive && alt.Index == h.backup && !alt.Pinned && alt.ID != "" && alt.ID != c.ID &&
			validLeasePriority(alt.Priority) && !s.Nodes[e.hash("node", alt.ID)].cooling(b, now)
	}
	if !hasBackup {
		// A cached backup may have died since this lease was made. Rescan the
		// same candidate span read-only so remaining live members can still
		// reserve retry budget.
		for idx := 0; idx < h.span; idx++ {
			if idx == h.index || idx == h.backup {
				continue
			}
			alt, alive := admit(idx)
			if !alive || alt.Index != idx || alt.Pinned || alt.ID == "" || alt.ID == c.ID ||
				!validLeasePriority(alt.Priority) {
				continue
			}
			if s.Nodes[e.hash("node", alt.ID)].cooling(b, now) {
				continue
			}
			hasBackup = true
			break
		}
	}
	t := &Ticket{hasBackup: hasBackup, engine: e, site: sid, node: id, bucket: b, best: h.best, priority: c.Priority, speedKey: key, speedRevision: revision}
	ticket := e.issue(t, s, domain)
	e.hot.selectionReasons[selectionReasonReuse]++
	return h.index, ticket
}

func validLeasePriority(priority float64) bool {
	return !math.IsNaN(priority) && !math.IsInf(priority, 0) && priority >= 0
}
