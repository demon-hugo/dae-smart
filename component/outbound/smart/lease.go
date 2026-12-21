// SPDX-License-Identifier: AGPL-3.0-only

package smart

import "time"

// LeaseScope identifies one immutable membership and priority configuration.
// A non-zero size gives each generation a distinct address across hot reloads.
type LeaseScope struct{ marker byte }

type leaseHint struct {
	scope  *LeaseScope
	second int64
	index  int
	best   float64
}

func (s *site) selected(bucket int) string {
	if id := s.Exceptions[bucket]; id != "" {
		return id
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
	if h.scope != scope || h.second != now.Unix() {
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
	t := &Ticket{engine: e, site: sid, node: id, bucket: b, best: h.best, priority: c.Priority, speedKey: key, speedRevision: revision}
	return h.index, e.issue(t, s)
}
