// SPDX-License-Identifier: AGPL-3.0-only

package smart

import (
	"math"
	"slices"
	"time"
)

// Each key identifies a registered domain and TCP family, not the wider
// service. The monotone queue stores only samples that can become the minimum.
type speedPoint struct {
	At      time.Time
	Elapsed time.Duration
}
type speedHistory struct {
	Minima []speedPoint
	Recent [3]time.Time
}
type speedState struct {
	bucket int
	speedHistory
	source, alternate                  string
	slow                               [3]speedPoint
	baseline, original, first          time.Duration
	verifyUntil, cooldown, preferUntil time.Time
	revision, siteSeq                  uint64
	settled                            bool
}

const speedHistoryLimit = 64

func (h *speedHistory) expire(now time.Time) {
	for len(h.Minima) > 0 && now.Sub(h.Minima[0].At) >= 24*time.Hour {
		h.Minima = h.Minima[1:]
	}
}

// add returns true when the monotone queue reaches capacity and the whole
// baseline is discarded for an explicit cold restart. A candidate dropped at
// capacity could still become the minimum after older points expire, so no
// inexact baseline may survive.
func (h *speedHistory) add(now time.Time, d time.Duration) (cold bool) {
	h.expire(now)
	for len(h.Minima) > 0 && h.Minima[len(h.Minima)-1].Elapsed >= d {
		h.Minima = h.Minima[:len(h.Minima)-1]
	}
	if len(h.Minima) >= speedHistoryLimit {
		h.Minima = nil
		h.Recent = [3]time.Time{}
		return true
	}
	h.Minima = append(h.Minima, speedPoint{now, d})
	h.Recent = [3]time.Time{h.Recent[1], h.Recent[2], now}
	return false
}
func (s *speedState) stop(now time.Time, cooldown time.Duration) {
	s.stopUntil(now, now.Add(cooldown))
}

func (s *speedState) stopUntil(now, cooldown time.Time) {
	s.revision++
	s.siteSeq = 0
	s.source = ""
	s.alternate = ""
	s.verifyUntil = time.Time{}
	s.preferUntil = time.Time{}
	s.first = 0
	s.slow = [3]speedPoint{}
	s.cooldown = cooldown
	s.settled = false
}

// Applied after the normal service choice. Only a subsequent real connection
// can start validation. In-flight tickets cannot complete a different trial.
func (e *Engine) speedPick(key string, now time.Time, ids []string, scores []float64, chosen int, pinned bool, siteID, siteLabel string, bucket int) (int, uint64) {
	s := e.speeds[key]
	if s == nil {
		return chosen, 0
	}
	if pinned {
		s.stop(now, 0)
		return chosen, s.revision
	}
	if s.verifyUntil.IsZero() && s.preferUntil.IsZero() {
		return chosen, s.revision
	}
	if !now.Before(s.verifyUntil) && !now.Before(s.preferUntil) {
		e.stats["speed_expired"]++
		expiry := s.verifyUntil
		if s.preferUntil.After(expiry) {
			expiry = s.preferUntil
		}
		if expiry.IsZero() {
			expiry = now
		}
		// Cooldown starts when the trial/preference actually expired, not
		// when another request happens to look at it.
		s.stopUntil(now, expiry.Add(5*time.Minute))
		return chosen, s.revision
	}
	// The trial belongs to the lease that supplied its slow samples. A
	// shared-service switch wins even before the first alternate is chosen,
	// and even if the service subsequently returns to the original member.
	site := e.sites[siteID]
	owner := s.source
	if s.settled {
		owner = s.alternate
	}
	if site == nil || site.seq[bucket] != s.siteSeq || ids[chosen] != owner {
		s.stop(now, 0)
		return chosen, s.revision
	}
	alt := -1
	for i, id := range ids {
		if id == "" || id == s.source || math.IsInf(scores[i], 1) {
			continue
		}
		if s.alternate != "" && id != s.alternate {
			continue
		}
		if alt < 0 || scores[i] < scores[alt] {
			alt = i
		}
	}
	if alt < 0 {
		s.stop(now, 5*time.Minute)
		e.stats["speed_inconclusive"]++
		return chosen, s.revision
	}
	if s.alternate == "" {
		s.alternate = ids[alt]
		e.stats["speed_trials"]++
	}
	return alt, s.revision
}

// CancelSpeedTrials invalidates pending TCP observations and alternate
// preferences in both address families. A pin is transport-wide and may
// be cleared before another connection reaches the group.
func (e *Engine) CancelSpeedTrials() {
	e.mu.Lock()
	defer e.mu.Unlock()
	now := e.now()
	for _, s := range e.speeds {
		if s.source != "" {
			s.stop(now, 0)
		}
	}
}

// CancelSpeed aborts any active speed validation or preference for a domain
// and TCP family. Transport-wide pins use CancelSpeedTrials instead.
func (e *Engine) CancelSpeed(domain string, bucket int) {
	if domain == "" || !validBucket(bucket) || bucket > 1 {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	_, key, _ := e.siteIDs(domain, bucket)
	if key == "" {
		return
	}
	if s := e.speeds[key]; s != nil {
		s.stop(e.now(), 0)
	}
}

// Transfer is the time between first byte and the first complete MiB.
// No UDP, incomplete response, untrusted timing or speculative traffic.
func (t *Ticket) Transfer(d time.Duration) {
	if t == nil || t.bucket > 1 || d <= 0 || d > 24*time.Hour {
		return
	}
	e := t.engine
	e.mu.Lock()
	defer e.mu.Unlock()
	if t.generation != e.generation {
		return
	}
	if t.measured || !t.responded || e.frozen[t.bucket] {
		return
	}
	t.measured = true
	now := e.now()
	e.stats["mib_samples"]++
	e.stats["mib_us_total"] += uint64(d.Microseconds())
	e.stats["dial_to_mib_us_total"] += uint64((t.firstDelay + d).Microseconds())
	if t.speedKey == "" || t.pinned {
		return
	}
	site := e.sites[t.site]
	s := e.speeds[t.speedKey]
	live := site != nil && now.Before(site.Until) && site.selectionActive(t.bucket, now)
	if s != nil && (!s.verifyUntil.IsZero() || !s.preferUntil.IsZero()) && (!live || site.seq[t.bucket] != s.siteSeq) {
		s.stop(now, 0)
	}
	// Reject stale data before recording either the first alternate
	// measurement or a new baseline. Never invalidate a newer trial merely
	// because a previous ticket arrived late.
	if !live || site.seq[t.bucket] != t.seq {
		return
	}
	if s == nil {
		if t.speedRevision != 0 {
			return
		}
		if len(e.speeds) >= maxSites {
			var oldest string
			var at time.Time
			for k, v := range e.speeds {
				if oldest == "" || v.Recent[2].Before(at) {
					oldest, at = k, v.Recent[2]
				}
			}
			delete(e.speeds, oldest)
			e.stats["speed_evictions"]++
		}
		s = &speedState{}
		e.speeds[t.speedKey] = s
	}
	if t.speedRevision != s.revision {
		return
	}
	s.bucket = t.bucket
	s.expire(now)
	hadHistory := len(s.Minima) > 0
	recent0 := s.Recent[0]
	if s.add(now, d) {
		cooldown := s.cooldown
		s.stop(now, 0)
		s.cooldown = cooldown
		e.stats["speed_history_resets"]++
		return
	}
	if now.Before(s.cooldown) || now.Before(s.preferUntil) {
		return
	}
	if !s.verifyUntil.IsZero() {
		if !now.Before(s.verifyUntil) || s.alternate != t.node {
			return
		}
		if s.first == 0 {
			s.first = d
			return
		}
		median := (s.first + d) / 2
		switch {
		case median*5 <= s.original*3 && median <= 2*s.baseline:
			s.preferUntil = now.Add(10 * time.Minute)
			s.verifyUntil = time.Time{}
			s.settled = true
			s.revision++
			label := site.label
			e.confirmBucket(site, t, now)
			site.SwitchAt[t.bucket] = now
			e.bumpSiteBucket(site, t.bucket)
			s.siteSeq = site.seq[t.bucket]
			e.recordDecision(Decision{
				At: now, SiteID: t.site, SiteLabel: label, Bucket: t.bucket,
				From: s.source, To: s.alternate, Reason: ReasonSlowTransfer,
				LatencyMs:     float64(median) / float64(time.Millisecond),
				BestMs:        float64(s.baseline) / float64(time.Millisecond),
				TrialRevision: s.revision,
			})
			e.stats["speed_degraded"]++
		case median > 3*s.baseline && median*4 >= s.original*3 && median*4 <= s.original*5:
			e.recordDecision(Decision{
				At: now, SiteID: t.site, SiteLabel: site.label, Bucket: t.bucket,
				From: s.source, Reason: ReasonSiteLimited,
				LatencyMs:     float64(median) / float64(time.Millisecond),
				BestMs:        float64(s.baseline) / float64(time.Millisecond),
				TrialRevision: s.revision,
			})
			s.stop(now, 10*time.Minute)
			e.stats["speed_site_limited"]++
		default:
			s.stop(now, 5*time.Minute)
			e.stats["speed_inconclusive"]++
		}
		return
	}
	if s.source != t.node || s.siteSeq != t.seq {
		s.slow = [3]speedPoint{}
		s.source = t.node
		s.siteSeq = t.seq
	}
	if !hadHistory || now.Sub(recent0) >= 24*time.Hour {
		s.slow = [3]speedPoint{}
		return
	}
	best := s.Minima[0].Elapsed
	if d <= 3*best || d-best < 500*time.Millisecond {
		s.slow = [3]speedPoint{}
		return
	}
	s.slow = [3]speedPoint{s.slow[1], s.slow[2], {now, d}}
	if now.Sub(s.slow[0].At) > 10*time.Minute {
		return
	}
	times := []time.Duration{s.slow[0].Elapsed, s.slow[1].Elapsed, d}
	slices.Sort(times)
	s.baseline = best
	s.original = times[1]
	s.verifyUntil = now.Add(2 * time.Minute)
	s.revision++
	e.stats["speed_suspected"]++
}
