// SPDX-License-Identifier: AGPL-3.0-only
// Package smart implements independent local connection-quality selection.
package smart

import (
	"container/list"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"hash"
	"hash/maphash"
	"math"
	"net/netip"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	siteTTL        = time.Hour
	freshTTL       = 30 * time.Minute
	siteSlowWindow = 5 * time.Minute
	maxSites       = 4096
	maxNodes       = 8192
)

type Candidate struct {
	Pinned      bool
	Index       int
	ID          string
	Priority    float64
	Probe       time.Duration
	probeConfig string
}
type average struct {
	Value   float64
	At      time.Time
	Count   uint64
	Second  int64
	Sum     float64
	Samples int
	Base    float64
	Alpha   float64
}

func (a *average) add(value float64, now time.Time) {
	second := now.Unix()
	if a.Count == 0 || now.Sub(a.At) >= freshTTL || now.Before(a.At) {
		a.Value = value
		a.At = now
		a.Second = second
		a.Sum = value
		a.Samples = 1
		a.Count = 1
		a.Base = 0
		a.Alpha = 1
		return
	}
	if a.Second != second {
		delta := math.Max(1, math.Min(60, now.Sub(a.At).Seconds()))
		a.Base = a.Value
		a.Alpha = 1 - math.Exp2(-delta/120)
		a.Sum = 0
		a.Samples = 0
		a.Second = second
	}
	a.Sum += value
	a.Samples++
	a.Count++
	a.Value = a.Base + a.Alpha*(a.Sum/float64(a.Samples)-a.Base)
	a.At = now
}
func (a *average) fresh(now time.Time) bool {
	if a.Count == 0 {
		return false
	}
	age := now.Sub(a.At)
	return age >= 0 && age < freshTTL
}

type node struct {
	Real      [4]average
	Media     [4]average
	Probes    []probeSample `json:",omitempty"`
	Jitter    [4]average
	Loss      [4]average
	Failure   [4]float64
	FailureAt [4]time.Time
	// flake is a small per-node penalty added by single connection failures
	// across all sites; multi-service outages still use Failure.
	flake   [4]float64
	flakeAt [4]time.Time
	Used    time.Time
}
type record struct {
	failureEpoch [4]uint64 // identifies the uninterrupted failure streak

	TrialUntil [4]time.Time
	Real       [4]average
	Media      [4]average
	Fails      [4]int
	FailureAt  [4]time.Time
}

func (r *record) lastActive() time.Time {
	var latest time.Time
	for b := 0; b < 4; b++ {
		if r.Real[b].At.After(latest) {
			latest = r.Real[b].At
		}
		if r.Media[b].At.After(latest) {
			latest = r.Media[b].At
		}
		if r.FailureAt[b].After(latest) {
			latest = r.FailureAt[b]
		}
	}
	return latest
}

type site struct {
	label      string        // transient display identity, never serialized
	entry      *list.Element // position in the group's transient LRU
	recent     [4]leaseHint  // transient indices, never written to disk
	Confirmed  bool
	Preferred  string
	Exceptions [4]string
	Until      time.Time
	// ConfirmedUntil persists each bucket's successful binding expiry. Old
	// snapshots leave it zero and fall back to the single Until value.
	ConfirmedUntil [4]time.Time
	Seq            uint64
	seq            [4]uint64
	Nodes          map[string]*record
	Used           time.Time
	Slow           [4]int
	SlowWindow     [4]int64
	SwitchAt       [4]time.Time
	slowStreak     [4][2]int
	slowClassAt    [4][2]time.Time
	votes          [4]slowVotes
	slowAt         [4]time.Time // transient time of the last slow window sample
	// confirmed tracks the last node that actually confirmed this bucket's
	// lease. It is runtime-only: snapshots persist only successful bindings.
	confirmed          [4]string
	candidateUntil     [4]time.Time
	preferredConfirmed bool
}
type event struct {
	prev, next *event
	live       bool
	At         time.Time
	Node, Site string
	Bucket     int
	Failed     bool
	Silent     bool
	IPOnly     bool
	Ticket     *Ticket
	prevFlake  float64
	prevAt     time.Time
	flakeSet   bool
	prevFails  int
	prevFailAt time.Time
	prevTrial  time.Time
	recordSet  bool
}
type pending struct {
	At     time.Time
	Ticket *Ticket
	Silent bool
}

// Retain exact admission times. At most maxFailureEvents failures can
// contribute, so one more than a quarter of that many successes rules
// out an 80% failure rate. Every count reported at freeze time is exact.
const maxFailureEvents = 8192
const successLimit = maxFailureEvents/4 + 1

type successWindow struct {
	times []time.Time
	head  int
}

func (w *successWindow) add(now time.Time) {
	if len(w.times) < successLimit {
		w.times = append(w.times, now)
		return
	}
	w.times[w.head] = now
	w.head = (w.head + 1) % successLimit
}

func (w *successWindow) count(now time.Time) int {
	// Search the logical, oldest-first order even after the ring wraps.
	n := len(w.times)
	expired := sort.Search(n, func(i int) bool {
		return now.Sub(w.times[(w.head+i)%n]) < 10*time.Second
	})
	return n - expired
}

// Per-window slow evidence is counted independently for page and media
// responses so fast page traffic cannot hide a slow video CDN (or vice
// versa). A category with a slow majority takes the window unless it is a
// single stray sample among another active category.
type categoryVotes struct {
	slow, fast int
	latency    [len(slowLatencyBounds) + 1]uint32
}

var slowLatencyBounds = [...]float64{50, 100, 200, 500, 1000, 2000, 5000}

func slowLatencyIndex(ms float64) int {
	for i, bound := range slowLatencyBounds {
		if ms <= bound {
			return i
		}
	}
	return len(slowLatencyBounds)
}

type slowVotes struct {
	base    [2]int
	classes [2]categoryVotes
	applied [2]bool
	lastAt  time.Time
}

func (v *slowVotes) hasSamples() bool {
	return v.classes[slowClassPage].slow+v.classes[slowClassPage].fast+
		v.classes[slowClassMedia].slow+v.classes[slowClassMedia].fast > 0
}

const (
	slowClassPage = iota
	slowClassMedia
)

func (c *categoryVotes) addLatency(ms float64) {
	if ms <= 0 || ms > 5000 {
		if ms > 5000 {
			ms = 5000
		} else {
			return
		}
	}
	c.latency[slowLatencyIndex(ms)]++
}

func (v *slowVotes) counts() (samples, slow int) {
	for i := range v.classes {
		samples += v.classes[i].slow + v.classes[i].fast
		slow += v.classes[i].slow
	}
	return samples, slow
}

func (v *slowVotes) quantile(p float64) float64 {
	var hist [len(slowLatencyBounds) + 1]uint64
	var total uint64
	for i := range v.classes {
		for j, n := range v.classes[i].latency {
			hist[j] += uint64(n)
			total += uint64(n)
		}
	}
	if total == 0 {
		return 0
	}
	target := uint64(math.Ceil(p * float64(total)))
	if target == 0 {
		target = 1
	}
	var cumulative uint64
	for i, n := range hist {
		cumulative += n
		if cumulative >= target {
			upper := 5000.0
			if i < len(slowLatencyBounds) {
				upper = slowLatencyBounds[i]
			}
			lower := 0.0
			if i > 0 {
				lower = slowLatencyBounds[i-1]
			}
			return lower + (upper-lower)/2
		}
	}
	return 5000
}

func (v *slowVotes) slowClasses(final bool) (page, media bool) {
	activeClasses := 0
	for i := range v.classes {
		if v.classes[i].slow+v.classes[i].fast > 0 {
			activeClasses++
		}
	}
	classSlow := func(class int) bool {
		c := &v.classes[class]
		n := c.slow + c.fast
		if n == 0 || c.slow <= c.fast {
			return false
		}
		if class == slowClassMedia {
			// A single media sample is provisional until more media evidence
			// arrives or the window closes; page traffic must not turn one
			// stray media response into a switch.
			return n >= 2 || (final && activeClasses == 1)
		}
		return n >= 2 || activeClasses == 1
	}
	return classSlow(slowClassPage), classSlow(slowClassMedia)
}

func (v *slowVotes) isSlow() bool {
	page, media := v.slowClasses(false)
	return page || media
}

func (s *site) refreshSlowStreak(b int) {
	maxStreak := 0
	var latest time.Time
	for class := range s.slowStreak[b] {
		if streak := s.slowStreak[b][class]; streak > maxStreak {
			maxStreak = streak
		}
		if s.slowStreak[b][class] > 0 && s.slowClassAt[b][class].After(latest) {
			latest = s.slowClassAt[b][class]
		}
	}
	s.Slow[b] = maxStreak
	if maxStreak == 0 {
		s.slowAt[b] = time.Time{}
	} else {
		s.slowAt[b] = latest
	}
}

func (s *site) rollSlowWindow(b int, now time.Time) {
	window := now.Unix() / 10
	if s.SlowWindow[b] == window {
		return
	}
	if s.SlowWindow[b] != 0 {
		v := &s.votes[b]
		if v.hasSamples() {
			pageSlow, mediaSlow := v.slowClasses(true)
			slowNow := [2]bool{pageSlow, mediaSlow}
			for class := range v.classes {
				c := &v.classes[class]
				if c.slow+c.fast == 0 {
					continue
				}
				if slowNow[class] {
					if !v.applied[class] {
						s.slowStreak[b][class] = v.base[class] + 1
						s.slowClassAt[b][class] = v.lastAt
					}
				} else {
					s.slowStreak[b][class] = 0
					s.slowClassAt[b][class] = time.Time{}
				}
			}
		}
	}
	for class := range s.slowStreak[b] {
		if s.slowStreak[b][class] > 0 && (s.slowClassAt[b][class].IsZero() || now.Sub(s.slowClassAt[b][class]) > siteSlowWindow) {
			s.slowStreak[b][class] = 0
			s.slowClassAt[b][class] = time.Time{}
		}
	}
	s.refreshSlowStreak(b)
	s.votes[b] = slowVotes{base: s.slowStreak[b]}
	s.SlowWindow[b] = window
}

func (s *site) observeSlow(b int, now time.Time, slow bool, media bool, latencyMs float64) {
	s.rollSlowWindow(b, now)
	v := &s.votes[b]
	class := slowClassPage
	if media {
		class = slowClassMedia
	}
	if slow {
		v.classes[class].slow++
	} else {
		v.classes[class].fast++
	}
	v.classes[class].addLatency(latencyMs)
	v.lastAt = now
	pageSlow, mediaSlow := v.slowClasses(false)
	slowNow := [2]bool{pageSlow, mediaSlow}
	for c := range v.classes {
		classVotes := &v.classes[c]
		if classVotes.slow+classVotes.fast == 0 {
			continue
		}
		if slowNow[c] {
			if !v.applied[c] {
				s.slowStreak[b][c] = v.base[c] + 1
				v.applied[c] = true
			}
			s.slowClassAt[b][c] = now
		} else if v.applied[c] || classVotes.fast > 0 {
			s.slowStreak[b][c] = 0
			s.slowClassAt[b][c] = time.Time{}
			v.applied[c] = false
			v.base[c] = 0
		}
	}
	s.refreshSlowStreak(b)
}

// isMediaDomain separates YouTube's page/video metadata from its video CDN
// hosts within the shared Google service. Only the host is inspected; no
// domain ever enters metrics or snapshots.
func isMediaDomain(domain string) bool {
	host := domain
	if i := strings.IndexByte(host, ':'); i >= 0 {
		host = host[:i]
	}
	host = strings.TrimSuffix(host, ".")
	const suffix = "googlevideo.com"
	if len(host) < len(suffix) {
		return false
	}
	start := len(host) - len(suffix)
	if !strings.EqualFold(host[start:], suffix) {
		return false
	}
	return start == 0 || host[start-1] == '.'
}

// identitySet2 keeps only the distinct identities needed for recovery
// decisions (at most two nodes and two sites per 10s window).
type identitySet2 struct {
	ids [2]string
	n   int
}

func (s *identitySet2) add(id string) {
	if id == "" {
		return
	}
	for i := 0; i < s.n; i++ {
		if s.ids[i] == id {
			return
		}
	}
	if s.n < len(s.ids) {
		s.ids[s.n] = id
		s.n++
	}
}

func (s *identitySet2) otherThan(id string) string {
	for i := 0; i < s.n; i++ {
		if s.ids[i] != id {
			return s.ids[i]
		}
	}
	if s.n > 0 {
		return s.ids[0]
	}
	return ""
}

type recovery struct {
	Window                     int64
	PreviousNode, PreviousSite string
	Nodes, Sites               identitySet2
}

// Lookup entries contain only keyed identifiers. The transient lookup key
// uses 128 bits of keyed maphash so the per-selection path stays fast; all
// persistent identifiers still use the engine's HMAC key.
type siteLookup struct {
	digest      [2]uint64
	site        string
	label       string
	speedSource string
	speed       [2]string
}

// Allocate a set only when a host hashes to it. The full keyed digest
// distinguishes hosts within a set. Collisions can only cause a miss.
type lookupSet struct {
	entries [8]siteLookup
	next    uint8
}

// A candidate position is only a hint. Verify the input identity on every
// use, and read live node data under e.mu. No health or score is cached.
type candidateRef struct {
	input, id string
	node      *node
}

type pickBuffers struct {
	refs          []candidateRef
	ids           []string
	scores, known []float64
}

// hotStats keeps the per-selection and first-response counters out of the
// string-keyed stats map. All fields are protected by Engine.mu.
type hotStats struct {
	selections       uint64
	selectionBuckets [4]uint64
	selectionReasons [7]uint64
	responses        uint64
	responseBuckets  [4]uint64
	leaseHits        uint64
}

const (
	selectionReasonInitial = iota
	selectionReasonSticky
	selectionReasonFasterMember
	selectionReasonConnectionFailure
	selectionReasonSpeedTrial
	selectionReasonPinned
	selectionReasonReuse
)

var selectionReasonNames = [7]string{
	"selection_reason_initial",
	"selection_reason_sticky",
	"selection_reason_faster_member",
	"selection_reason_connection_failure",
	"selection_reason_speed_trial",
	"selection_reason_pinned",
	"selection_reason_reuse",
}

// Engine owns one group's learning. All entry points are safe concurrently.
type Engine struct {
	lookup           [64]*lookupSet
	recency          list.List // most recently used site ID first
	lookupMAC        hash.Hash
	lookupSeeds      [2]maphash.Seed
	lookupInput      [320]byte
	lookupSum        [sha256.Size]byte
	hot              hotStats
	scratch          pickBuffers
	speeds           map[string]*speedState
	frozenSince      [4]time.Time
	successes        [4]successWindow
	pendingNext      time.Time
	nodeIDs          map[string]string
	pruned           time.Time
	mu               sync.Mutex
	now              func() time.Time
	key              [32]byte
	nodes            map[string]*node
	sites            map[string]*site
	events           failureHistory
	pending          []pending
	frozen           [4]bool
	frozenIdle       [4]bool
	frozenIdleSince  [4]time.Time
	lastBucketActive [4]time.Time
	generation       uint64
	recovery         [4]recovery
	stats            map[string]uint64
	retries          atomic.Uint64
	missing          [len(missingReasonNames)]atomic.Uint64
	sequence         uint64
	round            uint64
	store            *storage
	group            string
	decisions        *decisionRing
}

func New() *Engine {
	e := &Engine{speeds: map[string]*speedState{}, now: time.Now, nodes: map[string]*node{}, sites: map[string]*site{}, stats: map[string]uint64{}}
	if _, err := rand.Read(e.key[:]); err != nil {
		panic(err)
	}
	e.lookupSeeds[0] = maphash.MakeSeed()
	e.lookupSeeds[1] = maphash.MakeSeed()
	return e
}
func (e *Engine) hash(kind, value string) string {
	if kind == "node" {
		if id := e.nodeIDs[value]; id != "" {
			return id
		}
	}
	sum := e.digest(kind, value)
	id := hex.EncodeToString(sum[:])
	if kind == "node" {
		if e.nodeIDs == nil || len(e.nodeIDs) >= maxNodes {
			e.nodeIDs = map[string]string{}
		}
		e.nodeIDs[value] = id
	}
	return id
}
func clampLatency(v time.Duration) float64 {
	return math.Max(1, math.Min(5000, float64(v)/float64(time.Millisecond)))
}
func validBucket(b int) bool { return b >= 0 && b < 4 }
func (e *Engine) node(id string, now time.Time) *node {
	n := e.nodes[id]
	if n == nil {
		if len(e.nodes) >= maxNodes {
			var old string
			var used time.Time
			for id, n := range e.nodes {
				if old == "" || n.Used.Before(used) {
					old = id
					used = n.Used
				}
			}
			e.removeNode(old)
			e.stats["evictions"]++
		}
		n = &node{}
		e.nodes[id] = n
	}
	n.Used = now
	return n
}
func (e *Engine) removeNode(id string) {
	delete(e.nodes, id)
	e.scratch.refs = nil
}

func (e *Engine) prune(now time.Time) {
	for id, s := range e.sites {
		if !now.Before(s.Until) && !e.siteHasRetainedFailure(s, now) {
			e.removeSite(id)
		}
	}
	e.trimSites(maxSites)
}

// siteHasRetainedFailure keeps an expired candidate lease container alive
// while a site-record cooldown or decayable failure penalty is still active.
// The lease deadline remains expired, so only the learned failure state is
// retained; the next usable selection establishes a fresh lease.
func (e *Engine) siteHasRetainedFailure(s *site, now time.Time) bool {
	if s == nil {
		return false
	}
	for _, r := range s.Nodes {
		if r == nil {
			continue
		}
		for b := 0; b < 4; b++ {
			if r.cooling(b, now) {
				return true
			}
			if r.Fails[b] > 0 && !r.FailureAt[b].IsZero() {
				age := now.Sub(r.FailureAt[b])
				if age >= 0 && age < failurePenaltyWindow {
					return true
				}
			}
		}
	}
	return false
}

func (e *Engine) touchSite(s *site, now time.Time) {
	s.Used = now
	e.recency.MoveToFront(s.entry)
}

func (e *Engine) removeSite(id string) {
	s := e.sites[id]
	e.recency.Remove(s.entry)
	s.entry = nil
	delete(e.sites, id)
}

func (e *Engine) newSiteSequence(s *site) {
	e.sequence++
	s.Seq = e.sequence
	for b := range s.seq {
		s.seq[b] = e.sequence
	}
}

func (e *Engine) bumpSiteBucket(s *site, b int) {
	e.sequence++
	s.seq[b] = e.sequence
	s.Seq = e.sequence
	s.Slow[b] = 0
	s.slowAt[b] = time.Time{}
	s.SlowWindow[b] = 0
	s.slowStreak[b] = [2]int{}
	s.slowClassAt[b] = [2]time.Time{}
	s.votes[b] = slowVotes{}
}

// expireSiteBuckets clears per-bucket confirmation and provisional candidate
// leases whose own deadline has passed. Restoring a bucket's confirmed member
// changes its sequence so late feedback for the expired candidate is ignored.
func (e *Engine) expireSiteBuckets(s *site, now time.Time) {
	if s == nil {
		return
	}
	for b := range s.confirmed {
		if s.confirmed[b] != "" && !now.Before(s.ConfirmedUntil[b]) {
			s.confirmed[b] = ""
			s.ConfirmedUntil[b] = time.Time{}
		}
		if now.Before(s.candidateUntil[b]) {
			continue
		}
		s.candidateUntil[b] = time.Time{}
		if s.Exceptions[b] != s.confirmed[b] {
			s.Exceptions[b] = s.confirmed[b]
			e.bumpSiteBucket(s, b)
		}
	}
	s.refreshPreferred(now)
}

// A shared preference needs a live confirmation of that exact member.
// Use the same fallback order as the persisted snapshot.
func (s *site) livePreferred(now time.Time) string {
	var first string
	for b, id := range s.confirmed {
		if id == "" || !now.Before(s.ConfirmedUntil[b]) {
			continue
		}
		if id == s.Preferred {
			return id
		}
		if first == "" {
			first = id
		}
	}
	return first
}

func (s *site) refreshPreferred(now time.Time) {
	id := s.livePreferred(now)
	s.Confirmed = id != ""
	s.preferredConfirmed = s.Confirmed
	if s.Confirmed {
		s.Preferred = id
	}
}

func (s *site) bindCandidate(b int, id string, now time.Time) {
	s.Exceptions[b] = id
	if s.confirmed[b] == id && now.Before(s.ConfirmedUntil[b]) {
		s.candidateUntil[b] = time.Time{}
		return
	}
	s.candidateUntil[b] = now.Add(10 * time.Second)
	if s.Until.Before(s.candidateUntil[b]) {
		s.Until = s.candidateUntil[b]
	}
}

func (s *site) selectionActive(b int, now time.Time) bool {
	if s.Exceptions[b] != "" {
		return now.Before(s.candidateUntil[b]) || (s.confirmed[b] == s.Exceptions[b] && now.Before(s.ConfirmedUntil[b]))
	}
	return s.preferredConfirmed && s.livePreferred(now) != ""
}

// At capacity, reuse the least-recently-used slot and one record. Tickets
// carry IDs and a sequence, never pointers to either object. Save takes a
// deep copy under this same lock. No old learning may cross the eviction.
func (e *Engine) reserveSite(id, chosen, label string, now time.Time) *site {
	var s *site
	if len(e.sites) == maxSites {
		entry := e.recency.Back()
		old := entry.Value.(string)
		s = e.sites[old]
		delete(e.sites, old)
		e.stats["evictions"]++
		nodes := s.Nodes
		var r *record
		if nodes != nil {
			r = nodes[s.Preferred]
		}
		if nodes == nil {
			nodes = make(map[string]*record)
		} else {
			clear(nodes)
		}
		if r != nil {
			*r = record{}
			nodes[chosen] = r
		}
		entry.Value = id
		*s = site{label: label, entry: entry, Nodes: nodes}
	} else {
		s = &site{label: label, entry: e.recency.PushFront(id), Nodes: make(map[string]*record)}
	}
	s.Preferred = chosen
	s.Until = now.Add(10 * time.Second)
	e.newSiteSequence(s)
	e.sites[id] = s
	return s
}

func siteDisplayLabel(registered, service string) string {
	switch service {
	case "service-google":
		return "Google"
	case "service-microsoft":
		return "Microsoft"
	case "service-openai":
		return "OpenAI"
	default:
		if service != "" && service != registered {
			return service
		}
		return registered
	}
}

func (e *Engine) trimSites(limit int) {
	for len(e.sites) > limit {
		e.removeSite(e.recency.Back().Value.(string))
		e.stats["evictions"]++
	}
	for len(e.nodes) > maxNodes {
		var oldest string
		var at time.Time
		for id, n := range e.nodes {
			if oldest == "" || n.Used.Before(at) {
				oldest = id
				at = n.Used
			}
		}
		e.removeNode(oldest)
		e.stats["evictions"]++
	}
}
func (e *Engine) score(id string, b int, s *site, now time.Time, fallback float64, priority float64) float64 {
	return e.nodes[id].score(id, b, s, now, fallback, priority)
}

const failurePenaltyWindow = 5 * time.Minute

// decayPenalty fades a failure penalty linearly to zero over window so a
// recovered line does not snap back from a cliff after a fixed minute.
func decayPenalty(value float64, age, window time.Duration) float64 {
	if value <= 0 || age < 0 || age >= window {
		return 0
	}
	return value * (1 - float64(age)/float64(window))
}

func (n *node) score(id string, b int, s *site, now time.Time, fallback float64, priority float64) float64 {
	return n.scoreFor(id, b, s, now, fallback, priority, "")
}
func (n *node) scoreFor(id string, b int, s *site, now time.Time, fallback, priority float64, config string) float64 {
	return n.scoreForClass(id, b, s, now, fallback, priority, config, false)
}
func (n *node) scoreForClass(id string, b int, s *site, now time.Time, fallback, priority float64, config string, media bool) float64 {
	value := fallback
	if n != nil {
		r, p := &n.Real[b], n.probe(b, config)
		if media {
			r = &n.Media[b]
		}
		real, probe := r.fresh(now), p != nil && p.fresh(now)
		if real && probe {
			value = .85*r.Value + .15*p.Value
		} else if real {
			value = r.Value
		} else if probe {
			value = p.Value
		}
		if s != nil {
			if rec := s.Nodes[id]; rec != nil {
				a := &rec.Real[b]
				if media {
					a = &rec.Media[b]
				}
				if a.Count >= 3 && a.fresh(now) {
					value = .7*a.Value + .3*value
				}
				if fails := rec.Fails[b]; fails > 0 {
					value += decayPenalty(math.Min(2000, float64(fails)*500), now.Sub(rec.FailureAt[b]), failurePenaltyWindow)
				}
			}
		}
		if j := n.Jitter[b]; j.fresh(now) {
			value += .5 * j.Value
		}
		if n.Loss[b].fresh(now) {
			value += 5000 * n.Loss[b].Value
		}
		if failure := n.Failure[b]; failure > 0 {
			value += decayPenalty(failure, now.Sub(n.FailureAt[b]), failurePenaltyWindow)
		}
		if flake := n.flake[b]; flake > 0 {
			value += decayPenalty(flake, now.Sub(n.flakeAt[b]), failurePenaltyWindow)
		}
	}
	return value * priority
}

// Called under e.mu. Keep the on-disk HMAC input exactly kind || NUL ||
// value and return a copy so later hashes cannot change previous IDs.
func (e *Engine) digest(kind, value string) [sha256.Size]byte {
	if e.lookupMAC == nil {
		e.lookupMAC = hmac.New(sha256.New, e.key[:])
	}
	h := e.lookupMAC
	h.Reset()
	// Reuse the MAC input and output under e.mu. Long inputs still get
	// hashed in full, and no cleartext domain is retained in the scratch.
	input := append(e.lookupInput[:0], kind...)
	input = append(input, 0)
	input = append(input, value...)
	h.Write(input)
	clear(input)
	h.Sum(e.lookupSum[:0])
	return e.lookupSum
}

func (e *Engine) lookupDigest(domain string) [2]uint64 {
	return [2]uint64{
		maphash.String(e.lookupSeeds[0], domain),
		maphash.String(e.lookupSeeds[1], domain),
	}
}

func (e *Engine) lookupHost(domain string) *siteLookup {
	key := e.lookupDigest(domain)
	index := int(key[0] % uint64(len(e.lookup)))
	set := e.lookup[index]
	if set == nil {
		set = new(lookupSet)
		e.lookup[index] = set
	}
	for i := range set.entries {
		if set.entries[i].digest == key {
			return &set.entries[i]
		}
	}
	slot := &set.entries[set.next]
	set.next = (set.next + 1) % uint8(len(set.entries))
	*slot = siteLookup{digest: key}
	if rest, ok := strings.CutPrefix(domain, "ip:"); ok {
		if addr, err := netip.ParseAddr(rest); err == nil {
			addr = addr.Unmap()
			if addr.Zone() != "" {
				addr = addr.WithZone("")
			}
			if addr.IsValid() {
				key := "ip:" + addr.String()
				slot.site = e.hash("site", key)
				slot.label = addr.String()
				slot.speedSource = key
			}
		}
		return slot
	}
	registered, name := Site(domain)
	if name != "" {
		slot.site = e.hash("site", name)
		slot.label = siteDisplayLabel(registered, name)
		slot.speedSource = registered
	}
	return slot
}

func (e *Engine) siteIDs(domain string, bucket int) (string, string, string) {
	if domain == "" {
		return "", "", ""
	}
	slot := e.lookupHost(domain)
	if bucket >= 2 {
		return slot.site, "", slot.label
	}
	if slot.speedSource != "" && slot.speed[bucket] == "" {
		slot.speed[bucket] = e.hash(bucketNames[bucket], slot.speedSource)
	}
	return slot.site, slot.speed[bucket], slot.label
}

// Pick atomically reserves a service's candidate before dialing.
func (e *Engine) Pick(domain string, bucket int, candidates []Candidate) (int, *Ticket) {
	return e.PickWithScope(domain, bucket, candidates, nil)
}

// PickWithScope lets a fixed group reuse a confirmed choice within this second.
func (e *Engine) PickWithScope(domain string, bucket int, candidates []Candidate, scope *LeaseScope) (int, *Ticket) {
	return e.PickWithScopeContext(context.Background(), domain, bucket, candidates, scope)
}

func contextExpired(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	if ctx.Err() != nil {
		return true
	}
	deadline, ok := ctx.Deadline()
	return ok && !time.Now().Before(deadline)
}

// PickWithScopeContext also checks the remaining retry budget under the lock.
// A timer callback can lag its deadline, so check both cancellation and time.
func (e *Engine) PickWithScopeContext(ctx context.Context, domain string, bucket int, candidates []Candidate, scope *LeaseScope) (int, *Ticket) {
	if !validBucket(bucket) {
		return -1, nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if contextExpired(ctx) {
		return -1, nil
	}
	now := e.now()
	if contextExpired(ctx) {
		return -1, nil
	}
	e.settle(now)
	if contextExpired(ctx) {
		return -1, nil
	}
	if now.Sub(e.pruned) >= time.Minute {
		e.prune(now)
		e.pruned = now
	}
	sid, speedKey, label := e.siteIDs(domain, bucket)
	media := isMediaDomain(domain)
	s := e.sites[sid]
	if s != nil && !now.Before(s.Until) && !e.siteHasRetainedFailure(s, now) {
		e.removeSite(sid)
		s = nil
	}
	if sid == "" {
		s = nil
	}
	if s != nil {
		e.expireSiteBuckets(s, now)
		s.rollSlowWindow(bucket, now)
		if label != "" {
			s.label = label
		}
	}
	if s != nil && s.Slow[bucket] > 0 &&
		(s.slowAt[bucket].IsZero() || now.Sub(s.slowAt[bucket]) > siteSlowWindow) {
		for class := range s.slowStreak[bucket] {
			s.slowStreak[bucket][class] = 0
			s.slowClassAt[bucket][class] = time.Time{}
		}
		s.refreshSlowStreak(bucket)
	}
	// Buffers never escape the lock. Tickets keep string values, not slice
	// elements. Do not retain oversized input or stale invalid candidate IDs.
	size := len(candidates)
	buf := &e.scratch
	if size > maxNodes {
		buf = &pickBuffers{}
	}
	buf.ids = slices.Grow(buf.ids[:0], size)[:size]
	buf.scores = slices.Grow(buf.scores[:0], size)[:size]
	buf.known = slices.Grow(buf.known[:0], size)
	ids, scores, known := buf.ids, buf.scores, buf.known
	// Eviction during this pass could detach a referenced node. Near
	// capacity always resolve against the authoritative map after admission.
	var refs []candidateRef
	if size <= 1024 && len(e.nodes)+size <= maxNodes {
		buf.refs = slices.Grow(buf.refs[:0], size)[:size]
		refs = buf.refs
	}
	clear(ids)
	for i, c := range candidates {
		if c.ID == "" || math.IsNaN(c.Priority) || math.IsInf(c.Priority, 0) || c.Priority < 0 {
			continue
		}
		var n *node
		if refs != nil && refs[i].input == c.ID {
			ids[i], n = refs[i].id, refs[i].node
			n.Used = now
		} else {
			ids[i] = e.hash("node", c.ID)
			n = e.node(ids[i], now)
			if refs != nil {
				refs[i] = candidateRef{input: c.ID, id: ids[i], node: n}
			}
		}
		probe := n.probe(bucket, c.probeConfig)
		if c.Probe > 0 && (probe == nil || !probe.fresh(now)) {
			n.addProbe(bucket, c.probeConfig, c.Probe, now)
			probe = n.probe(bucket, c.probeConfig)
		}
		if media {
			if n.Media[bucket].fresh(now) {
				known = append(known, n.Media[bucket].Value)
			} else if probe != nil && probe.fresh(now) {
				known = append(known, probe.Value)
			}
		} else if n.Real[bucket].fresh(now) {
			known = append(known, n.Real[bucket].Value)
		} else if probe != nil && probe.fresh(now) {
			known = append(known, probe.Value)
		}
	}
	fallback := 300.
	if len(known) > 0 && len(known) < size {
		sort.Float64s(known)
		fallback = known[len(known)/2]
	}
	best := -1
	bestScore := math.Inf(1)
	current := -1
	preferred := ""
	activeSelection := false
	if s != nil {
		preferred = s.selected(bucket)
		activeSelection = preferred != "" && s.selectionActive(bucket, now)
	}
	for i, c := range candidates {
		if ids[i] == "" {
			scores[i] = math.Inf(1)
			continue
		}
		if s != nil {
			if !c.Pinned && s.Nodes[ids[i]].cooling(bucket, now) {
				scores[i] = math.Inf(1)
				continue
			}
		}
		p := c.Priority
		if p == 0 {
			p = 1
		}
		var n *node
		if refs != nil {
			n = refs[i].node
		} else {
			n = e.nodes[ids[i]]
		}
		scores[i] = n.scoreForClass(ids[i], bucket, s, now, fallback, p, c.probeConfig, media)
		if scores[i] < bestScore {
			best = i
			bestScore = scores[i]
		}
		if activeSelection && ids[i] == preferred {
			current = i
		}
	}
	if best < 0 {
		return -1, nil
	}
	// Ranking (including settling feedback) may consume the rest of the
	// budget. No selection event, lease, or sequence change after expiry.
	if contextExpired(ctx) {
		return -1, nil
	}
	if s != nil {
		s.recent[bucket] = leaseHint{}
	}
	chosen := best
	reason := selectionReasonSticky
	if current >= 0 {
		chosen = current
		if s.Slow[bucket] >= 3 && now.Sub(s.SwitchAt[bucket]) >= time.Minute && scores[current] > bestScore+math.Max(50, bestScore*.25) {
			chosen = best
			reason = selectionReasonFasterMember
			e.recordDecision(Decision{
				At: now, SiteID: sid, SiteLabel: s.label, Bucket: bucket,
				From: ids[current], To: ids[best], Reason: ReasonFasterMember,
				LatencyMs: scores[current], BestMs: bestScore, SlowWindows: s.Slow[bucket],
			})
			s.bindCandidate(bucket, ids[best], now)
			s.SwitchAt[bucket] = now
			e.bumpSiteBucket(s, bucket)
			e.stats["soft_switches"]++
		}
	}
	if current < 0 {
		reason = selectionReasonInitial
		limit := bestScore + math.Max(20, bestScore*.1)
		if sid == "" {
			e.round++
			opts := 0
			for i := range candidates {
				if scores[i] <= limit {
					opts++
				}
			}
			target := int(e.round % uint64(opts))
			for i := range candidates {
				if scores[i] <= limit {
					if target == 0 {
						chosen = i
						break
					}
					target--
				}
			}
		} else {
			// Both IDs are fixed-width hexadecimal digests. Use the engine's
			// keyed fast hash for tie ranking instead of hashing every pair
			// with SHA-256 on each new-site selection.
			var pair [4 * sha256.Size]byte
			copy(pair[:], sid)
			var rank uint64
			seed := e.lookupSeeds[0]
			for i := range candidates {
				if scores[i] > limit || ids[i] == "" {
					continue
				}
				copy(pair[2*sha256.Size:], ids[i])
				if v := maphash.Bytes(seed, pair[:]); v >= rank {
					chosen, rank = i, v
				}
			}
			if s == nil {
				s = e.reserveSite(sid, ids[chosen], label, now)
			} else if preferred != "" {
				reason = selectionReasonConnectionFailure
				failures := 0
				if r := s.Nodes[preferred]; r != nil {
					failures = r.Fails[bucket]
				}
				e.recordDecision(Decision{
					At: now, SiteID: sid, SiteLabel: s.label, Bucket: bucket,
					From: preferred, To: ids[chosen], Reason: ReasonConnectionFailure,
					BestMs: bestScore, Failures: failures,
				})
				s.bindCandidate(bucket, ids[chosen], now)
				e.bumpSiteBucket(s, bucket)
				e.stats["hard_switches"]++
			}
		}
	}
	// Stamp the first pick in each bucket too, including a shared fallback.
	// A concurrent confirmation in another bucket must not redirect its reply.
	if s != nil && s.Exceptions[bucket] == "" {
		s.bindCandidate(bucket, ids[chosen], now)
	}
	var revision uint64
	if e.frozen[bucket] {
		speedKey = ""
	}
	if speedKey != "" {
		var speedChosen int
		speedChosen, revision = e.speedPick(speedKey, now, ids, scores, chosen, candidates[chosen].Pinned, sid, label, bucket)
		if speedChosen != chosen {
			reason = selectionReasonSpeedTrial
		}
		chosen = speedChosen
	}
	if candidates[chosen].Pinned {
		reason = selectionReasonPinned
	}
	if s != nil {
		e.touchSite(s, now)
		if _, ok := s.Nodes[ids[chosen]]; !ok {
			if len(s.Nodes) >= 8 {
				var old string
				var oldest time.Time
				for id, r := range s.Nodes {
					if slices.Contains(s.confirmed[:], id) || slices.Contains(s.Exceptions[:], id) {
						continue
					}
					at := r.lastActive()
					if old == "" || at.Before(oldest) {
						old, oldest = id, at
					}
				}
				// Four confirmations and four candidates can occupy every
				// slot. A speed trial must not displace an active binding.
				if old != "" {
					delete(s.Nodes, old)
				}
			}
			if len(s.Nodes) < 8 {
				s.Nodes[ids[chosen]] = &record{}
			}
		}
	}
	if s != nil && !candidates[chosen].Pinned {
		if r := s.Nodes[ids[chosen]]; r != nil && r.Fails[bucket] >= 2 {
			r.TrialUntil[bucket] = now.Add(10 * time.Second)
		}
	}
	// Only shorten a first dial if a distinct, admitted member could
	// actually take over. Reselection still rechecks current health.
	backup, span := -1, 0
	for i := range candidates {
		if idx := candidates[i].Index; idx >= 0 && idx+1 > span {
			span = idx + 1
		}
	}
	if !candidates[chosen].Pinned {
		for i, id := range ids {
			if id != "" && id != ids[chosen] && !math.IsInf(scores[i], 1) {
				backup = candidates[i].Index
				break
			}
		}
	}
	if s != nil && scope != nil && !e.frozen[bucket] && !candidates[chosen].Pinned && ids[chosen] == s.selected(bucket) {
		s.recent[bucket] = leaseHint{scope: scope, second: now.Unix(), index: candidates[chosen].Index, backup: backup, span: span, best: bestScore}
	}
	t := &Ticket{hasBackup: backup >= 0, speedKey: speedKey, speedRevision: revision, pinned: candidates[chosen].Pinned, engine: e, node: ids[chosen], site: sid, bucket: bucket, best: bestScore, priority: candidates[chosen].Priority}
	ticket := e.issue(t, s, domain)
	e.hot.selectionReasons[reason]++
	return candidates[chosen].Index, ticket
}

func (e *Engine) issue(t *Ticket, s *site, domain string) *Ticket {
	t.ipOnly = t.site != "" && strings.HasPrefix(domain, "ip:")
	t.media = isMediaDomain(domain)
	if t.priority == 0 {
		t.priority = 1
	}
	if s != nil {
		t.seq = s.seq[t.bucket]
	}
	t.generation = e.generation
	e.markBucketActivity(t.bucket, e.now())
	e.hot.selections++
	e.hot.selectionBuckets[t.bucket]++
	return t
}

// Preview scores without creating a lease, samples, counters or usage.
func (e *Engine) Preview(bucket int, candidates []Candidate) int {
	if !validBucket(bucket) {
		return -1
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	best := -1
	score := math.Inf(1)
	now := e.now()
	for _, c := range candidates {
		p := c.Priority
		if p == 0 {
			p = 1
		}
		if c.ID == "" || p < 0 || math.IsNaN(p) || math.IsInf(p, 0) {
			continue
		}
		id := e.hash("node", c.ID)
		n := e.nodes[id]
		v := n.scoreFor(id, bucket, nil, now, 300, p, c.probeConfig)
		if n == nil && c.Probe > 0 {
			v = clampLatency(c.Probe) * p
		}
		if v < score {
			best = c.Index
			score = v
		}
	}
	return best
}

// PickBorrowed chooses a candidate using health from a fallback admission
// family or health domain without mutating site leases, counters, decisions,
// sequences, or learned samples. The returned ticket still carries the node
// identity for later unattributed/observational reporting.
func (e *Engine) PickBorrowed(domain string, bucket int, candidates []Candidate) (int, *Ticket) {
	if !validBucket(bucket) {
		return -1, nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	now := e.now()
	sid, _, _ := e.siteIDs(domain, bucket)
	media := isMediaDomain(domain)
	var s *site
	if sid != "" {
		s = e.sites[sid]
		if s != nil && !now.Before(s.Until) && !e.siteHasRetainedFailure(s, now) {
			s = nil
		}
	}
	size := len(candidates)
	ids := make([]string, size)
	scores := make([]float64, size)
	type borrowedNode struct {
		id    string
		node  *node
		probe *average
	}
	info := make([]borrowedNode, size)
	known := make([]float64, 0, size)
	for i, c := range candidates {
		scores[i] = math.Inf(1)
		if c.ID == "" || math.IsNaN(c.Priority) || math.IsInf(c.Priority, 0) || c.Priority < 0 {
			continue
		}
		id := e.hash("node", c.ID)
		n := e.nodes[id]
		probe := (*average)(nil)
		if n != nil {
			probe = n.probe(bucket, c.probeConfig)
		}
		if c.Probe > 0 && (probe == nil || !probe.fresh(now)) {
			var copy node
			if n != nil {
				copy = *n
				copy.Probes = slices.Clone(n.Probes)
			}
			copy.addProbe(bucket, c.probeConfig, c.Probe, now)
			n = &copy
			probe = n.probe(bucket, c.probeConfig)
		}
		ids[i] = id
		info[i] = borrowedNode{id: id, node: n, probe: probe}
		if media {
			if n != nil && n.Media[bucket].fresh(now) {
				known = append(known, n.Media[bucket].Value)
			} else if probe != nil && probe.fresh(now) {
				known = append(known, probe.Value)
			}
		} else if n != nil && n.Real[bucket].fresh(now) {
			known = append(known, n.Real[bucket].Value)
		} else if probe != nil && probe.fresh(now) {
			known = append(known, probe.Value)
		}
	}
	fallback := 300.
	if len(known) > 0 && len(known) < size {
		sort.Float64s(known)
		fallback = known[len(known)/2]
	}
	preferred := ""
	activeSelection := false
	if s != nil {
		preferred = s.selectedAt(bucket, now)
		activeSelection = preferred != "" && s.selectionActive(bucket, now)
	}
	best, current := -1, -1
	bestScore := math.Inf(1)
	for i, c := range candidates {
		if ids[i] == "" {
			continue
		}
		if s != nil && !c.Pinned && s.Nodes[ids[i]].cooling(bucket, now) {
			continue
		}
		p := c.Priority
		if p == 0 {
			p = 1
		}
		score := info[i].node.scoreForClass(ids[i], bucket, s, now, fallback, p, c.probeConfig, media)
		scores[i] = score
		if score < bestScore {
			best, bestScore = i, score
		}
		if activeSelection && ids[i] == preferred {
			current = i
		}
	}
	if best < 0 {
		return -1, nil
	}
	chosen := best
	if current >= 0 {
		chosen = current
		if s != nil && s.Slow[bucket] >= 3 && now.Sub(s.SwitchAt[bucket]) >= time.Minute &&
			scores[current] > bestScore+math.Max(50, bestScore*.25) {
			chosen = best
		}
	}
	backup := false
	if !candidates[chosen].Pinned {
		for i, id := range ids {
			if id != "" && id != ids[chosen] && !math.IsInf(scores[i], 1) {
				backup = true
				break
			}
		}
	}
	t := &Ticket{
		hasBackup: backup, engine: e, node: ids[chosen], site: sid, bucket: bucket,
		best: bestScore, priority: candidates[chosen].Priority, generation: e.generation,
	}
	t.ipOnly = t.site != "" && strings.HasPrefix(domain, "ip:")
	t.media = media
	if t.priority == 0 {
		t.priority = 1
	}
	if s != nil {
		t.seq = s.seq[bucket]
	}
	return candidates[chosen].Index, t
}

// Ticket is one connection observation. Silence can be followed by late success.
// Keep 8-byte fields ahead of the boolean flags so the allocation stays in Go's
// 112-byte size class.
type Ticket struct {
	speedKey                                         string
	node, site                                       string
	engine                                           *Engine
	silentRecord                                     *record
	silentEpoch                                      uint64
	speedRevision                                    uint64
	seq                                              uint64
	best, priority                                   float64
	firstDelay                                       time.Duration
	silentAt, silentPrevAt                           time.Time
	bucket, silentPrevFails                          int
	generation                                       uint64
	hasBackup, media, ipOnly, measured, pinned, done bool
	silent, cancelled, recordApplied                 bool
}

// HasBackup is an immutable hint used only to reserve time for failover.
func (t *Ticket) HasBackup() bool { return t != nil && t.hasBackup }

func (e *Engine) undoSilentFailure(t *Ticket, s *site, revoked *event) {
	r := t.silentRecord
	if r == nil {
		return
	}
	t.silentRecord = nil
	if s == nil || s.Nodes[t.node] != r {
		return
	}
	b := t.bucket
	if r.Fails[b] <= 0 || r.failureEpoch[b] != t.silentEpoch {
		return
	}
	e.adjustLaterFailureSnapshots(revoked)
	if r.Fails[b] == t.silentPrevFails+1 && r.FailureAt[b].Equal(t.silentAt) {
		r.FailureAt[b] = t.silentPrevAt
	}
	r.Fails[b]--
	if r.Fails[b] == 0 {
		r.FailureAt[b] = time.Time{}
	}
	e.stats["silent_revoked"]++
	e.stats[silentRevokedCounters[b]]++
	t.recordApplied = false
}

// adjustLaterFailureSnapshots keeps rollback baselines valid after an earlier
// failure is revoked. Without this, a later event still carries the pre-revoke
// failure count and freezing would restore failures that are no longer active.
func (e *Engine) adjustLaterFailureSnapshots(revoked *event) {
	if revoked == nil || !revoked.Failed || !revoked.recordSet {
		return
	}
	for v := revoked.next; v != nil; v = v.next {
		if v.Bucket != revoked.Bucket || v.Site != revoked.Site || v.Node != revoked.Node ||
			!v.Failed || !v.recordSet {
			continue
		}
		if v.prevFails > 0 {
			v.prevFails--
		}
		if v.prevFailAt.Equal(revoked.At) {
			v.prevFailAt = revoked.prevFailAt
		}
	}
}

func (e *Engine) confirmBucket(s *site, t *Ticket, now time.Time) {
	b := t.bucket
	s.Confirmed = true
	s.Until = now.Add(siteTTL)
	s.Exceptions[b] = t.node
	s.confirmed[b] = t.node
	s.ConfirmedUntil[b] = now.Add(siteTTL)
	s.candidateUntil[b] = time.Time{}
	s.refreshPreferred(now)
}

func (t *Ticket) Response(d time.Duration) {
	if t == nil || d <= 0 {
		return
	}
	e := t.engine
	e.mu.Lock()
	defer e.mu.Unlock()
	if t.done {
		return
	}
	if t.generation != e.generation {
		t.done = true
		t.cancelled = true
		return
	}
	t.done = true
	t.cancelled = true
	now := e.now()
	var revoked *event
	if t.silent {
		revoked = e.events.silent[t]
		e.events.remove(revoked)
	}
	t.firstDelay = d
	e.markBucketActivity(t.bucket, now)
	e.settle(now)
	var s *site
	if t.site != "" {
		s = e.sites[t.site]
		e.expireSiteBuckets(s, now)
	}
	siteValid := t.site == "" || (s != nil && now.Before(s.Until) && s.seq[t.bucket] == t.seq)
	if siteValid {
		e.note(t, false, now)
	}
	e.hot.responses++
	e.hot.responseBuckets[t.bucket]++
	// A late success can retract only the temporary silence failure recorded
	// by this same ticket. It never reclaims an expired lease or clears other
	// failures.
	if t.silent {
		e.undoSilentFailure(t, s, revoked)
	}
	if e.frozen[t.bucket] {
		e.stats["frozen_samples"]++
		return
	}
	n := e.node(t.node, now)
	sample := clampLatency(d)
	if n.Real[t.bucket].fresh(now) {
		n.Jitter[t.bucket].add(math.Abs(sample-n.Real[t.bucket].Value), now)
	} else {
		n.Jitter[t.bucket] = average{}
	}
	n.Real[t.bucket].add(sample, now)
	if t.media {
		n.Media[t.bucket].add(sample, now)
	}
	n.Failure[t.bucket] = 0
	if s != nil && siteValid && !t.pinned {
		r := s.Nodes[t.node]
		if r != nil {
			r.Real[t.bucket].add(clampLatency(d), now)
			if t.media {
				r.Media[t.bucket].add(sample, now)
			}
			if !t.silent {
				r.Fails[t.bucket] = 0
				r.TrialUntil[t.bucket] = time.Time{}
				r.failureEpoch[t.bucket]++
			}
		}
		if s.selected(t.bucket) == t.node {
			e.confirmBucket(s, t, now)
			e.touchSite(s, now)
			s.observeSlow(t.bucket, now, sample*t.priority > t.best+math.Max(50, t.best*.25), t.media, sample)
		}
	}
}

// Retry records an attempted fallback before any application write. It is
// lock-free because connection teardown paths call it without engine state.
func (t *Ticket) Retry() {
	if t == nil || t.engine == nil {
		return
	}
	t.engine.retries.Add(1)
}

func (t *Ticket) Failure() { t.fail(false) }
func (t *Ticket) Silent()  { t.fail(true) }
func (t *Ticket) fail(silent bool) {
	if t == nil {
		return
	}
	e := t.engine
	e.mu.Lock()
	defer e.mu.Unlock()
	if t.done || t.silent {
		return
	}
	if t.generation != e.generation {
		if silent {
			t.silent = true
		} else {
			t.done = true
		}
		return
	}
	if silent {
		t.silent = true
		e.stats["silent_samples"]++
		e.stats[silentObservedCounters[t.bucket]]++
	} else {
		t.done = true
		e.stats["failure_samples"]++
		e.stats[failureObservedCounters[t.bucket]]++
	}
	now := e.now()
	e.markBucketActivity(t.bucket, now)
	e.settle(now)
	var s *site
	if t.site != "" {
		s = e.sites[t.site]
		e.expireSiteBuckets(s, now)
		if s == nil || s.seq[t.bucket] != t.seq {
			return
		}
	}
	if !e.frozen[t.bucket] {
		if silent {
			e.stats["silent_adopted"]++
			e.stats[silentAdoptedCounters[t.bucket]]++
		} else {
			e.stats["failure_adopted"]++
			e.stats[failureAdoptedCounters[t.bucket]]++
		}
	}
	e.note(t, true, now)
	if !e.frozen[t.bucket] {
		if s != nil {
			if r := s.Nodes[t.node]; r != nil {
				prevFails := r.Fails[t.bucket]
				prevAt := r.FailureAt[t.bucket]
				if now.Sub(prevAt) >= failurePenaltyWindow {
					prevFails = 0
					r.failureEpoch[t.bucket]++
					r.Fails[t.bucket] = 0
				}
				r.Fails[t.bucket]++
				r.FailureAt[t.bucket] = now
				t.recordApplied = true
				if silent && t.silentRecord == nil {
					t.silentRecord = r
					t.silentEpoch = r.failureEpoch[t.bucket]
					t.silentPrevFails = prevFails
					t.silentPrevAt = prevAt
					t.silentAt = now
				}
			}
		}
		if !silent && t.node != "" {
			n := e.node(t.node, now)
			n.flake[t.bucket] = math.Min(1000, decayPenalty(n.flake[t.bucket], now.Sub(n.flakeAt[t.bucket]), failurePenaltyWindow)+200)
			n.flakeAt[t.bucket] = now
		}
		e.pending = append(e.pending, pending{now, t, silent})
		if e.pendingNext.IsZero() {
			e.pendingNext = now.Add(10 * time.Second)
		}
	}
	if len(e.pending) > 8192 {
		e.pending = e.pending[len(e.pending)-8192:]
	}
}
func (t *Ticket) Retrans(ratio float64) {
	if t == nil || math.IsNaN(ratio) || math.IsInf(ratio, 0) || ratio < 0 {
		return
	}
	e := t.engine
	e.mu.Lock()
	defer e.mu.Unlock()
	if t.generation != e.generation {
		return
	}
	if !e.frozen[t.bucket] {
		now := e.now()
		e.markBucketActivity(t.bucket, now)
		e.node(t.node, now).Loss[t.bucket].add(math.Min(.2, ratio), now)
		e.stats["retrans_samples"]++
	}
}

var missingReasonNames = [...]string{
	"mib_short", "retrans_short", "mib_backpressure", "mib_resolution",
	"tcp_offload", "retrans_shared_or_opaque", "retrans_unavailable", "offload",
	"shared_transport", "short_flow", "cancelled", "unknown_network", "unsupported", "other",
}

func missingReasonIndex(reason string) int {
	switch reason {
	case "mib_short":
		return 0
	case "retrans_short":
		return 1
	case "mib_backpressure":
		return 2
	case "mib_resolution":
		return 3
	case "tcp_offload":
		return 4
	case "retrans_shared_or_opaque":
		return 5
	case "retrans_unavailable":
		return 6
	case "offload":
		return 7
	case "shared_transport":
		return 8
	case "short_flow":
		return 9
	case "cancelled":
		return 10
	case "unknown_network":
		return 11
	case "unsupported":
		return 12
	default:
		return 13
	}
}

// Missing records a missing-sample reason. Every connection close reports at
// least one reason, so keep this hot path lock-free and allocation-free.
func (t *Ticket) Missing(reason string) {
	if t == nil || t.engine == nil {
		return
	}
	t.engine.missing[missingReasonIndex(reason)].Add(1)
}

var bucketNames = [4]string{"tcp4", "tcp6", "udp4", "udp6"}
var selectionCounters = [4]string{"selections_tcp4", "selections_tcp6", "selections_udp4", "selections_udp6"}
var responseCounters = [4]string{"response_samples_tcp4", "response_samples_tcp6", "response_samples_udp4", "response_samples_udp6"}
var silentObservedCounters = [4]string{"silent_observed_tcp4", "silent_observed_tcp6", "silent_observed_udp4", "silent_observed_udp6"}
var silentAdoptedCounters = [4]string{"silent_adopted_tcp4", "silent_adopted_tcp6", "silent_adopted_udp4", "silent_adopted_udp6"}
var silentRevokedCounters = [4]string{"silent_revoked_tcp4", "silent_revoked_tcp6", "silent_revoked_udp4", "silent_revoked_udp6"}
var failureObservedCounters = [4]string{"failure_observed_tcp4", "failure_observed_tcp6", "failure_observed_udp4", "failure_observed_udp6"}
var failureAdoptedCounters = [4]string{"failure_adopted_tcp4", "failure_adopted_tcp6", "failure_adopted_udp4", "failure_adopted_udp6"}
var failureRevokedCounters = [4]string{"failure_revoked_tcp4", "failure_revoked_tcp6", "failure_revoked_udp4", "failure_revoked_udp6"}

func (e *Engine) freeze(bucket int) {
	e.freezeMode(bucket, false)
}

func (e *Engine) freezeMode(bucket int, idle bool) {
	if e.frozen[bucket] {
		return
	}
	now := e.now()
	e.frozen[bucket] = true
	e.frozenSince[bucket] = now
	e.frozenIdle[bucket] = idle
	if idle {
		e.frozenIdleSince[bucket] = now
	} else {
		e.frozenIdleSince[bucket] = time.Time{}
	}
	e.stats["freeze_events_"+bucketNames[bucket]]++
	e.rollbackFreezeFlake(bucket, now)
	e.rollbackFreezeRecords(bucket, now)
	// Recovery can straddle a window boundary before settle is due.
	// Discard now so those failures cannot be applied after recovery.
	e.pending = slices.DeleteFunc(e.pending, func(p pending) bool {
		return p.Ticket.bucket == bucket
	})
	if len(e.pending) == 0 {
		e.pendingNext = time.Time{}
	} else {
		e.pendingNext = e.pending[0].At.Add(10 * time.Second)
	}
	e.recovery[bucket] = recovery{}
	if bucket < 2 {
		for _, s := range e.speeds {
			if s.bucket == bucket {
				s.stop(now, 0)
			}
		}
	}
}

func (e *Engine) markBucketActivity(bucket int, now time.Time) {
	if !e.frozen[bucket] {
		e.lastBucketActive[bucket] = now
		return
	}
	e.lastBucketActive[bucket] = now
	if e.frozenIdle[bucket] {
		if !e.frozenIdleSince[bucket].IsZero() {
			e.stats["frozen_idle_ms_"+bucketNames[bucket]] += elapsedMillis(e.frozenIdleSince[bucket], now)
		}
		e.frozenIdle[bucket] = false
		e.frozenIdleSince[bucket] = time.Time{}
	}
}

// rollbackFreezeRecords removes only site-record failure increments applied
// during the outage window. Pre-existing cooldowns and penalties are kept.
func (e *Engine) rollbackFreezeRecords(bucket int, now time.Time) {
	type recordKey struct {
		site, node string
	}
	seen := map[recordKey]bool{}
	for v := e.events.first; v != nil; v = v.next {
		if v.Bucket != bucket || !v.Failed || !v.recordSet || v.Ticket == nil || v.Ticket.cancelled {
			continue
		}
		if age := now.Sub(v.At); age < 0 || age >= 10*time.Second {
			continue
		}
		if !v.Ticket.recordApplied {
			continue
		}
		v.Ticket.recordApplied = false
		if v.Silent {
			e.stats["silent_revoked"]++
			e.stats[silentRevokedCounters[bucket]]++
		} else {
			e.stats["failure_revoked"]++
			e.stats[failureRevokedCounters[bucket]]++
		}
		key := recordKey{v.Site, v.Node}
		if !seen[key] {
			if s := e.sites[v.Site]; s != nil {
				if r := s.Nodes[v.Node]; r != nil {
					r.Fails[bucket] = v.prevFails
					r.FailureAt[bucket] = v.prevFailAt
					r.TrialUntil[bucket] = v.prevTrial
				}
			}
			seen[key] = true
		}
		if v.Silent && v.Ticket.silentRecord != nil {
			v.Ticket.silentRecord = nil
		}
	}
}

// rollbackFreezeFlake removes penalties applied to node flake during the
// outage window that triggered the freeze. Earlier valid history is preserved
// by restoring the state recorded before the first failure of each node in the
// window.
func (e *Engine) rollbackFreezeFlake(bucket int, now time.Time) {
	var seen []string
	for v := e.events.first; v != nil; v = v.next {
		if v.Bucket != bucket || !v.Failed || !v.flakeSet || v.Ticket.cancelled {
			continue
		}
		if age := now.Sub(v.At); age < 0 || age >= 10*time.Second {
			continue
		}
		restored := false
		for _, id := range seen {
			if id == v.Node {
				restored = true
				break
			}
		}
		if restored {
			continue
		}
		seen = append(seen, v.Node)
		if n := e.nodes[v.Node]; n != nil {
			n.flake[bucket] = v.prevFlake
			n.flakeAt[bucket] = v.prevAt
		}
	}
}

const failureEventRetention = 30 * time.Second

// recordFreezeEvidence snapshots the composition of one triggering outage
// window. It stores only aggregate counts; identities remain keyed hashes and
// are never exported.
func (e *Engine) recordFreezeEvidence(bucket int, now time.Time) {
	nodes := map[string]struct{}{}
	sites := map[string]struct{}{}
	failures, silent, hard, ipSilent := 0, 0, 0, 0
	for v := e.events.first; v != nil; v = v.next {
		if v.Bucket != bucket || v.Ticket == nil || v.Ticket.cancelled {
			continue
		}
		if age := now.Sub(v.At); age < 0 || age >= 10*time.Second {
			continue
		}
		if !v.Failed {
			continue
		}
		if v.Silent && v.IPOnly {
			ipSilent++
			continue
		}
		failures++
		if v.Silent {
			silent++
		} else {
			hard++
		}
		if v.Node != "" {
			nodes[v.Node] = struct{}{}
		}
		if v.Site != "" {
			sites[v.Site] = struct{}{}
		}
	}
	successes := e.successes[bucket].count(now)
	suffix := "_" + bucketNames[bucket]
	e.stats["freeze_evidence_windows"+suffix]++
	e.stats["freeze_evidence_failures"+suffix] += uint64(failures)
	e.stats["freeze_evidence_silent"+suffix] += uint64(silent)
	e.stats["freeze_evidence_hard"+suffix] += uint64(hard)
	e.stats["freeze_evidence_ip_silent"+suffix] += uint64(ipSilent)
	e.stats["freeze_evidence_nodes"+suffix] += uint64(len(nodes))
	e.stats["freeze_evidence_sites"+suffix] += uint64(len(sites))
	e.stats["freeze_evidence_successes"+suffix] += uint64(successes)
}

func (e *Engine) note(t *Ticket, failed bool, now time.Time) {
	if failed {
		ev := event{At: now, Node: t.node, Site: t.site, Bucket: t.bucket, Failed: true, Silent: t.silent, IPOnly: t.ipOnly, Ticket: t}
		if !e.frozen[t.bucket] && !t.silent && t.node != "" {
			if n := e.nodes[t.node]; n != nil {
				ev.prevFlake = n.flake[t.bucket]
				ev.prevAt = n.flakeAt[t.bucket]
				ev.flakeSet = true
			}
		}
		if !e.frozen[t.bucket] && t.site != "" && t.node != "" {
			if s := e.sites[t.site]; s != nil {
				if r := s.Nodes[t.node]; r != nil {
					ev.prevFails = r.Fails[t.bucket]
					ev.prevFailAt = r.FailureAt[t.bucket]
					ev.prevTrial = r.TrialUntil[t.bucket]
					if now.Sub(ev.prevFailAt) >= failurePenaltyWindow {
						ev.prevFails = 0
					}
					ev.recordSet = true
				}
			}
		}
		e.events.add(&ev)
		// A frozen bucket may be idle. Only concurrent evidence counts.
		active := 0
		var activeBuckets [4]bool
		for b, x := range e.events.buckets {
			if len(x.nodes) < 3 || len(x.sites) < 2 {
				continue
			}
			total := x.bad + e.successes[b].count(now)
			if x.bad*5 < total*4 {
				continue
			}
			active++
			activeBuckets[b] = true
			if b == t.bucket {
				if !e.frozen[b] {
					e.stats["freeze_events"]++
					e.recordFreezeEvidence(b, now)
				}
				e.freeze(b)
				e.recovery[b] = recovery{}
			}
		}
		if active >= 2 {
			extended := false
			for b := range e.frozen {
				if e.frozen[b] {
					continue
				}
				extended = true
				idle := e.lastBucketActive[b].IsZero() || now.Sub(e.lastBucketActive[b]) >= 10*time.Second
				if !activeBuckets[b] {
					e.stats["global_freeze_collateral"]++
					e.stats["freeze_collateral_"+bucketNames[b]]++
				}
				e.freezeMode(b, idle)
			}
			if extended {
				e.stats["global_freezes"]++
			}
		}
		return
	}
	second := now.Unix()
	e.successes[t.bucket].add(now)
	if !e.frozen[t.bucket] {
		return
	}
	r := &e.recovery[t.bucket]
	w := second / 10
	if r.Window != w {
		r.PreviousNode, r.PreviousSite = "", ""
		if r.Window+1 == w {
			r.PreviousNode = r.Nodes.otherThan(t.node)
			r.PreviousSite = r.Sites.otherThan(t.site)
		}
		r.Window = w
		r.Nodes = identitySet2{}
		r.Sites = identitySet2{}
	}
	r.Nodes.add(t.node)
	if t.site != "" {
		r.Sites.add(t.site)
	}
	if r.PreviousNode != "" && (r.Nodes.n >= 2 || r.Sites.n >= 2 || r.PreviousNode != t.node || (r.PreviousSite != "" && t.site != "" && r.PreviousSite != t.site)) {
		e.frozen[t.bucket] = false
		e.stats["recoveries"]++
		e.stats["frozen_ms_"+bucketNames[t.bucket]] += elapsedMillis(e.frozenSince[t.bucket], now)
		if e.frozenIdle[t.bucket] {
			e.stats["frozen_idle_ms_"+bucketNames[t.bucket]] += elapsedMillis(e.frozenIdleSince[t.bucket], now)
		}
		e.frozenIdle[t.bucket] = false
		e.frozenIdleSince[t.bucket] = time.Time{}
		e.frozenSince[t.bucket] = time.Time{}
		e.events.clearBucket(t.bucket)
	}
}

func elapsedMillis(start, now time.Time) uint64 {
	return uint64(max(0, now.Sub(start).Milliseconds()))
}

type settleCandidate struct {
	t  *Ticket
	at time.Time
}
type failureEventKey struct {
	node   string
	bucket int
}
type settlePoint struct {
	at   time.Time
	site string
}
type settleQuery struct {
	at  time.Time
	seq int
}

// failedMultipleSitesBatch answers all due pending tickets from one grouped
// pass. Events are bucketed by node and network, then a sorted sliding time
// window counts distinct sites without repeatedly scanning the event list.
// Cancellation is checked at query time, preserving feedback semantics.
func (e *Engine) failedMultipleSitesBatch(due []settleCandidate) []bool {
	result := make([]bool, len(due))
	if len(due) == 0 {
		return result
	}
	wanted := make(map[failureEventKey]struct{}, len(due))
	queries := make(map[failureEventKey][]settleQuery)
	for i, c := range due {
		k := failureEventKey{c.t.node, c.t.bucket}
		wanted[k] = struct{}{}
		queries[k] = append(queries[k], settleQuery{c.at, i})
	}
	points := make(map[failureEventKey][]settlePoint)
	for v := e.events.first; v != nil; v = v.next {
		if !v.Failed || v.Site == "" || v.Ticket == nil || v.Ticket.cancelled || (v.Silent && v.IPOnly) {
			continue
		}
		k := failureEventKey{v.Node, v.Bucket}
		if _, ok := wanted[k]; !ok {
			continue
		}
		points[k] = append(points[k], settlePoint{v.At, v.Site})
	}
	for k, qs := range queries {
		pts := points[k]
		if len(pts) < 2 {
			continue
		}
		slices.SortFunc(pts, func(a, b settlePoint) int {
			return a.at.Compare(b.at)
		})
		slices.SortFunc(qs, func(a, b settleQuery) int {
			return a.at.Compare(b.at)
		})
		counts := make(map[string]int, len(pts))
		distinct := 0
		l, r := 0, 0
		for _, q := range qs {
			hi := q.at.Add(10 * time.Second)
			lo := q.at.Add(-10 * time.Second)
			for r < len(pts) && !pts[r].at.After(hi) {
				if counts[pts[r].site] == 0 {
					distinct++
				}
				counts[pts[r].site]++
				r++
			}
			for l < r && pts[l].at.Before(lo) {
				counts[pts[l].site]--
				if counts[pts[l].site] == 0 {
					distinct--
				}
				l++
			}
			if distinct >= 2 {
				result[q.seq] = true
			}
		}
	}
	return result
}

func (e *Engine) settle(now time.Time) {
	if e.pendingNext.IsZero() || now.Before(e.pendingNext) {
		return
	}
	keep := e.pending[:0]
	e.pendingNext = time.Time{}
	var due []settleCandidate
	for _, p := range e.pending {
		t := p.Ticket
		if t.cancelled || e.frozen[t.bucket] {
			continue
		}
		deadline := p.At.Add(10 * time.Second)
		if now.Before(deadline) {
			keep = append(keep, p)
			if e.pendingNext.IsZero() || deadline.Before(e.pendingNext) {
				e.pendingNext = deadline
			}
			continue
		}
		if now.Sub(p.At) >= failurePenaltyWindow || t.site == "" {
			continue
		}
		due = append(due, settleCandidate{t, p.At})
	}
	e.pending = keep
	if len(due) == 0 {
		return
	}
	multi := e.failedMultipleSitesBatch(due)
	for i, c := range due {
		if !multi[i] {
			continue
		}
		t := c.t
		n := e.node(t.node, now)
		if n.Failure[t.bucket] > 0 {
			if n.FailureAt[t.bucket].IsZero() {
				n.Failure[t.bucket] = 0
			} else {
				n.Failure[t.bucket] = decayPenalty(n.Failure[t.bucket], c.at.Sub(n.FailureAt[t.bucket]), failurePenaltyWindow)
			}
		}
		n.Failure[t.bucket] = math.Min(2000, n.Failure[t.bucket]+500)
		n.FailureAt[t.bucket] = c.at
	}
}
func (e *Engine) Stats() map[string]uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := map[string]uint64{}
	for k, v := range e.stats {
		out[k] = v
	}
	if e.hot.selections > 0 {
		out["selections"] = e.hot.selections
		for b, n := range e.hot.selectionBuckets {
			if n > 0 {
				out[selectionCounters[b]] = n
			}
		}
		for i, n := range e.hot.selectionReasons {
			if n > 0 {
				out[selectionReasonNames[i]] = n
			}
		}
	}
	if e.hot.responses > 0 {
		out["response_samples"] = e.hot.responses
		for b, n := range e.hot.responseBuckets {
			if n > 0 {
				out[responseCounters[b]] = n
			}
		}
	}
	if e.hot.leaseHits > 0 {
		out["lease_hits"] = e.hot.leaseHits
	}
	if n := e.retries.Load(); n > 0 {
		out["retries"] = n
	}
	for i, name := range missingReasonNames {
		if n := e.missing[i].Load(); n > 0 {
			out["missing_"+name] = n
		}
	}
	out["sites"] = uint64(len(e.sites))
	out["nodes"] = uint64(len(e.nodes))
	for b, v := range e.frozen {
		if v {
			now := e.now()
			name := bucketNames[b]
			total := out["frozen_ms_"+name] + elapsedMillis(e.frozenSince[b], now)
			idle := out["frozen_idle_ms_"+name]
			if e.frozenIdle[b] {
				idle += elapsedMillis(e.frozenIdleSince[b], now)
				out["frozen_idle_"+name] = 1
			} else {
				out["frozen_"+name] = 1
				out["frozen_active_"+name] = 1
			}
			out["frozen_ms_"+name] = total
			if idle > 0 {
				out["frozen_idle_ms_"+name] = idle
			}
			if activeMs := total - min(total, idle); activeMs > 0 {
				out["frozen_active_ms_"+name] = activeMs
			}
		}
	}
	for _, name := range bucketNames {
		total, idle := out["frozen_ms_"+name], out["frozen_idle_ms_"+name]
		if total > idle {
			out["frozen_active_ms_"+name] = total - idle
		}
	}
	return out
}
