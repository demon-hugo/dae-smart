// SPDX-License-Identifier: AGPL-3.0-only
// Package smart implements independent local connection-quality selection.
package smart

import (
	"container/list"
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
	Pinned   bool
	Index    int
	ID       string
	Priority float64
	Probe    time.Duration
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
	if a.Count == 0 {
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
	Probe     [4]average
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
	TrialUntil [4]time.Time
	Real       [4]average
	Fails      [4]int
	FailureAt  [4]time.Time
}

func (r *record) lastActive() time.Time {
	var latest time.Time
	for b := 0; b < 4; b++ {
		if r.Real[b].At.After(latest) {
			latest = r.Real[b].At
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
	Seq        uint64
	Nodes      map[string]*record
	Used       time.Time
	Slow       [4]int
	SlowWindow [4]int64
	SwitchAt   [4]time.Time
	slowAt     [4]time.Time // transient time of the last slow window sample
}
type event struct {
	At         time.Time
	Node, Site string
	Bucket     int
	Failed     bool
	Ticket     *Ticket
}
type pending struct {
	At     time.Time
	Ticket *Ticket
	Silent bool
}
type successBin struct {
	Second int64
	Count  int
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
	responses        uint64
	responseBuckets  [4]uint64
	leaseHits        uint64
}

// Engine owns one group's learning. All entry points are safe concurrently.
type Engine struct {
	lookup      [64]*lookupSet
	recency     list.List // most recently used site ID first
	lookupMAC   hash.Hash
	lookupSeeds [2]maphash.Seed
	lookupInput [320]byte
	lookupSum   [sha256.Size]byte
	hot         hotStats
	scratch     pickBuffers
	speeds      map[string]*speedState
	frozenSince [4]time.Time
	successes   [4][10]successBin
	pendingNext time.Time
	nodeIDs     map[string]string
	pruned      time.Time
	mu          sync.Mutex
	now         func() time.Time
	key         [32]byte
	nodes       map[string]*node
	sites       map[string]*site
	events      []event
	pending     []pending
	frozen      [4]bool
	recovery    [4]recovery
	stats       map[string]uint64
	retries     atomic.Uint64
	missing     [len(missingReasonNames)]atomic.Uint64
	sequence    uint64
	round       uint64
	store       *storage
	group       string
	decisions   *decisionRing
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
		if !now.Before(s.Until) {
			e.removeSite(id)
		}
	}
	e.trimSites(maxSites)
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
		r := nodes[s.Preferred]
		clear(nodes)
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
	value := fallback
	if n != nil {
		r, p := &n.Real[b], &n.Probe[b]
		real, probe := r.fresh(now), p.fresh(now)
		if real && probe {
			value = .85*r.Value + .15*p.Value
		} else if real {
			value = r.Value
		} else if probe {
			value = p.Value
		}
		if s != nil {
			if r := s.Nodes[id]; r != nil {
				if a := &r.Real[b]; a.Count >= 3 && a.fresh(now) {
					value = .7*a.Value + .3*value
				}
				if fails := r.Fails[b]; fails > 0 {
					value += decayPenalty(math.Min(2000, float64(fails)*500), now.Sub(r.FailureAt[b]), failurePenaltyWindow)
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
	if !validBucket(bucket) {
		return -1, nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	now := e.now()
	e.settle(now)
	if now.Sub(e.pruned) >= time.Minute {
		e.prune(now)
		e.pruned = now
	}
	sid, speedKey, label := e.siteIDs(domain, bucket)
	s := e.sites[sid]
	if s != nil && !now.Before(s.Until) {
		e.removeSite(sid)
		s = nil
	}
	if sid == "" {
		s = nil
	}
	if s != nil && label != "" {
		s.label = label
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
		if c.Probe > 0 && !n.Probe[bucket].fresh(now) {
			n.Probe[bucket].add(clampLatency(c.Probe), now)
		}
		if n.Real[bucket].fresh(now) {
			known = append(known, n.Real[bucket].Value)
		} else if n.Probe[bucket].fresh(now) {
			known = append(known, n.Probe[bucket].Value)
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
	if s != nil {
		preferred = s.selected(bucket)
		s.recent[bucket] = leaseHint{}
	}
	for i, c := range candidates {
		if ids[i] == "" {
			scores[i] = math.Inf(1)
			continue
		}
		if s != nil {
			if r := s.Nodes[ids[i]]; r != nil && !c.Pinned && r.Fails[bucket] >= 2 && (now.Sub(r.FailureAt[bucket]) < time.Minute || now.Before(r.TrialUntil[bucket])) {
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
		scores[i] = n.score(ids[i], bucket, s, now, fallback, p)
		if scores[i] < bestScore {
			best = i
			bestScore = scores[i]
		}
		if ids[i] == preferred {
			current = i
		}
	}
	if best < 0 {
		return -1, nil
	}
	chosen := best
	if current >= 0 {
		chosen = current
		if s.Slow[bucket] >= 3 && now.Sub(s.SwitchAt[bucket]) >= time.Minute && scores[current] > bestScore+math.Max(50, bestScore*.25) {
			chosen = best
			e.recordDecision(Decision{
				At: now, SiteID: sid, SiteLabel: s.label, Bucket: bucket,
				From: ids[current], To: ids[best], Reason: ReasonFasterMember,
				LatencyMs: scores[current], BestMs: bestScore, SlowWindows: s.Slow[bucket],
			})
			s.Exceptions[bucket] = ids[best]
			s.SwitchAt[bucket] = now
			s.Slow[bucket] = 0
			s.slowAt[bucket] = time.Time{}
			e.stats["soft_switches"]++
		}
	}
	if current < 0 {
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
			} else {
				failures := 0
				if r := s.Nodes[preferred]; r != nil {
					failures = r.Fails[bucket]
				}
				e.recordDecision(Decision{
					At: now, SiteID: sid, SiteLabel: s.label, Bucket: bucket,
					From: preferred, To: ids[chosen], Reason: ReasonConnectionFailure,
					BestMs: bestScore, Failures: failures,
				})
				s.Exceptions[bucket] = ids[chosen]
				s.Slow[bucket] = 0
				s.slowAt[bucket] = time.Time{}
				e.stats["hard_switches"]++
			}
			e.sequence++
			s.Seq = e.sequence
		}
	}
	var revision uint64
	if e.frozen[bucket] {
		speedKey = ""
	}
	if speedKey != "" {
		chosen, revision = e.speedPick(speedKey, now, ids, scores, chosen, candidates[chosen].Pinned, sid, label, bucket)
	}
	if s != nil {
		e.touchSite(s, now)
		if _, ok := s.Nodes[ids[chosen]]; !ok {
			if len(s.Nodes) >= 8 {
				var old string
				var oldest time.Time
				current := s.selected(bucket)
				for id, r := range s.Nodes {
					if id == s.Preferred || id == current || id == ids[chosen] {
						continue
					}
					at := r.lastActive()
					if old == "" || at.Before(oldest) {
						old, oldest = id, at
					}
				}
				if old == "" {
					for id := range s.Nodes {
						if id != ids[chosen] {
							old = id
							break
						}
					}
				}
				delete(s.Nodes, old)
			}
			if _, ok := s.Nodes[ids[chosen]]; !ok {
				s.Nodes[ids[chosen]] = &record{}
			}
		}
	}
	if s != nil && !candidates[chosen].Pinned {
		if r := s.Nodes[ids[chosen]]; r != nil && r.Fails[bucket] >= 2 {
			r.TrialUntil[bucket] = now.Add(10 * time.Second)
		}
	}
	if s != nil && scope != nil && !e.frozen[bucket] && !candidates[chosen].Pinned && ids[chosen] == s.selected(bucket) {
		s.recent[bucket] = leaseHint{scope, now.Unix(), candidates[chosen].Index, bestScore}
	}
	t := &Ticket{speedKey: speedKey, speedRevision: revision, pinned: candidates[chosen].Pinned, engine: e, node: ids[chosen], site: sid, bucket: bucket, best: bestScore, priority: candidates[chosen].Priority}
	return candidates[chosen].Index, e.issue(t, s)
}

func (e *Engine) issue(t *Ticket, s *site) *Ticket {
	if t.priority == 0 {
		t.priority = 1
	}
	if s != nil {
		t.seq = s.Seq
	}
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
		v := n.score(id, bucket, nil, now, 300, p)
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

// Ticket is one connection observation. Silence can be followed by late success.
// Keep 8-byte fields ahead of the boolean flags so the allocation stays in Go's
// 112-byte size class.
type Ticket struct {
	speedKey       string
	node, site     string
	engine         *Engine
	speedRevision  uint64
	seq            uint64
	best, priority float64
	firstDelay     time.Duration
	bucket         int
	measured, pinned, done, silent, cancelled bool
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
	t.done = true
	t.cancelled = true
	t.firstDelay = d
	now := e.now()
	e.settle(now)
	e.note(t, false, now)
	e.hot.responses++
	e.hot.responseBuckets[t.bucket]++
	if e.frozen[t.bucket] {
		e.stats["frozen_samples"]++
		return
	}
	n := e.node(t.node, now)
	sample := clampLatency(d)
	if n.Real[t.bucket].Count > 0 {
		n.Jitter[t.bucket].add(math.Abs(sample-n.Real[t.bucket].Value), now)
	}
	n.Real[t.bucket].add(sample, now)
	n.Failure[t.bucket] = 0
	if s := e.sites[t.site]; s != nil {
		r := s.Nodes[t.node]
		if r != nil {
			r.Real[t.bucket].add(clampLatency(d), now)
			r.Fails[t.bucket] = 0
			r.TrialUntil[t.bucket] = time.Time{}
		}
		if s.Seq == t.seq {
			if s.selected(t.bucket) == t.node {
				s.Confirmed = true
				s.Until = now.Add(siteTTL)
				e.touchSite(s, now)
				window := now.Unix() / 10
				if window != s.SlowWindow[t.bucket] {
					if !s.slowAt[t.bucket].IsZero() && now.Sub(s.slowAt[t.bucket]) > siteSlowWindow {
						s.Slow[t.bucket] = 0
						s.slowAt[t.bucket] = time.Time{}
					}
					s.SlowWindow[t.bucket] = window
					if clampLatency(d)*t.priority > t.best+math.Max(50, t.best*.25) {
						s.Slow[t.bucket]++
						s.slowAt[t.bucket] = now
					} else {
						s.Slow[t.bucket] = 0
						s.slowAt[t.bucket] = time.Time{}
					}
				}
			}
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
	if silent {
		t.silent = true
		e.stats["silent_samples"]++
	} else {
		t.done = true
		e.stats["failure_samples"]++
	}
	now := e.now()
	e.settle(now)
	e.note(t, true, now)
	if !e.frozen[t.bucket] {
		if s := e.sites[t.site]; s != nil {
			if r := s.Nodes[t.node]; r != nil {
				if now.Sub(r.FailureAt[t.bucket]) >= failurePenaltyWindow {
					r.Fails[t.bucket] = 0
				}
				r.Fails[t.bucket]++
				r.FailureAt[t.bucket] = now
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
	if !e.frozen[t.bucket] {
		e.node(t.node, e.now()).Loss[t.bucket].add(math.Min(.2, ratio), e.now())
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
func (e *Engine) ObserveProbe(id string, bucket int, latency time.Duration) {
	if !validBucket(bucket) || id == "" || latency <= 0 {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	now := e.now()
	e.settle(now)
	if !e.frozen[bucket] {
		e.node(e.hash("node", id), now).Probe[bucket].add(clampLatency(latency), now)
		e.stats["probe_samples"]++
	}
}

var bucketNames = [4]string{"tcp4", "tcp6", "udp4", "udp6"}
var selectionCounters = [4]string{"selections_tcp4", "selections_tcp6", "selections_udp4", "selections_udp6"}
var responseCounters = [4]string{"response_samples_tcp4", "response_samples_tcp6", "response_samples_udp4", "response_samples_udp6"}

func (e *Engine) freeze(bucket int) {
	if e.frozen[bucket] {
		return
	}
	e.frozen[bucket] = true
	e.frozenSince[bucket] = e.now()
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
				s.stop(e.now(), 0)
			}
		}
	}
	for _, s := range e.sites {
		for _, r := range s.Nodes {
			r.Fails[bucket] = 0
			r.TrialUntil[bucket] = time.Time{}
			r.FailureAt[bucket] = time.Time{}
		}
	}
}

// Only the threshold number of distinct identities is needed. Keep the
// scratch space bounded even under a large simultaneous outage.
type outageEvidence struct {
	nodes [3]string
	sites [2]string
	bad   int
}

func addDistinct(ids []string, id string) {
	if id == "" || ids[len(ids)-1] != "" {
		return
	}
	for i, seen := range ids {
		if seen == id {
			return
		}
		if seen == "" {
			ids[i] = id
			return
		}
	}
}

func (e *Engine) note(t *Ticket, failed bool, now time.Time) {
	if failed {
		e.events = slices.DeleteFunc(e.events, func(v event) bool {
			return now.Sub(v.At) >= 10*time.Second || v.Ticket.cancelled
		})
		e.events = append(e.events, event{now, t.node, t.site, t.bucket, true, t})
		if len(e.events) > 8192 {
			e.events = e.events[len(e.events)-8192:]
		}
		// A frozen bucket may simply be idle. Count concurrent evidence,
		// never the number of buckets still awaiting recovery.
		var evidence [4]outageEvidence
		for _, v := range e.events {
			x := &evidence[v.Bucket]
			x.bad++
			addDistinct(x.nodes[:], v.Node)
			addDistinct(x.sites[:], v.Site)
		}
		active := 0
		for b, x := range evidence {
			if x.nodes[2] == "" || x.sites[1] == "" {
				continue
			}
			total := x.bad
			for _, v := range e.successes[b] {
				if age := now.Unix() - v.Second; age >= 0 && age < 10 {
					total += v.Count
				}
			}
			if x.bad*5 < total*4 {
				continue
			}
			active++
			if b == t.bucket {
				if !e.frozen[b] {
					e.stats["freeze_events"]++
				}
				e.freeze(b)
				e.recovery[b] = recovery{}
			}
		}
		if active >= 2 {
			for b := range e.frozen {
				e.freeze(b)
			}
		}
		return
	}
	second := now.Unix()
	slot := int(second % 10)
	v := &e.successes[t.bucket][slot]
	if v.Second != second {
		*v = successBin{Second: second}
	}
	v.Count++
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
		e.frozenSince[t.bucket] = time.Time{}
		e.events = slices.DeleteFunc(e.events, func(v event) bool { return v.Bucket == t.bucket })
	}
}

func elapsedMillis(start, now time.Time) uint64 {
	return uint64(max(0, now.Sub(start).Milliseconds()))
}

func (e *Engine) settle(now time.Time) {
	if e.pendingNext.IsZero() || now.Before(e.pendingNext) {
		return
	}
	type key struct {
		node   string
		bucket int
	}
	services := map[key]map[string]bool{}
	for _, p := range e.pending {
		t := p.Ticket
		if t.cancelled || e.frozen[t.bucket] || t.site == "" {
			continue
		}
		k := key{t.node, t.bucket}
		if services[k] == nil {
			services[k] = map[string]bool{}
		}
		services[k][t.site] = true
	}
	keep := e.pending[:0]
	e.pendingNext = time.Time{}
	for _, p := range e.pending {
		t := p.Ticket
		if t.cancelled || e.frozen[t.bucket] {
			continue
		}
		if now.Sub(p.At) < 10*time.Second {
			keep = append(keep, p)
			due := p.At.Add(10 * time.Second)
			if e.pendingNext.IsZero() || due.Before(e.pendingNext) {
				e.pendingNext = due
			}
			continue
		}
		n := e.node(t.node, now)
		if len(services[key{t.node, t.bucket}]) >= 2 {
			n.Failure[t.bucket] = math.Min(2000, n.Failure[t.bucket]+500)
			n.FailureAt[t.bucket] = now
		}
	}
	e.pending = keep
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
			out["frozen_"+bucketNames[b]] = 1
			out["frozen_ms_"+bucketNames[b]] += elapsedMillis(e.frozenSince[b], e.now())
		}
	}
	return out
}
