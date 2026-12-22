// SPDX-License-Identifier: AGPL-3.0-only

package smart

import "time"

// The same ordered history serves the 10s freeze gate and the longer
// attribution/rollback lookback. Only the live suffix contributes to the
// gate. A late reply can unlink its silence without scanning other flows.
type failureHistory struct {
	first, last, live *event
	size              int
	silent            map[*Ticket]*event
	buckets           [4]outageEvidence
}

type outageEvidence struct {
	nodes, sites map[string]int
	bad          int
}

func changeIdentity(counts map[string]int, key string, delta int) {
	if key == "" {
		return
	}
	counts[key] += delta
	if counts[key] == 0 {
		delete(counts, key)
	}
}

func (h *failureHistory) account(v *event, delta int) {
	if v.Silent && v.IPOnly {
		return
	}
	b := &h.buckets[v.Bucket]
	if b.nodes == nil {
		b.nodes = make(map[string]int)
		b.sites = make(map[string]int)
	}
	b.bad += delta
	changeIdentity(b.nodes, v.Node, delta)
	changeIdentity(b.sites, v.Site, delta)
}

// All methods run under Engine.mu. Each retained failure enters and leaves
// the live window at most once, including cancellation and capacity eviction.
func (h *failureHistory) remove(v *event) {
	if v == nil {
		return
	}
	if v.live {
		h.account(v, -1)
	}
	if h.live == v {
		h.live = v.next
	}
	if v.prev == nil {
		h.first = v.next
	} else {
		v.prev.next = v.next
	}
	if v.next == nil {
		h.last = v.prev
	} else {
		v.next.prev = v.prev
	}
	if v.Silent {
		delete(h.silent, v.Ticket)
	}
	h.size--
}

func (h *failureHistory) add(v *event) {
	for h.live != nil && v.At.Sub(h.live.At) >= 10*time.Second {
		h.account(h.live, -1)
		h.live.live = false
		h.live = h.live.next
	}
	for h.first != nil && (h.size >= maxFailureEvents || v.At.Sub(h.first.At) >= failureEventRetention) {
		h.remove(h.first)
	}
	v.live = true
	v.prev = h.last
	if h.last == nil {
		h.first = v
	} else {
		h.last.next = v
	}
	h.last = v
	if h.live == nil {
		h.live = v
	}
	h.size++
	if v.Silent {
		if h.silent == nil {
			h.silent = make(map[*Ticket]*event)
		}
		h.silent[v.Ticket] = v
	}
	h.account(v, 1)
}

func (h *failureHistory) clearBucket(bucket int) {
	for v := h.first; v != nil; v = v.next {
		if v.Bucket == bucket {
			h.remove(v)
		}
	}
}
