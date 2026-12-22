// SPDX-License-Identifier: AGPL-3.0-only
package smart

import "time"

// Keep a bounded number of coexisting target/family combinations on a node.
// An old group may still be draining when its replacement changes probe URL.
// Unlabelled Probe fields from legacy snapshots are deliberately not imported.
const maxProbeSamples = 8

type probeSample struct {
	Config  string
	Bucket  int
	Average average
}

// BindProbeConfig is called before publishing a candidate, after choosing the
// shared writer. No raw check URLs or marks are stored in the snapshot.
func (e *Engine) BindProbeConfig(c *Candidate, config string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	c.probeConfig = e.hash("probe-config", config)
}

func (n *node) probe(bucket int, config string) *average {
	for i := range n.Probes {
		p := &n.Probes[i]
		if p.Bucket == bucket && p.Config == config {
			return &p.Average
		}
	}
	return nil
}

func (n *node) addProbe(bucket int, config string, latency time.Duration, at time.Time) bool {
	p := n.probe(bucket, config)
	if p == nil {
		v := probeSample{Bucket: bucket, Config: config}
		if len(n.Probes) < maxProbeSamples {
			n.Probes = append(n.Probes, v)
			p = &n.Probes[len(n.Probes)-1].Average
		} else {
			oldest := 0
			for i := 1; i < len(n.Probes); i++ {
				if n.Probes[i].Average.At.Before(n.Probes[oldest].Average.At) {
					oldest = i
				}
			}
			if !at.After(n.Probes[oldest].Average.At) {
				return false
			}
			n.Probes[oldest] = v
			p = &n.Probes[oldest].Average
		}
	} else if !at.After(p.At) {
		return false
	}
	p.add(clampLatency(latency), at)
	return true
}

func (e *Engine) ObserveProbe(id string, bucket int, latency time.Duration) {
	e.ObserveProbeAt(Candidate{ID: id}, bucket, latency, e.now())
}

// ObserveProbeAt deduplicates both scheduled and manual samples under the
// engine lock. Delayed imports never renew freshness or displace newer probes.
func (e *Engine) ObserveProbeAt(c Candidate, bucket int, latency time.Duration, at time.Time) {
	if !validBucket(bucket) || c.ID == "" || latency <= 0 || at.IsZero() {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	now := e.now()
	if age := now.Sub(at); age < 0 || age >= freshTTL {
		return
	}
	e.settle(now)
	if !e.frozen[bucket] && e.node(e.hash("node", c.ID), now).addProbe(bucket, c.probeConfig, latency, at) {
		e.stats["probe_samples"]++
	}
}
