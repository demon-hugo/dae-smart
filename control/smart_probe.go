/*
 * SPDX-License-Identifier: AGPL-3.0-only
 */
package control

import (
	"time"

	"github.com/daeuniverse/dae/component/outbound"
	"github.com/daeuniverse/dae/component/outbound/dialer"
)

const (
	smartProbeInterval      = 5 * time.Minute
	smartProbeStaggerWindow = 24 * time.Second
)

// smartProbeInitialInterval distributes each group's periodic phase within a
// window shorter than the shared-dialer 30-second coalescing interval. Later
// rounds keep each group on an exact five-minute cadence, smooth the startup
// burst, and avoid probing the same dialer separately for staggered groups.
func smartProbeInitialInterval(index, count int) time.Duration {
	if count <= 1 {
		return smartProbeInterval
	}
	offset := smartProbeStaggerWindow * time.Duration(index) / time.Duration(count)
	return smartProbeInterval - offset
}

func (c *ControlPlane) activateSmartChecks() {
	c.smartChecks.Do(c.startGroupChecks)
}
func (c *ControlPlane) startGroupChecks() {
	ordinary := make(map[*dialer.Dialer]bool)
	var groups []*outbound.DialerGroup
	for _, g := range c.outbounds {
		if _, ok := c.referencedOutbounds[g.Name]; !ok {
			continue
		}
		if g.IsSmart() {
			groups = append(groups, g)
		} else {
			for _, d := range g.Dialers {
				ordinary[d] = true
			}
		}
	}
	for d := range ordinary {
		d.ActivateCheck()
	}
	for _, g := range groups {
		for _, d := range g.Dialers {
			if !ordinary[d] {
				d.ActivateScheduledCheck()
			}
		}
	}
	if len(groups) == 0 || c.ctx == nil {

		return
	}
	go func() {
		last := make(map[*outbound.DialerGroup]map[int]time.Time)
		first := make([]bool, len(groups))
		due := make([]time.Time, len(groups))
		now := time.Now()
		for i := range groups {
			first[i] = true
			due[i] = now
		}
		timer := time.NewTimer(time.Millisecond)
		defer timer.Stop()
		for {
			select {
			case <-c.ctx.Done():
				return
			case now = <-timer.C:
			}
			for i, g := range groups {
				if now.Before(due[i]) {
					continue
				}
				if !g.IsSmart() {
					for _, d := range g.Dialers {
						d.ActivatePeriodicCheck()
					}
					due[i] = due[i].Add(smartProbeInterval)
					if due[i].Before(now) {
						due[i] = now.Add(smartProbeInterval)
					}
					continue
				}
				if last[g] == nil {
					last[g] = make(map[int]time.Time)
				}
				var members []smartProbeMember
				for j := range g.Dialers {
					if !g.SmartDisabled(j) {
						members = append(members, smartProbeMember{index: j, usage: g.SmartUsage(j), last: last[g][j]})
					}
				}
				for _, j := range selectSmartProbeMembers(members) {
					last[g][j] = now
					g.Dialers[j].NotifyScheduledCheck(now)
				}
				if first[i] {
					first[i] = false
					due[i] = now.Add(smartProbeInitialInterval(i, len(groups)))
				} else {
					due[i] = due[i].Add(smartProbeInterval)
					if due[i].Before(now) {
						due[i] = now.Add(smartProbeInitialInterval(i, len(groups)))
					}
				}
			}
			next := time.Time{}
			for _, at := range due {
				if at.After(now) && (next.IsZero() || at.Before(next)) {
					next = at
				}
			}
			if next.IsZero() {
				next = now.Add(smartProbeInterval)
			}
			timer.Reset(time.Until(next))
		}
	}()
}
