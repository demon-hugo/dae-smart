/*
 * SPDX-License-Identifier: AGPL-3.0-only
 */
package control

import (
	"fmt"
	"sync"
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

// smartProbeFirstDelay staggers the first round of each Smart group across the
// same window, so startup does not schedule every group's 6+6 batch at once.
func smartProbeFirstDelay(index, count int) time.Duration {
	return smartProbeInterval - smartProbeInitialInterval(index, count)
}

// startupCheckGroups classifies the referenced outbounds the same way for both
// initial activation and the network-ready wakeup: dialers in any ordinary
// group keep normal checks, while Smart-only members are owned by the group
// scheduler. A missing reference set means every outbound is referenced (the
// constructor expands an empty routing reference set that way).
func (c *ControlPlane) startupCheckGroups() (map[*dialer.Dialer]bool, []*outbound.DialerGroup) {
	ordinary := make(map[*dialer.Dialer]bool)
	var groups []*outbound.DialerGroup
	if c == nil {
		return ordinary, groups
	}
	for _, g := range c.outbounds {
		if g == nil {
			continue
		}
		if len(c.referencedOutbounds) > 0 {
			if _, ok := c.referencedOutbounds[g.Name]; !ok {
				continue
			}
		}
		if g.IsSmart() {
			groups = append(groups, g)
			continue
		}
		for _, d := range g.Dialers {
			if d != nil {
				ordinary[d] = true
			}
		}
	}
	return ordinary, groups
}

// smartProbeGroupMembers builds the probe units for one Smart group. Repeated
// subscription entries with the same stable node identity and probe
// configuration share one unit and one 6+6 slot; their usage aggregates to the
// maximum so a heavily used duplicate still promotes its identity. Shared
// ordinary-group instances and disabled entries are excluded.
func smartProbeGroupMembers(g *outbound.DialerGroup, ordinary map[*dialer.Dialer]bool, last map[string]time.Time) ([]smartProbeMember, map[int]string) {
	type probeUnit struct {
		index int
		usage uint64
		key   string
	}
	units := make([]*probeUnit, 0, len(g.Dialers))
	byKey := make(map[string]*probeUnit, len(g.Dialers))
	for j, d := range g.Dialers {
		if d == nil || ordinary[d] || g.SmartDisabled(j) {
			continue
		}
		config := d.ProbeConfigKey()
		identity := d.StableNodeKey()
		key := identity + "\x00" + config
		if identity == "" {
			key = fmt.Sprintf("\x00instance:%d\x00%s", j, config)
		}
		usage := g.SmartUsage(j)
		unit := byKey[key]
		if unit == nil {
			unit = &probeUnit{index: j, usage: usage, key: key}
			byKey[key] = unit
			units = append(units, unit)
		} else if usage > unit.usage {
			unit.usage = usage
		}
	}
	members := make([]smartProbeMember, len(units))
	keys := make(map[int]string, len(units))
	for i, unit := range units {
		members[i] = smartProbeMember{index: unit.index, usage: unit.usage, last: last[unit.key]}
		keys[unit.index] = unit.key
	}
	return members, keys
}

func (c *ControlPlane) activateSmartChecks() {
	c.smartChecks.Do(c.startGroupChecks)
}
func (c *ControlPlane) startGroupChecks() {
	ordinary, groups := c.startupCheckGroups()
	for d := range ordinary {
		d.ActivateCheck()
	}
	for _, g := range groups {
		for j, d := range g.Dialers {
			if d == nil || ordinary[d] || g.SmartDisabled(j) {
				continue
			}
			d.ActivateScheduledCheck()
		}
	}
	if len(groups) == 0 || c.ctx == nil {
		return
	}
	go c.runSmartProbeScheduler(ordinary, groups)
}

func (c *ControlPlane) runSmartProbeScheduler(ordinary map[*dialer.Dialer]bool, groups []*outbound.DialerGroup) {
	last := make(map[*outbound.DialerGroup]map[string]time.Time, len(groups))
	var lastMu sync.Mutex
	now := time.Now()
	due := make([]time.Time, len(groups))
	for i := range groups {
		due[i] = now.Add(smartProbeFirstDelay(i, len(groups)))
	}
	timer := time.NewTimer(time.Millisecond)
	defer timer.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case now = <-timer.C:
		}
		for i, group := range groups {
			if now.Before(due[i]) {
				continue
			}
			if !group.IsSmart() {
				for _, d := range group.Dialers {
					if d != nil {
						d.ActivatePeriodicCheck()
					}
				}
				due[i] = due[i].Add(smartProbeInterval)
				if due[i].Before(now) {
					due[i] = now.Add(smartProbeInterval)
				}
				continue
			}
			lastMu.Lock()
			if last[group] == nil {
				last[group] = make(map[string]time.Time)
			}
			members, keys := smartProbeGroupMembers(group, ordinary, last[group])
			lastMu.Unlock()
			selected := selectSmartProbeMembers(members)
			for _, j := range selected {
				d := group.Dialers[j]
				if d == nil {
					continue
				}
				probeKey := keys[j]
				requestedAt := now
				d.NotifyScheduledCheckWithReport(requestedAt, func(attempted bool) {
					if !attempted {
						return
					}
					lastMu.Lock()
					if last[group] == nil {
						last[group] = make(map[string]time.Time)
					}
					if requestedAt.After(last[group][probeKey]) {
						last[group][probeKey] = requestedAt
					}
					lastMu.Unlock()
				})
			}
			due[i] = due[i].Add(smartProbeInterval)
			if due[i].Before(now) {
				due[i] = now.Add(smartProbeInitialInterval(i, len(groups)))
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
}
