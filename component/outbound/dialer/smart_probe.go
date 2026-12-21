/*
 * SPDX-License-Identifier: AGPL-3.0-only
 */
package dialer

import "time"

// ActivateScheduledCheck keeps the existing health worker and targeted recovery
// notifications, while assigning full periodic rounds to the group scheduler.
// The caller must classify all group references before starting checks.
func (d *Dialer) ActivateScheduledCheck() {
	d.tickerMu.Lock()
	if !d.checkActivated {
		d.smartScheduled.Store(true)
	}
	d.tickerMu.Unlock()
	d.ActivateCheck()
}

// NotifyScheduledCheck coalesces shared-group rounds with a recent full round.
// A dialer instance fixes the target, mark, method and generation, so unrelated
// check configurations cannot reuse this result.
func (d *Dialer) NotifyScheduledCheck(now time.Time) {
	last := d.smartFullCheck.Load()
	if last > 0 && now.Sub(time.Unix(0, last)) < 30*time.Second {
		return
	}
	d.NotifyCheck()
}

// ActivatePeriodicCheck restores ordinary cadence after a runtime policy change.
func (d *Dialer) ActivatePeriodicCheck() {
	d.smartScheduled.Store(false)
	d.ActivateCheck()
	d.NotifyCheck()
}
