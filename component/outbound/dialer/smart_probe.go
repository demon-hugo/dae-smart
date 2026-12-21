/*
 * SPDX-License-Identifier: AGPL-3.0-only
 */
package dialer

import (
	"strconv"
	"strings"
	"time"
)

// StableNodeKey returns the generation-independent node identity used by
// Smart selection, probe de-duplication and reload health inheritance.
// It prefers the stable node link and falls back to protocol/address/name only
// when a link is absent; a display-name change alone never changes the identity.
func (p *Property) StableNodeKey() string {
	if p == nil {
		return ""
	}
	if p.Link != "" {
		return p.Link
	}
	return p.Name + "\x00" + p.Address + "\x00" + p.Protocol
}

// StableNodeKey returns the stable node identity of this dialer.
func (d *Dialer) StableNodeKey() string {
	if d == nil {
		return ""
	}
	return d.Property().StableNodeKey()
}

func writeProbeKeyField(b *strings.Builder, value string) {
	b.WriteString(strconv.Itoa(len(value)))
	b.WriteByte(':')
	b.WriteString(value)
}

func writeProbeKeyList(b *strings.Builder, values []string) {
	writeProbeKeyField(b, strconv.Itoa(len(values)))
	for _, value := range values {
		writeProbeKeyField(b, value)
	}
}

// ProbeConfigKey encodes every health-check option that can change the probe
// destination or result for this instance. Two nodes with the same stable key
// but different targets/methods/marks are distinct probe identities.
func (d *Dialer) ProbeConfigKey() string {
	if d == nil || d.GlobalOption == nil {
		return ""
	}
	var b strings.Builder
	writeProbeKeyList(&b, d.TcpCheckOptionRaw.Raw)
	writeProbeKeyField(&b, d.TcpCheckOptionRaw.Method)
	writeProbeKeyField(&b, d.TcpCheckOptionRaw.ResolverNetwork)
	writeProbeKeyList(&b, d.CheckDnsOptionRaw.Raw)
	writeProbeKeyField(&b, d.CheckDnsOptionRaw.ResolverNetwork)
	writeProbeKeyField(&b, strconv.FormatUint(uint64(d.CheckDnsOptionRaw.Somark), 10))
	writeProbeKeyField(&b, strconv.FormatBool(d.CheckDnsTcp))
	writeProbeKeyField(&b, strconv.FormatInt(int64(d.CheckInterval), 10))
	writeProbeKeyField(&b, strconv.FormatInt(int64(d.CheckTolerance), 10))
	return b.String()
}

// SameProbeConfig reports whether two dialers use the same probe
// configuration. Dialers without a global option cannot be compared safely.
func (d *Dialer) SameProbeConfig(other *Dialer) bool {
	if d == nil || other == nil || d.GlobalOption == nil || other.GlobalOption == nil {
		return false
	}
	return d.ProbeConfigKey() == other.ProbeConfigKey()
}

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
	d.NotifyScheduledCheckWithReport(now, nil)
}

// NotifyScheduledCheckWithReport schedules a full round and reports whether it
// actually became an attempt. attempted is true when at least one probe task
// was accepted by the worker pool (even if the probe later fails) or when a
// recent full round is reused; it is false when retired, dropped, or rejected
// because the pool is overloaded.
func (d *Dialer) NotifyScheduledCheckWithReport(now time.Time, report func(bool)) {
	last := d.smartFullCheck.Load()
	if last > 0 && now.Sub(time.Unix(0, last)) < 30*time.Second {
		if report != nil {
			report(true)
		}
		return
	}
	if d.smartScheduled.Load() {
		d.notifySmartFullCheck(now, report)
		return
	}
	queued := d.notifyFullCheck()
	if report != nil {
		report(queued)
	}
}

// notifySmartFullCheck queues one scheduler-authorized full round. The worker
// ignores ordinary NotifyCheck wakeups for a smart-scheduled dialer, so only a
// round announced here runs and the 6+6 group cadence stays intact.
func (d *Dialer) notifySmartFullCheck(now time.Time, report func(bool)) {
	if d.ctx != nil {
		select {
		case <-d.ctx.Done():
			if report != nil {
				report(false)
			}
			return
		default:
		}
	}
	if report != nil {
		d.smartReportMu.Lock()
		d.smartReports = append(d.smartReports, report)
		d.smartReportMu.Unlock()
	}
	if !d.smartCheckPending.CompareAndSwap(false, true) {
		// A scheduler wakeup is already pending and will report for this
		// request as well; do not fill the notification channel.
		return
	}
	queued := false
	if d.checkCh != nil {
		select {
		case d.checkCh <- now:
			queued = true
		default:
		}
	}
	if queued {
		return
	}
	if d.checkCh != nil && len(d.checkCh) > 0 {
		// An already queued wakeup will consume this authorization.
		return
	}
	d.smartCheckPending.Store(false)
	d.finishSmartReports(d.takeSmartReports(), false)
}

func (d *Dialer) takeSmartReports() []func(bool) {
	d.smartReportMu.Lock()
	defer d.smartReportMu.Unlock()
	reports := d.smartReports
	d.smartReports = nil
	return reports
}

func (d *Dialer) finishSmartReports(reports []func(bool), attempted bool) {
	for _, report := range reports {
		report(attempted)
	}
}

// ActivatePeriodicCheck restores ordinary cadence after a runtime policy change.
func (d *Dialer) ActivatePeriodicCheck() {
	d.smartScheduled.Store(false)
	d.smartCheckPending.Store(false)
	d.finishSmartReports(d.takeSmartReports(), false)
	d.ActivateCheck()
	d.NotifyCheck()
}
