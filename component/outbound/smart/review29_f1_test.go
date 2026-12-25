// SPDX-License-Identifier: AGPL-3.0-only
package smart

import (
	"testing"
	"time"
)

func TestReview29OldGenerationCallbacksDoNotAffectNewGeneration(t *testing.T) {
	for _, early := range []bool{true, false} {
		name := "response-after-reload"
		if early {
			name = "response-before-reload"
		}
		t.Run(name, func(t *testing.T) {
			e, _ := clockEngine()
			const host = "v.example.org"
			for range 3 {
				measure(t, e, host, 0, 100*time.Millisecond, 0)
			}
			var old []*Ticket
			for range 3 {
				_, x := e.Pick(host, 0, candidates())
				if early {
					x.Response(100 * time.Millisecond)
				}
				old = append(old, x)
			}
			e.ResetDecisionEvents()
			for _, x := range old {
				if !early {
					x.Response(100 * time.Millisecond)
				}
				x.Transfer(time.Second)
			}
			idx, _ := e.Pick(host, 0, candidates())
			s := e.Stats()
			if s["mib_samples"] != 3 || s["speed_suspected"] != 0 || idx != 0 {
				t.Fatalf("after reload: mib_samples=%d suspected=%d next=%d; want 3,0,0", s["mib_samples"], s["speed_suspected"], idx)
			}
		})
	}
}

func TestReview29ReloadClearsPartialSlowSequenceButKeepsBaseline(t *testing.T) {
	e, _ := clockEngine()
	const host = "video.example.org"
	for range 3 {
		measure(t, e, host, 0, 100*time.Millisecond, 0)
	}
	measure(t, e, host, 0, time.Second, 0)
	_, key, _ := e.siteIDs(host, 0)
	st := e.speeds[key]
	if st == nil || len(st.Minima) == 0 || st.slow[2].At.IsZero() {
		t.Fatal("precondition: expected baseline and unfinished slow sequence")
	}
	baseline := st.Minima[0]
	e.ResetDecisionEvents()
	st = e.speeds[key]
	if st == nil || len(st.Minima) == 0 || st.Minima[0] != baseline {
		t.Fatal("reload discarded confirmed speed baseline")
	}
	for _, p := range st.slow {
		if !p.At.IsZero() {
			t.Fatal("unfinished slow sequence crossed reload")
		}
	}
	if st.source != "" || st.siteSeq != 0 {
		t.Fatal("unfinished slow sequence crossed reload")
	}
	for range 2 {
		measure(t, e, host, 0, time.Second, 0)
	}
	if e.Stats()["speed_suspected"] != 0 {
		t.Fatal("partial slow sequence survived reload")
	}
	measure(t, e, host, 0, time.Second, 0)
	if e.Stats()["speed_suspected"] != 1 {
		t.Fatal("fresh slow sequence did not trigger speed validation")
	}
}
