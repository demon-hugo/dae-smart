package control

import (
	"testing"
	"time"
)

func TestSmartProbeSmallGroupAllMembers(t *testing.T) {
	for n := 0; n <= 12; n++ {
		members := make([]smartProbeMember, n)
		for i := range members {
			members[i].index = i
		}
		got := selectSmartProbeMembers(members)
		if len(got) != n {
			t.Fatalf("n=%d got=%v", n, got)
		}
	}
}
func TestSmartProbePopularAndOldestAreDisjoint(t *testing.T) {
	members := make([]smartProbeMember, 20)
	for i := range members {
		members[i] = smartProbeMember{index: i, last: time.Unix(int64(100-i), 0)}
	}
	for i := 0; i < 6; i++ {
		members[i].usage = uint64(20 - i)
	}
	got := selectSmartProbeMembers(members)
	if len(got) != 12 {
		t.Fatal(got)
	}
	seen := map[int]bool{}
	for i, id := range got {
		if seen[id] {
			t.Fatalf("duplicate %d", id)
		}
		seen[id] = true
		if i < 6 && id != i {
			t.Fatalf("popular slot %d=%d", i, id)
		}
		if i >= 6 && id != 25-i {
			t.Fatalf("oldest slot %d=%d", i, id)
		}
	}
	if members[6].index != 6 {
		t.Fatal("input mutated")
	}
}
func TestSmartProbeRotationEventuallyAttemptsEveryMember(t *testing.T) {
	members := make([]smartProbeMember, 100)
	for i := range members {
		members[i].index = i
		if i < 6 {
			members[i].usage = 100
		}
	}
	seen := map[int]bool{}
	for round := 1; round <= 17; round++ {
		for _, id := range selectSmartProbeMembers(members) {
			seen[id] = true
			members[id].last = time.Unix(int64(round), 0)
		}
	}
	if len(seen) != 100 {
		t.Fatalf("starved %d members", 100-len(seen))
	}
}

func TestSmartProbeInitialIntervalsAreStaggered(t *testing.T) {
	if got := smartProbeInitialInterval(0, 1); got != smartProbeInterval {
		t.Fatalf("single group interval = %v", got)
	}
	var prev time.Duration
	for i := 0; i < 8; i++ {
		got := smartProbeInitialInterval(i, 8)
		if got <= 0 || got > smartProbeInterval {
			t.Fatalf("phase %d = %v", i, got)
		}
		if i > 0 && got >= prev {
			t.Fatalf("phases not strictly staggered: %v then %v", prev, got)
		}
		prev = got
	}
	if smartProbeInitialInterval(0, 8) != smartProbeInterval {
		t.Fatal("first group lost its five-minute baseline")
	}
	if spread := smartProbeInitialInterval(0, 8) - smartProbeInitialInterval(7, 8); spread > smartProbeStaggerWindow {
		t.Fatalf("stagger exceeds shared-dialer coalescing window: %v", spread)
	}
}
