/*
 * SPDX-License-Identifier: AGPL-3.0-only
 */
package control

import (
	"sort"
	"time"
)

type smartProbeMember struct {
	index int
	usage uint64
	last  time.Time
}

// selectSmartProbeMembers returns disjoint popular and least recently attempted
// sets. Failed attempts advance last too, preserving starvation freedom.
func selectSmartProbeMembers(members []smartProbeMember) []int {
	members = append([]smartProbeMember(nil), members...)
	sort.SliceStable(members, func(i, j int) bool {
		if members[i].usage != members[j].usage {
			return members[i].usage > members[j].usage
		}
		if !members[i].last.Equal(members[j].last) {
			return members[i].last.Before(members[j].last)
		}
		return members[i].index < members[j].index
	})
	n := len(members)
	if n > 12 {
		sort.SliceStable(members[6:], func(i, j int) bool {
			a, b := members[6+i], members[6+j]
			if !a.last.Equal(b.last) {
				return a.last.Before(b.last)
			}
			return a.index < b.index
		})
		n = 12
	}
	result := make([]int, n)
	for i := range result {
		result[i] = members[i].index
	}
	return result
}
