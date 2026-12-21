// SPDX-License-Identifier: AGPL-3.0-only

package control

import (
	"testing"
	"time"
)

// Keep other requests outstanding while short flows arrive and complete.
func BenchmarkSmartFlowParallel(b *testing.B) {
	held := make([]*smartFlow, 256)
	for i := range held {
		f, _ := testSmartFlow()
		f.sentAt(time.Now())
		held[i] = f
	}
	b.Cleanup(func() {
		for _, f := range held {
			f.close()
		}
	})
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			f, _ := testSmartFlow()
			f.sentAt(time.Now())
			f.response(time.Now())
			f.close()
		}
	})
}
