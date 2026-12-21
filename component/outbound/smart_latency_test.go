// SPDX-License-Identifier: AGPL-3.0-only

package outbound

import (
	"fmt"
	"runtime"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/daeuniverse/dae/common/consts"
	"github.com/daeuniverse/dae/component/outbound/dialer"
)

// Measure the caller's selection latency, including lock wait. Feedback
// competes with selection, but is outside the timed sample. Equal responses
// deliberately exercise the worst case for deterministic candidate ranking.
func BenchmarkSmartSelectionLatency(b *testing.B) {
	names := make([]string, 100)
	for i := range names {
		names[i] = fmt.Sprint(i)
	}
	g := smartFixture(b, "", "", names...)
	nt := &dialer.NetworkType{L4Proto: consts.L4ProtoStr_TCP, IpVersion: consts.IpVersionStr_6}
	hosts := make([]string, 8192)
	for i := range hosts {
		hosts[i] = fmt.Sprintf("app.site%d.test", i)
	}
	for _, host := range hosts[:4096] {
		_, _, _, tk, err := g.SelectSmart(host, nt, true, nil)
		if err != nil || tk == nil {
			b.Fatal("warmup selection failed", err)
		}
		tk.Response(time.Millisecond)
	}
	var seq atomic.Uint64
	samples := make([]int64, b.N)
	b.SetParallelism(max(1, 256/runtime.GOMAXPROCS(0)))
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			i := seq.Add(1) - 1
			host := hosts[(4096+i)%uint64(len(hosts))]
			start := time.Now()
			_, _, _, tk, err := g.SelectSmart(host, nt, true, nil)
			samples[i] = time.Since(start).Nanoseconds()
			if err != nil || tk == nil {
				b.Errorf("selection failed: %v", err)
				return
			}
			tk.Response(time.Millisecond)
		}
	})
	b.StopTimer()
	slices.Sort(samples)
	b.ReportMetric(float64(samples[(len(samples)-1)*95/100])/1000, "p95-us")
	b.ReportMetric(float64(samples[(len(samples)-1)*99/100])/1000, "p99-us")
}
