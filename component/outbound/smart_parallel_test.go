// SPDX-License-Identifier: AGPL-3.0-only

package outbound

import (
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/daeuniverse/dae/common/consts"
	"github.com/daeuniverse/dae/component/outbound/dialer"
)

// Exercise the same confirmed site, a rotating working set and a stream
// larger than the 4096-site learning budget, with 256 competing callers.
func BenchmarkSmartRotation(b *testing.B) {
	for _, n := range []int{12, 100} {
		for _, count := range []int{1, 128, 8192} {
			b.Run(fmt.Sprintf("nodes%d/sites%d", n, count), func(b *testing.B) {
				names := make([]string, n)
				for i := range names {
					names[i] = fmt.Sprint(i)
				}
				g := smartFixture(b, "", "", names...)
				nt := &dialer.NetworkType{L4Proto: consts.L4ProtoStr_TCP, IpVersion: consts.IpVersionStr_4}
				hosts := make([]string, count)
				for i := range hosts {
					hosts[i] = fmt.Sprintf("app.site%d.test", i)
				}
				var seq atomic.Uint64
				pick := func() {
					host := hosts[(seq.Add(1)-1)%uint64(count)]
					_, _, _, tk, err := g.SelectSmart(host, nt, true, nil)
					if err != nil || tk == nil {
						b.Errorf("selection failed: %v", err)
						return
					}
					tk.Response(time.Millisecond)
				}
				for range min(4096, count) {
					pick()
				}
				b.SetParallelism(max(1, 256/runtime.GOMAXPROCS(0)))
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						pick()
					}
				})
			})
		}
	}
}

func BenchmarkSmartGroupParallel(b *testing.B) {
	for _, n := range []int{1, 12, 100} {
		names := make([]string, n)
		for i := range names {
			names[i] = fmt.Sprint(i)
		}
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			g := smartFixture(b, "", "", names...)
			nt := &dialer.NetworkType{L4Proto: consts.L4ProtoStr_TCP, IpVersion: consts.IpVersionStr_4}
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					_, _, _, ticket, err := g.SelectSmart("bench.test", nt, true, nil)
					if err != nil {
						b.Error(err)
						return
					}
					ticket.Response(time.Millisecond)
				}
			})
		})
	}
}
