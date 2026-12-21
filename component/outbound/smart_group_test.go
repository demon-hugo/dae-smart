// SPDX-License-Identifier: AGPL-3.0-only

package outbound

import (
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/daeuniverse/dae/common/consts"
	"github.com/daeuniverse/dae/component/outbound/dialer"
	"github.com/daeuniverse/dae/config"
	"github.com/stretchr/testify/require"
)

func smartFixture(t testing.TB, priority, disabled string, names ...string) *DialerGroup {
	t.Helper()
	p, err := NewDialerSelectionPolicyFromGroupParam(&config.Group{Policy: "smart", SmartPriority: priority, SmartDisabled: disabled})
	require.NoError(t, err)
	option := &dialer.GlobalOption{Log: log, CheckInterval: time.Minute}
	ds := make([]*dialer.Dialer, len(names))
	for i, name := range names {
		d := newNoopDialer(option)
		d.Property().Name = name
		ds[i] = d
		t.Cleanup(func() { _ = d.Close() })
	}
	g := NewDialerGroup(option, "smart-fixture", ds, newEmptyAnnotations(len(ds)), *p, func(bool, *dialer.NetworkType, bool) {})
	t.Cleanup(func() { _ = g.Close() })
	return g
}

func TestSmartConfiguration(t *testing.T) {
	for _, priority := range []string{"a:0", "a:-1", "a:NaN", "a:Inf", "a:1;", "a", "[:2", ":1"} {
		_, err := NewDialerSelectionPolicyFromGroupParam(&config.Group{Policy: "smart", SmartPriority: priority})
		require.Error(t, err, priority)
	}
	for _, policy := range []string{"fixed", "min", "random", "smart"} {
		_, err := NewDialerSelectionPolicyFromGroupParam(&config.Group{Policy: policy, SmartDisabled: "["})
		require.Error(t, err)
	}
	g := smartFixture(t, "^A:0.1;A:5", "^X", "A", "B", "X")
	require.True(t, g.IsSmart())
	require.Equal(t, .1, g.smart.Load().members[0].candidate.Priority)
	require.True(t, g.SmartDisabled(2))
	_, err := g.SetOverrideBoth(2)
	require.Error(t, err)
	_, err = g.SetOverride(SelectionNetworkUDP, 2)
	require.Error(t, err)
	d, _, _, ticket, err := g.SelectSmart("youtube.com", TestNetworkType, true, nil)
	require.NoError(t, err)
	require.Same(t, g.Dialers[0], d)
	ticket.Response(100 * time.Millisecond)
	require.Same(t, d, g.AutoSelected(SelectionNetworkTCP))
	d, _, _, _, err = g.SelectSmart("googlevideo.com", TestDataUdp4NetworkType, true, d)
	require.NoError(t, err)
	require.Same(t, g.Dialers[1], d)
	require.Equal(t, uint64(1), g.SmartUsage(1))
	_, err = g.SetOverrideBoth(1)
	require.NoError(t, err)
	d, _, _, _, err = g.SelectSmart("example.com", TestNetworkType, false, nil)
	require.NoError(t, err)
	require.Same(t, g.Dialers[1], d)
	_, _, _, _, err = g.SelectSmart("example.com", TestNetworkType, false, d)
	require.ErrorIs(t, err, ErrNoAliveDialer)
	_, err = g.ClearOverrideBoth()
	require.NoError(t, err)
	d, _, _, _, err = g.SelectSmart("example.com", TestNetworkType, true, nil)
	require.NoError(t, err)
	require.Same(t, g.Dialers[0], d)
}

func TestSmartDNSPreviewAndDisabledSingleton(t *testing.T) {
	g := smartFixture(t, "", "", "A", "B")
	before := g.SmartStats()
	_, _, _, ticket, err := g.SelectSmart("example.com", TestDnsUdp4NetworkType, false, nil)
	require.NoError(t, err)
	require.Nil(t, ticket)
	g.CaptureReloadSelectionFallback()
	require.Equal(t, before, g.SmartStats())
	for _, names := range [][]string{nil, {"A"}, {"A", "B"}} {
		disabled := smartFixture(t, "", ".*", names...)
		_, _, err = disabled.Select(TestNetworkType, false)
		require.ErrorIs(t, err, ErrNoAliveDialer)
		_, _, _, _, err = disabled.SelectSmart("example.com", TestNetworkType, false, nil)
		require.ErrorIs(t, err, ErrNoAliveDialer)
	}
}

func TestSmartReloadAndRestart(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.Chmod(dir, 0700))
	old := smartFixture(t, "^A:0.1", "", "A", "B")
	release := old.ShareSmartState(dir)
	t.Cleanup(func() { _ = release() })
	_, _, _, ticket, err := old.SelectSmart("auth.openai.com", TestNetworkType, true, nil)
	require.NoError(t, err)
	ticket.Response(80 * time.Millisecond)
	require.NoError(t, FlushSmartState())
	files, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(files), 2)
	next := smartFixture(t, "", "", "B", "A")
	releaseNext := next.ShareSmartState(dir)
	t.Cleanup(func() { _ = releaseNext() })
	require.Same(t, old.smart.Load().engine, next.smart.Load().engine)
	require.NoError(t, release())
	var wg sync.WaitGroup
	for i := range 64 {
		wg.Go(func() {
			d, _, _, tk, err := next.SelectSmart("chatgpt.com", TestNetworkType, true, nil)
			if err != nil || d != next.Dialers[1] {
				t.Errorf("selection %d failed: %v", i, err)
				return
			}
			tk.Response(80 * time.Millisecond)
		})
	}
	wg.Wait()
	require.NoError(t, releaseNext())
	fresh := smartFixture(t, "", "", "B", "A")
	closeFresh := fresh.ShareSmartState(dir)
	defer closeFresh()
	require.Equal(t, uint64(1), fresh.SmartStats()["sites"])
	d, _, _, _, err := fresh.SelectSmart("oaistatic.com", TestNetworkType, true, nil)
	require.NoError(t, err)
	require.Same(t, fresh.Dialers[1], d)
}

func TestSmartLargeGroupConcurrentExclusions(t *testing.T) {
	names := make([]string, 100)
	for i := range names {
		names[i] = fmt.Sprintf("node-%d", i)
	}
	// Exercise both a full candidate list and a single pinned candidate
	// using the same buffers. A failed pinned retry must return no node.
	g := smartFixture(t, "", "^node-99$", names...)
	nt := &dialer.NetworkType{L4Proto: consts.L4ProtoStr_TCP, IpVersion: consts.IpVersionStr_4}
	var wg sync.WaitGroup
	for worker := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range 64 {
				exclude := g.Dialers[(worker+j)%99]
				d, _, _, ticket, err := g.SelectSmart("example.org", nt, true, exclude)
				if err != nil || d == nil || d == exclude || d == g.Dialers[99] || ticket == nil {
					t.Errorf("bad selection with exclusion: %v", err)
					return
				}
				ticket.Response(time.Millisecond)
			}
		}()
	}
	wg.Wait()
	_, err := g.SetOverrideBoth(92)
	require.NoError(t, err)
	d, _, _, ticket, err := g.SelectSmart("example.org", nt, true, nil)
	require.NoError(t, err)
	require.Same(t, g.Dialers[92], d)
	_, _, _, _, err = g.SelectSmart("example.org", nt, true, d)
	require.ErrorIs(t, err, ErrNoAliveDialer)
	ticket.Response(time.Millisecond)
	require.Equal(t, uint64(16*64+1), g.SmartStats()["response_samples"])
}

func TestSmartLargeGroupLeaseAdmission(t *testing.T) {
	names := make([]string, 100)
	for i := range names {
		names[i] = fmt.Sprintf("node-%d", i)
	}
	g := smartFixture(t, "^node-0$:0.1", "^node-99$", names...)
	const host = "www.example.org"
	nt := &dialer.NetworkType{L4Proto: consts.L4ProtoStr_TCP, IpVersion: consts.IpVersionStr_4}
	d, _, _, first, err := g.SelectSmart(host, nt, true, nil)
	require.NoError(t, err)
	require.Same(t, g.Dialers[0], d)
	first.Response(time.Millisecond)
	var wg sync.WaitGroup
	for range 128 {
		wg.Go(func() {
			got, _, admission, tk, err := g.SelectSmart(host, nt, true, nil)
			if err != nil || got != d || admission == nil || *admission != *nt || tk == nil {
				t.Errorf("inconsistent lease: %v", err)
				return
			}
			tk.Response(time.Millisecond)
		})
	}
	wg.Wait()
	require.Positive(t, g.SmartStats()["lease_hits"])
	require.Equal(t, uint64(129), g.SmartUsage(0))
	require.Equal(t, uint64(129), g.SmartStats()["response_samples"])
	_, err = g.SetOverrideBoth(1)
	require.NoError(t, err)
	got, _, _, _, err := g.SelectSmart(host, nt, true, nil)
	require.NoError(t, err)
	require.Same(t, g.Dialers[1], got)
	_, err = g.ClearOverrideBoth()
	require.NoError(t, err)
	d.ReportUnavailableForced(nt, fmt.Errorf("offline"))
	got, _, _, tk, err := g.SelectSmart(host, nt, true, nil)
	require.NoError(t, err)
	require.NotSame(t, d, got)
	require.NotSame(t, g.Dialers[99], got)
	tk.Response(time.Millisecond)
	retry, _, _, _, err := g.SelectSmart(host, nt, true, got)
	require.NoError(t, err)
	require.NotSame(t, got, retry)
	require.NotSame(t, d, retry)
}

func TestSmartSmallGroupReuse(t *testing.T) {
	for _, n := range []int{1, 2, 12, 16} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			names := make([]string, n)
			for i := range names {
				names[i] = fmt.Sprint(i)
			}
			g := smartFixture(t, "^0$:0.1", "", names...)
			for _, nt := range []*dialer.NetworkType{TestNetworkType, TestDataUdp4NetworkType} {
				before := g.SmartStats()["lease_hits"]
				for range 16 {
					d, _, actual, tk, err := g.SelectSmart("a.example.org", nt, true, nil)
					require.NoError(t, err)
					require.Same(t, g.Dialers[0], d)
					require.Equal(t, nt, actual)
					tk.Response(time.Millisecond)
				}
				require.Greater(t, g.SmartStats()["lease_hits"], before)
			}
			require.Equal(t, uint64(32), g.SmartStats()["response_samples"])
			require.Equal(t, uint64(32), g.SmartUsage(0))
			g.Dialers[0].ReportUnavailableForced(TestNetworkType, fmt.Errorf("offline"))
			d, _, _, _, err := g.SelectSmart("a.example.org", TestNetworkType, true, nil)
			if n == 1 {
				require.ErrorIs(t, err, ErrNoAliveDialer)
			} else {
				require.NoError(t, err)
				require.NotSame(t, g.Dialers[0], d)
			}
		})
	}
}

func BenchmarkSmartGroup(b *testing.B) {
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
			for b.Loop() {
				_, _, _, t, err := g.SelectSmart("chatgpt.com", nt, true, nil)
				if err != nil {
					b.Fatal(err)
				}
				t.Response(time.Millisecond)
			}
		})
	}
}
