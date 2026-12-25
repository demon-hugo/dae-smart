// SPDX-License-Identifier: AGPL-3.0-only
package smart

import (
	"bytes"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func clockEngine() (*Engine, *time.Time) {
	e := New()
	n := time.Unix(1800000000, 0)
	e.now = func() time.Time { return n }
	return e, &n
}
func candidates() []Candidate {
	return []Candidate{{Index: 0, ID: "a", Priority: 1, Probe: 100 * time.Millisecond}, {Index: 1, ID: "b", Priority: 1, Probe: 200 * time.Millisecond}}
}
func TestSite(t *testing.T) {
	for _, c := range []struct{ input, site, service string }{
		{"API.Example.CO.UK.:443", "example.co.uk", "example.co.uk"},
		{"auth.openai.com", "openai.com", "service-openai"}, {"google.co.jp", "google.co.jp", "service-google"},
		{"evilgoogle.com", "evilgoogle.com", "evilgoogle.com"}, {"google.com.evil.org", "evil.org", "evil.org"},
		{"a.appspot.com", "a.appspot.com", "a.appspot.com"}, {"b.web.app", "b.web.app", "b.web.app"},
		{"a.azurewebsites.net", "a.azurewebsites.net", "a.azurewebsites.net"},
		{"tenant.sharepoint.com", "sharepoint.com", "service-microsoft"},
		{"localhost", "", ""}, {"127.0.0.1:443", "", ""}, {"[::1]:443", "", ""}, {"bad..com", "", ""}, {"-bad.com", "", ""},
		{"bücher.de", "xn--bcher-kva.de", "xn--bcher-kva.de"},
	} {
		a, b := Site(c.input)
		if a != c.site || b != c.service {
			t.Errorf("%s got %q,%q", c.input, a, b)
		}
	}
}
func TestConcurrentServiceLease(t *testing.T) {
	e := New()
	cs := candidates()
	var wg sync.WaitGroup
	ch := make(chan int, 1000)
	for i := 0; i < 1000; i++ {
		wg.Go(func() {
			idx, ticket := e.Pick("www.example.com", 0, cs)
			ticket.Response(100 * time.Millisecond)
			ch <- idx
		})
	}
	wg.Wait()
	close(ch)
	for idx := range ch {
		if idx != 0 {
			t.Fatal("concurrent exit changed", idx)
		}
	}
	if e.Stats()["response_samples"] != 1000 {
		t.Fatal(e.Stats())
	}
}
func TestCrossNetworkAndLateResponse(t *testing.T) {
	e, n := clockEngine()
	cs := candidates()
	_, old := e.Pick("chatgpt.com", 0, cs)
	if i, _ := e.Pick("api.openai.com", 3, cs); i != 0 {
		t.Fatal(i)
	}
	*n = n.Add(11 * time.Second)
	if i, ticket := e.Pick("chatgpt.com", 0, cs[1:]); i != 1 {
		t.Fatal(i)
	} else {
		ticket.Response(100 * time.Millisecond)
	}
	old.Response(time.Millisecond)
	if i, _ := e.Pick("chatgpt.com", 0, cs); i != 1 {
		t.Fatal("late callback stole lease", i)
	}
	if i, _ := e.Pick("chatgpt.com", 3, cs); i != 1 {
		t.Fatal("new lease initial preference mismatch", i)
	}
}
func TestSingleSlowAndSustainedSwitch(t *testing.T) {
	e, n := clockEngine()
	cs := candidates()
	cs[1].Probe = 110 * time.Millisecond
	_, ticket := e.Pick("example.com", 0, cs)
	ticket.Response(100 * time.Millisecond)
	chosen, _ := e.Pick("example.com", 0, cs)
	slowID := chosen
	for j := 0; j < 3; j++ {
		*n = n.Add(10 * time.Second)
		idx, tt := e.Pick("example.com", 0, cs)
		if j < 2 && idx != slowID {
			t.Fatal("switched before three windows")
		}
		tt.Response(5 * time.Second)
	}
	*n = n.Add(10 * time.Second)
	idx, _ := e.Pick("example.com", 0, cs)
	if idx == slowID {
		t.Fatal("did not switch sustained degradation", e.Stats())
	}
}
func TestExpiryAndBucketIsolation(t *testing.T) {
	e, n := clockEngine()
	cs := candidates()
	_, ticket := e.Pick("example.com", 0, cs)
	ticket.Response(100 * time.Millisecond)
	cs[0].Priority = 10
	if i, _ := e.Pick("example.com", 1, cs); i != 0 {
		t.Fatal("cross bucket lease lost")
	}
	*n = n.Add(time.Hour)
	if i, _ := e.Pick("example.com", 0, cs); i != 1 {
		t.Fatal("expired site retained", i)
	}
	e2, _ := clockEngine()
	e2.ObserveProbe("a", 0, time.Second)
	e2.ObserveProbe("b", 0, time.Millisecond)
	if e2.Preview(0, cs) != 1 {
		t.Fatal("wrong tcp4")
	}
	cs[0].Priority = 1
	if e2.Preview(2, cs) != 0 {
		t.Fatal("tcp samples leaked into udp")
	}
}
func TestFailureFreezeAndRecovery(t *testing.T) {
	e, n := clockEngine()
	for i := 0; i < 3; i++ {
		_, tt := e.Pick(fmt.Sprintf("site%d.com", i), 0, []Candidate{{ID: fmt.Sprint(i), Index: i}})
		tt.Failure()
	}
	if e.Stats()["frozen_tcp4"] != 1 {
		t.Fatal(e.Stats())
	}
	*n = n.Add(11 * time.Second)
	for window := 0; window < 2; window++ {
		for i := 0; i < 2; i++ {
			_, tt := e.Pick(fmt.Sprintf("good%d.com", i), 0, []Candidate{{ID: fmt.Sprint(i), Index: i}})
			tt.Response(time.Millisecond)
		}
		*n = n.Add(10 * time.Second)
	}
	if e.Stats()["frozen_tcp4"] != 0 {
		t.Fatal("did not recover", e.Stats())
	}
	for _, v := range e.nodes {
		if v.Failure[0] != 0 {
			t.Fatal("global outage polluted score")
		}
	}
}
func TestSilentLateSuccess(t *testing.T) {
	e, n := clockEngine()
	_, tt := e.Pick("example.com", 0, candidates())
	tt.Silent()
	tt.Silent()
	*n = n.Add(15 * time.Second)
	tt.Response(time.Millisecond)
	tt.Response(time.Second)
	e.Pick("example.com", 0, candidates())
	if e.Stats()["silent_samples"] != 1 || e.Stats()["response_samples"] != 1 {
		t.Fatal(e.Stats())
	}
	for _, s := range e.sites {
		for _, r := range s.Nodes {
			if r.Fails[0] != 0 {
				t.Fatal("late success retained silence failure")
			}
		}
	}
}
func TestPreviewAndInvalidInputs(t *testing.T) {
	e := New()
	if e.Preview(0, candidates()) != 0 {
		t.Fatal()
	}
	if len(e.nodes) != 0 || len(e.sites) != 0 || len(e.stats) != 0 {
		t.Fatal("preview mutated learning")
	}
	for _, b := range []int{-1, 4} {
		if i, tt := e.Pick("example.com", b, candidates()); i != -1 || tt != nil {
			t.Fatal()
		}
	}
	if i, _ := e.Pick("", 0, []Candidate{{ID: "bad", Priority: math.NaN()}}); i != -1 {
		t.Fatal()
	}
}
func TestPerSecondAggregation(t *testing.T) {
	var a average
	n := time.Now()
	a.add(100, n)
	a.add(300, n)
	if a.Value != 200 {
		t.Fatal(a.Value)
	}
	a.add(100, n.Add(time.Minute))
	expected := 200 + (1-math.Exp2(-.5))*(100-200)
	if math.Abs(a.Value-expected) > 1e-9 {
		t.Fatal(a.Value, expected)
	}
}
func TestPersistencePrivacyAndCorruption(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	e := New()
	if err := e.Open(dir, "secret-group"); err != nil {
		t.Fatal(err)
	}
	_, tt := e.Pick("private.example.com", 0, []Candidate{{ID: "secret-node", Index: 4}})
	tt.Response(123 * time.Millisecond)
	if err := e.Save(); err != nil {
		t.Fatal(err)
	}
	path := e.StatePath()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{"private.example", "secret-node", "secret-group"} {
		if bytes.Contains(data, []byte(secret)) {
			t.Fatal("plaintext persisted")
		}
	}
	loaded := New()
	if err := loaded.Open(dir, "secret-group"); err != nil {
		t.Fatal(err)
	}
	if len(loaded.sites) != 1 || len(loaded.nodes) != 1 {
		t.Fatal("learning lost")
	}
	if mode, _ := os.Stat(path); mode.Mode().Perm() != 0600 {
		t.Fatal("permissions")
	}
	data[len(data)/2] ^= 1
	if err = os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	bad := New()
	if bad.Open(dir, "secret-group") == nil {
		t.Fatal("corruption accepted")
	}
	if err := bad.Save(); err != nil {
		t.Fatal(err)
	}
	unchanged, _ := os.ReadFile(path)
	if !bytes.Equal(data, unchanged) {
		t.Fatal("corruption overwritten")
	}
	e.Close()
	loaded.Close()
}
func TestPersistenceRejectsSymlinksAndUnsafePermissions(t *testing.T) {
	dir := t.TempDir()
	outside := filepath.Join(t.TempDir(), "outside")
	os.WriteFile(outside, bytes.Repeat([]byte{1}, 32), 0600)
	os.Symlink(outside, filepath.Join(dir, "key"))
	if New().Open(dir, "group") == nil {
		t.Fatal("symlink accepted")
	}
	bad := filepath.Join(t.TempDir(), "state")
	os.Mkdir(bad, 0755)
	if New().Open(bad, "group") == nil {
		t.Fatal("unsafe permissions accepted")
	}
}
func TestConcurrentPersistence(t *testing.T) {
	e := New()
	if err := e.Open(filepath.Join(t.TempDir(), "state"), "g"); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for j := 0; j < 4; j++ {
		wg.Go(func() {
			for i := 0; i < 10; i++ {
				_, tt := e.Pick("example.com", 0, candidates())
				tt.Response(time.Millisecond)
				if err := e.Save(); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	e.Close()
}

func TestGlobalFreezeRecoversAllBuckets(t *testing.T) {
	e, now := clockEngine()
	for bucket := 0; bucket < 2; bucket++ {
		for i := 0; i < 3; i++ {
			_, tt := e.Pick(fmt.Sprintf("bad%d.com", i), bucket, []Candidate{{ID: fmt.Sprint(i)}})
			tt.Failure()
		}
	}
	for b, v := range e.frozen {
		if !v {
			t.Fatal("global failure did not freeze", b)
		}
	}
	*now = now.Add(11 * time.Second)
	for window := 0; window < 2; window++ {
		for bucket := 0; bucket < 4; bucket++ {
			for i := 0; i < 2; i++ {
				_, tt := e.Pick(fmt.Sprintf("good%d.org", i), bucket, []Candidate{{ID: fmt.Sprint(i)}})
				tt.Response(time.Millisecond)
			}
		}
		*now = now.Add(10 * time.Second)
	}
	for b, v := range e.frozen {
		if v {
			t.Fatal("global bucket stuck frozen", b)
		}
	}
	for _, name := range bucketNames {
		if got := e.Stats()["frozen_ms_"+name]; got != 21000 {
			t.Fatalf("%s freeze duration = %d ms", name, got)
		}
	}
}
func TestPinnedBypassesSiteCooling(t *testing.T) {
	e, now := clockEngine()
	cs := candidates()
	_, tt := e.Pick("example.com", 0, cs)
	tt.Response(time.Millisecond)
	for i := 0; i < 2; i++ {
		_, tt = e.Pick("example.com", 0, cs[:1])
		tt.Failure()
		*now = now.Add(11 * time.Second)
	}
	if idx, _ := e.Pick("example.com", 0, cs); idx != 1 {
		t.Fatal("failed site member was not avoided", idx)
	}
	cs[0].Pinned = true
	if idx, _ := e.Pick("example.com", 0, cs[:1]); idx != 0 {
		t.Fatal("explicit pin was not respected", idx)
	}
}
func TestPendingFailureDoesNotCrossBuckets(t *testing.T) {
	e, now := clockEngine()
	for b := 0; b < 2; b++ {
		_, tt := e.Pick(fmt.Sprintf("site%d.com", b), b, []Candidate{{ID: "a"}})
		tt.Failure()
	}
	*now = now.Add(11 * time.Second)
	e.Pick("", 0, candidates())
	for _, n := range e.nodes {
		for _, p := range n.Failure {
			if p != 0 {
				t.Fatal("cross-bucket failures polluted score")
			}
		}
	}
}

func TestRecoveryTrialHasSingleReservation(t *testing.T) {
	e, now := clockEngine()
	cs := candidates()[:1]
	_, first := e.Pick("example.com", 0, cs)
	first.Response(time.Millisecond)
	s := e.sites[first.site]
	r := s.Nodes[first.node]
	r.Fails[0] = 2
	r.FailureAt[0] = now.Add(-61 * time.Second)
	if idx, trial := e.Pick("example.com", 0, cs); idx != 0 {
		t.Fatal("no recovery trial")
	} else {
		if idx, _ := e.Pick("example.com", 0, cs); idx != -1 {
			t.Fatal("parallel recovery trial admitted")
		}
		trial.Response(time.Millisecond)
	}
	if idx, _ := e.Pick("example.com", 0, cs); idx != 0 {
		t.Fatal("successful recovery did not clear cooling")
	}
}

func BenchmarkResponse(b *testing.B) {
	e := New()
	cs := candidates()
	b.ReportAllocs()
	for b.Loop() {
		_, tt := e.Pick("example.com", 0, cs)
		tt.Response(100 * time.Millisecond)
	}
}
func BenchmarkPick(b *testing.B) {
	for _, count := range []int{1, 12, 100} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			e := New()
			cs := make([]Candidate, count)
			for i := range cs {
				cs[i] = Candidate{ID: fmt.Sprint(i), Index: i, Priority: 1}
			}
			e.Pick("example.com", 0, cs)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				e.Pick("example.com", 0, cs)
			}
		})
	}
}

func TestRetransPenaltyBeforePriority(t *testing.T) {
	e, now := clockEngine()
	_, tk := e.Pick("", 0, candidates()[:1])
	tk.Retrans(.01)
	if got := e.score(tk.node, 0, nil, *now, 300, .5); got != 75 {
		t.Fatalf("score %v", got)
	}
	if got := e.score(tk.node, 1, nil, *now, 300, 1); got != 300 {
		t.Fatalf("cross-family penalty %v", got)
	}
}

func TestRecoveryAcrossDistinctWindows(t *testing.T) {
	e, now := clockEngine()
	e.freeze(0)
	for _, c := range candidates() {
		_, ticket := e.Pick("same.example", 0, []Candidate{c})
		ticket.Response(time.Millisecond)
		*now = now.Add(10 * time.Second)
	}
	if e.frozen[0] {
		t.Fatal("two nodes across consecutive windows should recover")
	}
}

func TestLookupCollisionAndNetworkIsolation(t *testing.T) {
	e, _ := clockEngine()
	// Fill more hosts than all sets combined. A repeated lookup must
	// resolve the full host identity, never a displaced slot's identity.
	for range 2 {
		for i := range len(e.lookup)*len(lookupSet{}.entries) + 1 {
			name := fmt.Sprintf("site%d.example", i)
			for b := range 4 {
				site, speed, _ := e.siteIDs(name, b)
				if site != e.hash("site", name) {
					t.Fatalf("incorrect site for %s", name)
				}
				want := ""
				if b < 2 {
					want = e.hash(bucketNames[b], name)
				}
				if speed != want {
					t.Fatalf("incorrect speed key for %s bucket %d", name, b)
				}
			}
		}
	}
	siteA, speedA, _ := e.siteIDs("www.youtube.com", 0)
	siteB, speedB, _ := e.siteIDs("media.googlevideo.com", 0)
	if siteA != siteB || speedA == speedB {
		t.Fatal("registration and service identities were conflated")
	}
}

func TestLookupScratchAndBucketCounters(t *testing.T) {
	e, _ := clockEngine()
	const host = "private.example.org"
	for b, suffix := range []string{"tcp4", "tcp6", "udp4", "udp6"} {
		for range b + 1 {
			_, tk := e.Pick(host, b, candidates())
			tk.Response(time.Millisecond)
			tk.Missing("mib_short")
			tk.Missing("retrans_short")
		}
		stats := e.Stats()
		if stats["selections_"+suffix] != uint64(b+1) || stats["response_samples_"+suffix] != uint64(b+1) {
			t.Fatalf("wrong network counters: %v", stats)
		}
		if bytes.Contains(e.lookupInput[:], []byte(host)) {
			t.Fatal("raw host retained in MAC input")
		}
	}
	stats := e.Stats()
	if stats["missing_mib_short"] != 10 || stats["missing_retrans_short"] != 10 {
		t.Fatalf("wrong short-flow counters: %v", stats)
	}
	oversize := string(bytes.Repeat([]byte("a."), 256)) + host
	if site, speed, _ := e.siteIDs(oversize, 0); site != "" || speed != "" {
		t.Fatal("oversized host was truncated into a valid identity")
	}
	if site, _, _ := e.siteIDs(host, 0); site != e.hash("site", "example.org") {
		t.Fatal("long input corrupted subsequent lookups")
	}
}

func TestPickBufferReuse(t *testing.T) {
	e, _ := clockEngine()
	choices := candidates()
	_, first := e.Pick("example.org", 0, choices)
	id := first.node
	choices[0].ID = ""
	idx, next := e.Pick("example.org", 0, choices)
	if idx != 1 || next.node == id {
		t.Fatal("stale candidate was admitted")
	}
	first.Response(time.Millisecond)
	if first.node != id || e.nodes[id].Real[0].Count != 1 {
		t.Fatal("delayed feedback lost its original identity")
	}
	if idx, tk := e.Pick("example.org", 0, choices[:1]); idx != -1 || tk != nil {
		t.Fatal("invalid candidate retained a previous ID")
	}
}

func outageBurst(e *Engine, bucket int) {
	for i := 0; i < 4; i++ {
		_, ticket := e.Pick(fmt.Sprintf("bad%d.org", i), bucket, []Candidate{{ID: fmt.Sprint(max(0, i-1))}})
		ticket.Failure()
	}
}

func TestOutageRequiresConcurrentEvidence(t *testing.T) {
	e, now := clockEngine()
	outageBurst(e, 0)
	*now = now.Add(11 * time.Second)
	outageBurst(e, 1)
	if got := e.Stats()["frozen_ms_tcp4"]; got != 11000 {
		t.Fatalf("active freeze duration = %d ms", got)
	}
	if e.frozen != [4]bool{true, true, false, false} {
		t.Fatalf("stale failures froze unrelated networks: %v", e.frozen)
	}
}

func TestOutageAfterPartialRecovery(t *testing.T) {
	e, now := clockEngine()
	outageBurst(e, 0)
	outageBurst(e, 1)
	// UDPv6 has no traffic during recovery.
	for i := 0; i < 2; i++ {
		*now = now.Add(11 * time.Second)
		for b := 0; b < 3; b++ {
			_, ticket := e.Pick(fmt.Sprintf("good%d.org", i), b, []Candidate{{ID: fmt.Sprint(i)}})
			ticket.Response(time.Millisecond)
		}
	}
	if e.frozen != [4]bool{false, false, false, true} {
		t.Fatalf("unexpected recovery: %v", e.frozen)
	}
	*now = now.Add(11 * time.Second)
	outageBurst(e, 0)
	if e.frozen[2] {
		t.Fatal("idle UDPv6 counted as a new outage")
	}
	outageBurst(e, 1)
	if !e.frozen[2] {
		t.Fatal("second outage did not protect UDPv4")
	}
}

func TestFreezeDiscardsPendingBeforeFastRecovery(t *testing.T) {
	e, now := clockEngine()
	*now = now.Add(9 * time.Second)
	outageBurst(e, 0)
	for i := 0; i < 2; i++ {
		_, ticket := e.Pick(fmt.Sprintf("good%d.org", i), 0, []Candidate{{ID: fmt.Sprint(i)}})
		ticket.Response(time.Millisecond)
		*now = now.Add(time.Second)
	}
	if e.frozen[0] {
		t.Fatal("expected two-window recovery")
	}
	*now = now.Add(10 * time.Second)
	e.settle(*now)
	for _, n := range e.nodes {
		if n.Failure[0] != 0 {
			t.Fatal("pending failures survived freeze and recovery")
		}
	}
}
