package control

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/daeuniverse/dae/component/outbound/smart"
)

type smartTestSink struct {
	transfers                     int
	elapsed                       time.Duration
	responses, failures, silences int
	delay                         time.Duration
}

func (s *smartTestSink) Transfer(d time.Duration) { s.transfers++; s.elapsed = d }
func (s *smartTestSink) Response(d time.Duration) { s.responses++; s.delay = d }
func (s *smartTestSink) Failure()                 { s.failures++ }
func (s *smartTestSink) Missing(string)           {}
func (s *smartTestSink) Silent()                  { s.silences++ }
func testSmartFlow() (*smartFlow, *smartTestSink) {
	sink := &smartTestSink{}
	return &smartFlow{ctx: context.Background(), ticket: sink}, sink
}
func TestSmartUDPResponseRacesWriteReturn(t *testing.T) {
	f, s := testSmartFlow()
	at := time.Now()
	f.response(at.Add(8 * time.Millisecond))
	f.response(at.Add(9 * time.Millisecond))
	if s.responses != 0 {
		t.Fatal("unconfirmed write learned")
	}
	f.sentAt(at)
	f.response(at.Add(time.Second))
	if s.responses != 1 || s.delay != 8*time.Millisecond {
		t.Fatalf("response=%d delay=%s", s.responses, s.delay)
	}
	f.close()
}
func TestSmartTCPLatencyIncludesDial(t *testing.T) {
	f, s := testSmartFlow()
	at := time.Now()
	f.start = at
	f.sentAt(at.Add(20 * time.Millisecond))
	f.response(at.Add(45 * time.Millisecond))
	if s.delay != 45*time.Millisecond {
		t.Fatal(s.delay)
	}
	f.close()
}
func TestSmartServerFirstAndCancellation(t *testing.T) {
	f, s := testSmartFlow()
	at := time.Now()
	f.start = at
	f.response(at.Add(time.Millisecond))
	f.sentAt(at)
	if s.responses != 1 || !f.deadline.IsZero() {
		t.Fatal("server-first must sample once without silence timer")
	}
	g, other := testSmartFlow()
	ctx, cancel := context.WithCancel(context.Background())
	g.ctx = ctx
	g.sentAt(at)
	cancel()
	g.failed()
	if other.failures != 0 {
		t.Fatal("cancellation polluted history")
	}
	g.close()
}
func TestSmartSilenceAndLateResponse(t *testing.T) {
	f, s := testSmartFlow()
	at := time.Now()
	f.sentAt(at)
	smartSilenceDeadlines.expire(at.Add(4 * time.Second))
	if s.silences != 1 || f.closed {
		t.Fatal("silence must leave flow open")
	}
	f.response(at.Add(5 * time.Second))
	f.failed()
	if s.responses != 1 || s.failures != 0 {
		t.Fatal("late reply not admitted")
	}
	f.close()
}
func TestSmartConcurrentCloseAndResponse(t *testing.T) {
	f, _ := testSmartFlow()
	at := time.Now()
	f.sentAt(at)
	var wg sync.WaitGroup
	for range 100 {
		wg.Go(func() { f.response(at.Add(time.Millisecond)); f.close() })
	}
	wg.Wait()
	smartSilenceDeadlines.mu.Lock()
	defer smartSilenceDeadlines.mu.Unlock()
	if !f.deadline.IsZero() || f.prev != nil || f.next != nil {
		t.Fatal("closed observer retained in timer queue")
	}
}

func TestSmartDeadlineOrderAndCancellation(t *testing.T) {
	var q smartDeadlineQueue
	first, a := testSmartFlow()
	second, b := testSmartFlow()
	middle, c := testSmartFlow()
	last, d := testSmartFlow()
	q.add(first)
	q.mu.Lock()
	timer := q.timer
	q.mu.Unlock()
	q.add(second)
	q.add(middle)
	q.add(last)
	q.remove(middle)
	q.remove(first)
	q.remove(first)
	q.mu.Lock()
	ok := timer == q.timer && q.head == second && q.tail == last && second.next == last && last.prev == second
	until := second.deadline
	last.deadline = until.Add(time.Second)
	q.mu.Unlock()
	if !ok {
		t.Fatal("head or middle cancellation broke the queue or replaced its timer")
	}
	q.expire(until.Add(-time.Nanosecond))
	if b.silences != 0 || d.silences != 0 {
		t.Fatal("cancelled head caused early silence")
	}
	q.expire(until)
	q.remove(last)
	q.expire(until.Add(2 * time.Second))
	if a.silences != 0 || b.silences != 1 || c.silences != 0 || d.silences != 0 {
		t.Fatal("unexpected silence or duplicate deadline")
	}
	q.mu.Lock()
	if q.head != nil || q.tail != nil || q.armed {
		q.mu.Unlock()
		t.Fatal("empty deadline queue still armed")
	}
	retained := q.timer
	q.mu.Unlock()
	if retained == nil {
		t.Fatal("deadline timer not retained for reuse")
	}
	next, _ := testSmartFlow()
	q.add(next)
	q.mu.Lock()
	reused := q.timer == retained && q.armed
	q.mu.Unlock()
	if !reused {
		t.Fatal("deadline timer was not reused")
	}
	q.remove(next)
	q.expire(next.deadline.Add(time.Second))
	q.mu.Lock()
	armed := q.armed
	q.mu.Unlock()
	if armed {
		t.Fatal("reused deadline timer stayed armed")
	}
}

func TestSmartDeadlineConcurrentExpiry(t *testing.T) {
	var wg sync.WaitGroup
	for range 256 {
		f, sink := testSmartFlow()
		now := time.Now()
		f.sentAt(now)
		wg.Go(func() {
			f.response(now.Add(time.Millisecond))
			f.close()
			f.mu.Lock()
			defer f.mu.Unlock()
			if sink.responses != 1 || sink.silences > 1 || sink.failures != 0 {
				t.Errorf("invalid concurrent feedback: %+v", sink)
			}
		})
	}
	wg.Go(func() { smartSilenceDeadlines.expire(time.Now().Add(4 * time.Second)) })
	wg.Wait()
}

type smartWriteErrorConn struct {
	writes int
	closes int
}

func (c *smartWriteErrorConn) Read([]byte) (int, error) { return 0, io.EOF }
func (c *smartWriteErrorConn) Write(b []byte) (int, error) {
	c.writes++
	return len(b) / 2, io.ErrUnexpectedEOF
}
func (c *smartWriteErrorConn) Close() error                   { c.closes++; return nil }
func (*smartWriteErrorConn) SetDeadline(time.Time) error      { return nil }
func (*smartWriteErrorConn) SetReadDeadline(time.Time) error  { return nil }
func (*smartWriteErrorConn) SetWriteDeadline(time.Time) error { return nil }
func TestSmartTCPPartialWriteNeverReplayed(t *testing.T) {
	f, _ := testSmartFlow()
	raw := &smartWriteErrorConn{}
	conn := &smartTCPConn{Conn: raw, observation: f}
	n, err := conn.Write([]byte("request"))
	if n != 3 || err != io.ErrUnexpectedEOF || raw.writes != 1 {
		t.Fatal(n, err, raw.writes)
	}
	conn.Close()
	conn.Close()
	if raw.closes != 1 {
		t.Fatal("connection closed twice")
	}
}

func TestSmartSharedUDPEndpointSkipsAmbiguousResponse(t *testing.T) {
	f, s := testSmartFlow()
	at := time.Now()
	f.sentAt(at)
	f.invalidate()
	f.response(at.Add(time.Millisecond))
	if s.responses != 0 {
		t.Fatal("ambiguous endpoint learned latency")
	}
}

func TestSmartMonotonicClockDifference(t *testing.T) {
	base := time.Now()
	if got := smartMonotonicNanos(base.Add(time.Second)) - smartMonotonicNanos(base); got != int64(time.Second) {
		t.Fatalf("monotonic difference = %v", time.Duration(got))
	}
	if smartMonotonicNanos(time.Time{}) != 0 {
		t.Fatal("zero sentinel was not preserved")
	}
	w := time.Unix(1800000000, 0)
	if got := smartMonotonicNanos(w) - smartMonotonicNanos(w.Add(500*time.Millisecond)); got != -int64(500*time.Millisecond) {
		t.Fatalf("wall fallback difference = %v", time.Duration(got))
	}
}

func TestSmartFirstMiBTiming(t *testing.T) {
	f, s := testSmartFlow()
	now := time.Now()
	f.start = now.Add(-time.Second)
	c := &smartTCPConn{observation: f}
	c.download(now, now, 1024)
	c.download(now, now.Add(500*time.Millisecond), (1<<20)-1025)
	if s.transfers != 0 {
		t.Fatal("short response counted")
	}
	c.download(now.Add(501*time.Millisecond), now.Add(time.Second), 5)
	c.download(now.Add(time.Second), now.Add(2*time.Second), 1<<20)
	c.finish()
	if s.responses != 1 || s.transfers != 1 || s.elapsed != time.Second {
		t.Fatalf("bad timing: %+v", s)
	}
}
func TestSmartFirstMiBBackpressure(t *testing.T) {
	f, s := testSmartFlow()
	now := time.Now()
	f.start = now.Add(-time.Second)
	c := &smartTCPConn{observation: f}
	c.download(now, now, 1024)
	c.download(now.Add(time.Second), now.Add(time.Second), 1<<20)
	c.finish()
	if s.transfers != 0 {
		t.Fatal("counted downstream stall")
	}
}

func TestSmartFirstMiBConcurrent(t *testing.T) {
	f, s := testSmartFlow()
	now := time.Now()
	f.start = now.Add(-time.Second)
	c := &smartTCPConn{observation: f}
	c.download(now, now, 1024)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 64 {
				c.download(now, now.Add(time.Second), 4096)
			}
		})
	}
	wg.Wait()
	c.finish()
	if s.responses != 1 || s.transfers != 1 || s.elapsed != time.Second {
		t.Fatalf("concurrent download feedback: %+v", s)
	}
}

func TestSmartDownloadStopsAfterClose(t *testing.T) {
	f, s := testSmartFlow()
	now := time.Now()
	f.start = now
	c := &smartTCPConn{observation: f}
	c.download(now, now, 1024)
	f.close()
	c.download(now, now.Add(time.Second), 1<<20)
	c.finish()
	if s.responses != 1 || s.transfers != 0 {
		t.Fatalf("closed flow learned transfer: %+v", s)
	}
}

func TestSmartFinishWithoutObservation(t *testing.T) {
	c := &smartTCPConn{Conn: &smartWriteErrorConn{}}
	c.finish()
	c.finish()
}

var allocUdpEndpointSink struct {
	endpoint *UdpEndpoint
	flow     *smartFlow
}

func TestSmartUdpEndpointSingleAllocation(t *testing.T) {
	ticket := &smart.Ticket{}
	allocs := testing.AllocsPerRun(100, func() {
		ue, flow := allocUdpEndpoint(context.Background(), ticket)
		allocUdpEndpointSink.endpoint, allocUdpEndpointSink.flow = ue, flow
	})
	if allocs != 1 {
		t.Fatalf("Smart UDP endpoint allocation count = %v, want 1", allocs)
	}
}
