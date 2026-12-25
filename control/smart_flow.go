/*
 * SPDX-License-Identifier: AGPL-3.0-only
 */
package control

import (
	"context"
	stderrors "errors"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	commonerrors "github.com/daeuniverse/dae/common/errors"
	"github.com/daeuniverse/dae/component/outbound/smart"
	"github.com/daeuniverse/outbound/netproxy"
)

func smartPeerError(err error) bool {
	return err != nil && !commonerrors.IsCanceledOrClosed(err) && !isLocalResourceError(err) &&
		!commonerrors.IsNetworkUnreachable(err) && !commonerrors.IsAddressNotSuitable(err)
}

// smartFlow observes one logical connection. Only actual successful writes arm
// silence detection. A reply racing the write return is held until confirmation.
type smartFlow struct {
	// finished is set once the first response, close, failure or invalidation
	// ends observation, letting hot read/write paths skip the mutex and clock.
	// sentOnce skips repeated write timestamping until the first response.
	finished              atomic.Bool
	sentOnce              atomic.Bool
	closedFlow            atomic.Bool
	mu                    sync.Mutex
	ticket                smartObservationSink
	ctx                   context.Context
	start                 time.Time
	writeStart            time.Time
	sent, replied, closed bool
	pending               time.Time
	// Protected exclusively by smartDeadlineQueue.mu.
	deadline   time.Time
	prev, next *smartFlow
}

func (s *smartFlow) init(ctx context.Context, t smartObservationSink, start time.Time) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.ctx = ctx
	s.ticket = t
	s.start = start
}

// smartUdpEndpoint packs a Smart UDP endpoint and its observer into one heap
// allocation without growing UdpEndpoint itself. Non-Smart endpoints do not
// pay for the embedded flow.
type smartUdpEndpoint struct {
	endpoint UdpEndpoint
	flow     smartFlow
}

func allocUdpEndpoint(ctx context.Context, t smartObservationSink) (*UdpEndpoint, *smartFlow) {
	if t == nil {
		return &UdpEndpoint{}, nil
	}
	combined := &smartUdpEndpoint{}
	combined.flow.init(ctx, t, time.Time{})
	return &combined.endpoint, &combined.flow
}

// suppressedSmartTicket records missing samples for feedback that cannot be
// attributed to a bucket, while suppressing Response/Failure/Silence/Transfer
// samples that would otherwise pollute the wrong bucket.
type suppressedSmartTicket struct {
	ticket *smart.Ticket
}

func (s suppressedSmartTicket) Transfer(time.Duration) {}
func (s suppressedSmartTicket) Response(time.Duration) {}
func (s suppressedSmartTicket) Failure()               {}
func (s suppressedSmartTicket) Silent()                {}
func (s suppressedSmartTicket) Missing(reason string) {
	if s.ticket != nil {
		s.ticket.Missing(reason)
	}
}

// beginWrite publishes the start of a first datagram write before the
// transport call. Replies delivered before this point (for example a queued
// datagram drained synchronously during receiver registration) cannot belong
// to the write and are discarded.
func (s *smartFlow) beginWrite(at time.Time) {
	if s == nil || s.finished.Load() || s.sentOnce.Load() {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.sent || s.replied {
		return
	}
	s.pending = time.Time{}
	s.writeStart = at
}

func (s *smartFlow) sentAt(at time.Time) {
	if s == nil || s.finished.Load() || s.sentOnce.Load() {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.sent || s.replied {
		return
	}
	s.sent = true
	s.sentOnce.Store(true)
	if s.start.IsZero() {
		s.start = at
	}
	pending := s.pending
	s.pending = time.Time{}
	s.writeStart = time.Time{}
	if !pending.IsZero() && !pending.Before(s.start) {
		s.respondLocked(pending)
		return
	}
	smartSilenceDeadlines.add(s)
}

func (s *smartFlow) stopSilenceLocked() {
	if s.sent && !s.replied && !s.closed {
		smartSilenceDeadlines.remove(s)
	}
}
func (s *smartFlow) response(at time.Time) {
	if s == nil || s.finished.Load() {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.replied {
		return
	}
	if !s.sent && s.start.IsZero() {
		// Replies that predate the active write attempt cannot confirm it.
		if !s.writeStart.IsZero() && at.Before(s.writeStart) {
			return
		}
		if s.pending.IsZero() || at.Before(s.pending) {
			s.pending = at
		}
		return
	}
	// A reply timestamped before the active send cannot confirm it even when
	// the observer call itself is delayed until after sentAt. Replies captured
	// while the write is in flight still carry a timestamp >= start.
	if !s.start.IsZero() && at.Before(s.start) {
		return
	}
	s.respondLocked(at)
}
func (s *smartFlow) respondLocked(at time.Time) {
	s.stopSilenceLocked()
	s.replied = true
	s.finished.Store(true)
	elapsed := at.Sub(s.start)
	if elapsed <= 0 {
		elapsed = time.Nanosecond
	}
	s.ticket.Response(elapsed)
}
func (s *smartFlow) close() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closeLocked()
}

// Expose only Conn. Linux splice observes its own reads and writes explicitly.
// Kernel offload is tried before this wrapper is installed.
type smartTCPConn struct {
	transferDone  atomic.Bool
	firstByteNano atomic.Int64
	lastReadNano  atomic.Int64
	downloaded    atomic.Int64

	// Embed the flow so a Smart TCP connection allocates one object instead
	// of separate conn and flow allocations. observation points at flow and
	// tests may still provide their own flow pointer.
	flow smartFlow
	netproxy.Conn
	observation *smartFlow
	// Platform retransmission sampler state. Keeping counters inline avoids a
	// closure allocation for every Smart TCP connection.
	retransConn     *net.TCPConn
	retransTicket   *smart.Ticket
	retransStart    uint32
	retransSegments uint32
	retransReady    bool
	finishRetrans   func() // test hook
	closeOnce       sync.Once
	finishOnce      sync.Once
}

func (c *smartTCPConn) Read(b []byte) (int, error) {
	if c.transferDone.Load() {
		return c.Conn.Read(b)
	}
	// The first read has no previous read timestamp, so it does not need a
	// second clock sample before the socket read.
	var before time.Time
	if c.firstByteNano.Load() != 0 {
		before = time.Now()
	}
	n, err := c.Conn.Read(b)
	if n > 0 {
		c.download(before, time.Now(), n)
	}
	if err != nil {
		c.observation.failedRead(err)
	}
	return n, err
}

// smartClockEpoch pins first-byte and backpressure timestamps to Go's
// monotonic clock readings. Subtracting two time.Time values that both carry
// a monotonic reading is immune to wall-clock jumps; zero remains the unset
// sentinel used by the atomic fields.
var smartClockEpoch = time.Now()

func smartMonotonicNanos(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return int64(t.Sub(smartClockEpoch))
}

// Time spent between Read calls is downstream work, not upstream delay.
// A long pause means the client's own receive window may be the bottleneck.
// Only the first response needs the flow mutex; the remaining first-MiB
// bookkeeping uses atomics so large transfers do not lock on every Read.
func (c *smartTCPConn) download(before, after time.Time, n int) {
	if c.transferDone.Load() {
		return
	}
	s := c.observation
	if s == nil {
		return
	}
	afterNano := smartMonotonicNanos(after)
	if c.firstByteNano.Load() == 0 {
		s.mu.Lock()
		if s.closed || c.transferDone.Load() {
			s.mu.Unlock()
			return
		}
		if !s.replied {
			s.respondLocked(after)
		}
		c.firstByteNano.CompareAndSwap(0, afterNano)
		s.mu.Unlock()
	}
	if s.closedFlow.Load() || c.transferDone.Load() {
		return
	}
	beforeNano := smartMonotonicNanos(before)
	if last := c.lastReadNano.Load(); last != 0 && beforeNano-last > int64(250*time.Millisecond) {
		if c.transferDone.CompareAndSwap(false, true) {
			s.ticket.Missing("mib_backpressure")
		}
		return
	}
	c.lastReadNano.Store(afterNano)
	if c.downloaded.Add(int64(n)) >= 1<<20 {
		if c.transferDone.CompareAndSwap(false, true) {
			if elapsed := afterNano - c.firstByteNano.Load(); elapsed > 0 {
				s.ticket.Transfer(time.Duration(elapsed))
			} else {
				s.ticket.Missing("mib_resolution")
			}
		}
	}
}

func (c *smartTCPConn) Write(b []byte) (int, error) {
	obs := c.observation
	if obs == nil || obs.finished.Load() {
		return c.Conn.Write(b)
	}
	firstSend := !obs.sentOnce.Load()
	var at time.Time
	if firstSend {
		at = time.Now()
	}
	n, err := c.Conn.Write(b)
	if n > 0 && firstSend {
		obs.sentAt(at)
	}
	if err != nil {
		obs.failedWrite(err)
	} else if n < len(b) {
		obs.failedWrite(io.ErrShortWrite)
	}
	return n, err
}
func (c *smartTCPConn) finish() {
	c.finishOnce.Do(func() {
		observation := c.observation
		observation.close()
		if !c.transferDone.Swap(true) && observation != nil {
			observation.ticket.Missing("mib_short")
		}
		if c.finishRetrans != nil {
			c.finishRetrans()
		} else {
			c.finishRetransSampling()
		}
	})
}
func (c *smartTCPConn) Close() error {
	c.finish()
	var err error
	c.closeOnce.Do(func() { err = c.Conn.Close() })
	return err
}
func (r *proxyDialResult) observeTCP(ctx context.Context, conn netproxy.Conn) netproxy.Conn {
	sink := r.smartObservationSink()
	if sink == nil {
		return conn
	}
	c := &smartTCPConn{Conn: conn}
	c.flow.init(ctx, sink, r.SmartStarted)
	c.observation = &c.flow
	if !r.SmartTicketUnattributed {
		c.initRetrans(conn, r.SmartTicket)
	}
	return c
}

func (s *smartFlow) failed() {
	if s == nil || s.finished.Load() {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failLocked()
}

func (s *smartFlow) closeLocked() {
	s.stopSilenceLocked()
	s.pending = time.Time{}
	s.writeStart = time.Time{}
	s.closed = true
	s.closedFlow.Store(true)
	s.finished.Store(true)
}

func (s *smartFlow) failLocked() {
	if !s.closed && !s.replied && s.ctx.Err() == nil {
		s.ticket.Failure()
		s.closeLocked()
	}
}

func isLocalRelayStopError(err error) bool {
	if err == nil {
		return false
	}
	if stderrors.Is(err, os.ErrDeadlineExceeded) ||
		stderrors.Is(err, context.DeadlineExceeded) ||
		stderrors.Is(err, context.Canceled) {
		return true
	}
	var netErr net.Error
	return stderrors.As(err, &netErr) && netErr.Timeout()
}

// failedRead attributes an upstream read error. Local relay deadlines,
// cancellation and teardown errors cancel observation without penalizing the
// node. A clean EOF is a normal close unless a request was already written and
// still has no response; in that case both the wrapped Read path and the Linux
// splice copy paths use this same rule.
func (s *smartFlow) failedRead(err error) {
	if s == nil || err == nil {
		return
	}
	if isLocalRelayStopError(err) || commonerrors.IsCanceledOrClosed(err) || s.ctx.Err() != nil {
		s.close()
		return
	}
	if !smartPeerError(err) {
		return
	}
	if !stderrors.Is(err, io.EOF) {
		s.failed()
		return
	}
	if s.finished.Load() {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.replied {
		return
	}
	if s.sent {
		s.failLocked()
	}
	if !s.closed {
		// Normal close without a request: cancel observation without penalty.
		s.closeLocked()
	}
}

// failedWrite attributes an upstream write error. Explicit peer failures,
// partial writes and short writes end observation with one Failure feedback.
// Local deadline, cancellation and close errors cancel without penalty.
func (s *smartFlow) failedWrite(err error) {
	if s == nil || err == nil || s.finished.Load() {
		return
	}
	if isLocalRelayStopError(err) || commonerrors.IsCanceledOrClosed(err) || s.ctx.Err() != nil {
		s.close()
		return
	}
	if smartPeerError(err) {
		s.failed()
	}
}

type smartObservationSink interface {
	Transfer(time.Duration)
	Response(time.Duration)
	Failure()
	Silent()
	Missing(string)
}

// Every flow has the same silence interval. Timestamping under the queue
// lock keeps deadlines ordered, so both insertion and cancellation are O(1).
// A cancelled head may cause an early wakeup, never an early observation.
// One timer is retained across idle periods and reset on the next insertion,
// avoiding a timer allocation for every short-lived burst of connections.
type smartDeadlineQueue struct {
	mu         sync.Mutex
	timer      *time.Timer
	armed      bool
	head, tail *smartFlow
}

var smartSilenceDeadlines smartDeadlineQueue

func (q *smartDeadlineQueue) add(s *smartFlow) {
	q.mu.Lock()
	defer q.mu.Unlock()
	s.deadline = time.Now().Add(3 * time.Second)
	s.prev = q.tail
	if q.tail == nil {
		q.head = s
	} else {
		q.tail.next = s
	}
	q.tail = s
	if !q.armed {
		delay := time.Until(s.deadline)
		if q.timer == nil {
			q.timer = time.AfterFunc(delay, func() { q.expire(time.Now()) })
		} else {
			q.timer.Reset(delay)
		}
		q.armed = true
	}
}

func (q *smartDeadlineQueue) remove(s *smartFlow) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !s.deadline.IsZero() {
		q.unlink(s)
	}
}

func (q *smartDeadlineQueue) unlink(s *smartFlow) {
	if s.prev == nil {
		q.head = s.next
	} else {
		s.prev.next = s.next
	}
	if s.next == nil {
		q.tail = s.prev
	} else {
		s.next.prev = s.prev
	}
	s.prev, s.next = nil, nil
	s.deadline = time.Time{}
}

func (q *smartDeadlineQueue) expire(now time.Time) {
	q.mu.Lock()
	var ready []*smartFlow
	for q.head != nil && !q.head.deadline.After(now) {
		s := q.head
		q.unlink(s)
		ready = append(ready, s)
	}
	if q.head != nil {
		q.timer.Reset(time.Until(q.head.deadline))
		q.armed = true
	} else if q.timer != nil {
		q.timer.Stop()
		q.armed = false
	}
	q.mu.Unlock()

	// Cancellation takes the flow lock first. Never hold both in reverse.
	for _, s := range ready {
		s.mu.Lock()
		if !s.closed && !s.replied && s.ctx.Err() == nil {
			s.ticket.Silent()
		}
		s.mu.Unlock()
	}
}

func (c *smartTCPConn) CloseWrite() error {
	closeWriteRelayConn(c.Conn)
	return nil
}

func (s *smartFlow) invalidate() {
	if s == nil || s.finished.Load() {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed && !s.replied {
		s.stopSilenceLocked()
		s.closed = true
		s.closedFlow.Store(true)
		s.finished.Store(true)
		s.ticket.Missing("shared_transport")
	}
}
