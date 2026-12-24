//go:build linux

// SPDX-License-Identifier: AGPL-3.0-only

package control

import (
	"errors"
	"io"
	"os"
	"testing"
)

func TestReview28KernelQueueDrainCountsPartialWritesAndAborts(t *testing.T) {
	payload := []byte("0123456789")
	reads, writes := 0, 0
	pending := func() (int, error) {
		if reads == 0 {
			return len(payload), nil
		}
		return 0, nil
	}
	read := func(buf []byte) (int, error) {
		reads++
		return copy(buf, payload), nil
	}
	write := func(buf []byte) (int, error) {
		writes++
		if writes == 1 {
			return 3, os.ErrDeadlineExceeded
		}
		return len(buf), nil
	}
	written, lost, err := drainKernelQueue(4, 1<<20, pending, read, write)
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("err=%v want deadline", err)
	}
	if written != 3 {
		t.Fatalf("written=%d want actual 3 bytes", written)
	}
	if !lost {
		t.Fatal("consumed-but-unwritten bytes were not marked unrecoverable")
	}
	if reads != 1 || writes != 1 {
		t.Fatalf("reads=%d writes=%d, must not retry consumed bytes", reads, writes)
	}
}

func TestReview28KernelQueueDrainCompletesWithoutLoss(t *testing.T) {
	payload := []byte("abcdef")
	offset := 0
	pending := func() (int, error) {
		if offset >= len(payload) {
			return 0, nil
		}
		return len(payload) - offset, nil
	}
	read := func(buf []byte) (int, error) {
		n := copy(buf, payload[offset:])
		offset += n
		return n, nil
	}
	var got []byte
	write := func(buf []byte) (int, error) {
		n := min(2, len(buf))
		got = append(got, buf[:n]...)
		return n, nil
	}
	written, lost, err := drainKernelQueue(4, 1<<20, pending, read, write)
	if err != nil || lost || written != len(payload) || string(got) != string(payload) {
		t.Fatalf("written=%d lost=%v err=%v got=%q", written, lost, err, got)
	}
}

func TestReview28KernelQueueDrainWithoutConsumptionCanFallback(t *testing.T) {
	written, lost, err := drainKernelQueue(2, 1024,
		func() (int, error) { return 0, io.ErrUnexpectedEOF },
		func([]byte) (int, error) { t.Fatal("must not read"); return 0, nil },
		func([]byte) (int, error) { t.Fatal("must not write"); return 0, nil },
	)
	if !errors.Is(err, io.ErrUnexpectedEOF) || written != 0 || lost {
		t.Fatalf("written=%d lost=%v err=%v", written, lost, err)
	}
}
