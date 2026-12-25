// SPDX-License-Identifier: LGPL-2.1-or-later

package client

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"math/rand"
	"net"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/strycks/rgw-tiering-transition/protocol"
)

// helperServer creates a Unix socket listener and accepts connections,
// reading exactly one full request frame (12-byte header + payload_len).
// It notifies received channel with the accepted conn.
func startHelperServer(t *testing.T, sockPath string) (net.Listener, chan net.Conn) {
	t.Helper()
	l, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	connChan := make(chan net.Conn, 100)
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				// Read 12-byte header
				hdr := make([]byte, 12)
				if _, err := io.ReadFull(c, hdr); err != nil {
					c.Close()
					return
				}
				payloadLen := binary.BigEndian.Uint32(hdr[8:12])
				payload := make([]byte, payloadLen)
				if _, err := io.ReadFull(c, payload); err != nil {
					c.Close()
					return
				}
				connChan <- c
			}(conn)
		}
	}()

	return l, connChan
}

func TestClientHappyPath(t *testing.T) {
	sockDir := t.TempDir()
	sockPath := filepath.Join(sockDir, "daemon.sock")

	v3Bytes, _ := hex.DecodeString("52475754018100000000003d020700000000000018d486e0e701ca4a0000000000000000000000000010000000000000002625a000000004434f4c44000000056a6f622d3100000000")

	l, connChan := startHelperServer(t, sockPath)
	defer l.Close()

	go func() {
		conn := <-connChan
		defer conn.Close()
		_, _ = conn.Write(v3Bytes)
	}()

	c := NewClient(sockPath, 2*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	k, _ := protocol.StorageKey("report", "V1")
	req := protocol.Request{
		JobID:              "job-1",
		Tenant:             "",
		BucketInstanceID:   "b.1",
		BucketName:         "bk",
		Key:                k,
		TargetStorageClass: "COLD",
	}

	resp, err := c.Transition(ctx, req)
	if err != nil {
		t.Fatalf("Transition: %v", err)
	}
	if resp.Outcome != protocol.OutcomeCompleted {
		t.Errorf("outcome = %v, want COMPLETED", resp.Outcome)
	}
	if resp.JobID != "job-1" {
		t.Errorf("job_id = %s, want job-1", resp.JobID)
	}
	if resp.StorageClass != "COLD" {
		t.Errorf("storage_class = %s, want COLD", resp.StorageClass)
	}
}

func TestClientCancelNoDeadline(t *testing.T) {
	sockDir := t.TempDir()
	sockPath := filepath.Join(sockDir, "daemon.sock")

	l, connChan := startHelperServer(t, sockPath)
	defer l.Close()

	c := NewClient(sockPath, 5*time.Second)
	ctx, cancel := context.WithCancel(context.Background())

	go func() {
		conn := <-connChan
		defer conn.Close()
		// Server receives request, then client cancels
		cancel()
		// Keep server quiet
		time.Sleep(500 * time.Millisecond)
	}()

	k, _ := protocol.StorageKey("report", "")
	req := protocol.Request{
		JobID:            "job-cancel-1",
		BucketInstanceID: "b.1",
		BucketName:       "bk",
		Key:              k,
	}

	start := time.Now()
	_, err := c.Discover(ctx, req)
	elapsed := time.Since(start)

	if elapsed > 1*time.Second {
		t.Errorf("call took too long to return after cancel: %v", elapsed)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got: %v", err)
	}
}

func TestClientCancelWithLongDeadline(t *testing.T) {
	sockDir := t.TempDir()
	sockPath := filepath.Join(sockDir, "daemon.sock")

	l, connChan := startHelperServer(t, sockPath)
	defer l.Close()

	c := NewClient(sockPath, 5*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Minute)

	go func() {
		conn := <-connChan
		defer conn.Close()
		cancel()
		time.Sleep(500 * time.Millisecond)
	}()

	k, _ := protocol.StorageKey("report", "")
	req := protocol.Request{
		JobID:            "job-cancel-2",
		BucketInstanceID: "b.1",
		BucketName:       "bk",
		Key:              k,
	}

	start := time.Now()
	_, err := c.Discover(ctx, req)
	elapsed := time.Since(start)

	if elapsed > 1*time.Second {
		t.Errorf("call took too long to return after cancel: %v", elapsed)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got: %v", err)
	}
}

func TestClientContextTimeout(t *testing.T) {
	sockDir := t.TempDir()
	sockPath := filepath.Join(sockDir, "daemon.sock")

	l, connChan := startHelperServer(t, sockPath)
	defer l.Close()

	go func() {
		conn := <-connChan
		defer conn.Close()
		// Sleep longer than context deadline
		time.Sleep(500 * time.Millisecond)
	}()

	c := NewClient(sockPath, 2*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	k, _ := protocol.StorageKey("report", "")
	req := protocol.Request{
		JobID:            "job-1",
		BucketInstanceID: "b.1",
		BucketName:       "bk",
		Key:              k,
	}

	_, err := c.Discover(ctx, req)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected errors.Is(err, context.DeadlineExceeded), got: %v", err)
	}
}

func TestClientPreCanceledContext(t *testing.T) {
	sockDir := t.TempDir()
	sockPath := filepath.Join(sockDir, "daemon.sock")

	l, _ := startHelperServer(t, sockPath)
	defer l.Close()

	c := NewClient(sockPath, 2*time.Second)
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // canceled before calling

	k, _ := protocol.StorageKey("report", "")
	req := protocol.Request{
		JobID:            "job-pre-canceled",
		BucketInstanceID: "b.1",
		BucketName:       "bk",
		Key:              k,
	}

	_, err := c.Discover(ctx, req)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected errors.Is(err, context.Canceled), got: %v", err)
	}
}

func TestClientResponseVsCancelRace(t *testing.T) {
	sockDir := t.TempDir()
	sockPath := filepath.Join(sockDir, "daemon.sock")

	l, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer l.Close()

	// Golden V3 response (COMPLETED)
	v3Bytes, _ := hex.DecodeString("52475754018100000000003d020700000000000018d486e0e701ca4a0000000000000000000000000010000000000000002625a000000004434f4c44000000056a6f622d3100000000")

	// Server goroutine answering immediately
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				buf := make([]byte, 1024)
				_, _ = c.Read(buf)
				_, _ = c.Write(v3Bytes)
			}(conn)
		}
	}()

	c := NewClient(sockPath, 1*time.Second)
	k, _ := protocol.StorageKey("report", "V1")
	req := protocol.Request{
		JobID:              "job-1",
		BucketInstanceID:   "b.1",
		BucketName:         "bk",
		Key:                k,
		TargetStorageClass: "COLD",
	}

	const iterations = 200
	for i := 0; i < iterations; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		// Cancel at random timing: either immediate, small delay, or slightly after
		delay := time.Duration(rand.Intn(2000)) * time.Microsecond
		go func() {
			if delay > 0 {
				time.Sleep(delay)
			}
			cancel()
		}()

		resp, err := c.Transition(ctx, req)
		if err == nil {
			if resp.JobID != "job-1" {
				t.Fatalf("iteration %d: job_id mismatch: %s", i, resp.JobID)
			}
		} else {
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("iteration %d: unexpected error: %v", i, err)
			}
		}
	}
}

func TestClientHookNoLeak(t *testing.T) {
	sockDir := t.TempDir()
	sockPath := filepath.Join(sockDir, "daemon.sock")

	l, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer l.Close()

	v3Bytes, _ := hex.DecodeString("52475754018100000000003d020700000000000018d486e0e701ca4a0000000000000000000000000010000000000000002625a000000004434f4c44000000056a6f622d3100000000")

	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				buf := make([]byte, 1024)
				_, _ = c.Read(buf)
				_, _ = c.Write(v3Bytes)
			}(conn)
		}
	}()

	c := NewClient(sockPath, 1*time.Second)
	k, _ := protocol.StorageKey("report", "V1")
	req := protocol.Request{
		JobID:              "job-1",
		BucketInstanceID:   "b.1",
		BucketName:         "bk",
		Key:                k,
		TargetStorageClass: "COLD",
	}

	runtime.GC()
	baselineGoroutines := runtime.NumGoroutine()

	const iterations = 200
	for i := 0; i < iterations; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		_, _ = c.Transition(ctx, req)
		cancel()
	}

	time.Sleep(50 * time.Millisecond)
	runtime.GC()
	currentGoroutines := runtime.NumGoroutine()

	if currentGoroutines > baselineGoroutines+5 {
		t.Errorf("possible goroutine leak: baseline=%d, current=%d", baselineGoroutines, currentGoroutines)
	}
}
