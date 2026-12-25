// SPDX-License-Identifier: LGPL-2.1-or-later

// Package client provides the Go client for communicating with rgw-tier-transitiond
// over a local Unix domain stream socket.
//
// Responsibilities:
// - Manages short-lived connection lifecycles: dial, deadline enforcement, write, read, close.
// - Returns transport errors directly without fabricating daemon outcome codes.
// - Verifies matching job_id on successful response frames.
//
// What it does NOT do: Does not implement retry/backoff policies; retries belong in Worker/CLI logic.
package client

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"time"

	"github.com/strycks/rgw-tiering-transition/protocol"
)

// DefaultDialTimeout is the default duration to wait for connection establishment.
const DefaultDialTimeout = 5 * time.Second

// Client manages communication with the rgw-tier-transitiond daemon.
// Canceling the context interrupts in-flight network I/O immediately by expiring
// connection deadlines. Note that client-side cancellation does NOT abort an in-flight
// native transition inside the daemon; the operation outcome becomes unknown to the caller,
// requiring subsequent revalidation or retry.
type Client struct {
	SocketPath  string
	DialTimeout time.Duration
}

// NewClient creates a Client targeting the given Unix socket path.
func NewClient(socketPath string, dialTimeout time.Duration) *Client {
	if dialTimeout <= 0 {
		dialTimeout = DefaultDialTimeout
	}
	return &Client{
		SocketPath:  socketPath,
		DialTimeout: dialTimeout,
	}
}

// Discover sends a DISCOVER request and reads the response snapshot.
func (c *Client) Discover(ctx context.Context, req protocol.Request) (protocol.Response, error) {
	return c.do(ctx, protocol.OpDiscover, req)
}

// Transition sends a TRANSITION request and reads the resulting outcome.
func (c *Client) Transition(ctx context.Context, req protocol.Request) (protocol.Response, error) {
	return c.do(ctx, protocol.OpTransition, req)
}

func wrapCtxErr(ctx context.Context, op string, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return fmt.Errorf("%s: %w: %w", op, ctxErr, err)
	}
	if errors.Is(err, os.ErrDeadlineExceeded) {
		if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
			return fmt.Errorf("%s: %w: %w", op, context.DeadlineExceeded, err)
		}
	}
	return fmt.Errorf("%s: %w", op, err)
}

func (c *Client) do(ctx context.Context, op protocol.Op, req protocol.Request) (protocol.Response, error) {
	frame, err := protocol.EncodeRequest(op, req)
	if err != nil {
		return protocol.Response{}, fmt.Errorf("encode request: %w", err)
	}

	dialTimeout := c.DialTimeout
	if d, ok := ctx.Deadline(); ok {
		remaining := time.Until(d)
		if remaining <= 0 {
			return protocol.Response{}, context.DeadlineExceeded
		}
		if remaining < dialTimeout {
			dialTimeout = remaining
		}
	}

	var d net.Dialer
	d.Timeout = dialTimeout
	conn, err := d.DialContext(ctx, "unix", c.SocketPath)
	if err != nil {
		return protocol.Response{}, wrapCtxErr(ctx, fmt.Sprintf("dial daemon socket %q", c.SocketPath), err)
	}
	defer conn.Close()

	// Order matters: set the ctx deadline first, then register the cancel hook,
	// otherwise SetDeadline(deadline) could overwrite the past deadline set by the hook.
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	stop := context.AfterFunc(ctx, func() {
		_ = conn.SetDeadline(time.Unix(1, 0))
	})
	defer stop()

	// Write request frame
	if _, err := conn.Write(frame); err != nil {
		// Invariant comment:
		// A write failure or broken pipe after/during write means transition state
		// in the daemon is indeterminate; callers must retry after backoff.
		return protocol.Response{}, wrapCtxErr(ctx, "write request frame", err)
	}

	// Read response frame
	resp, err := protocol.ReadResponse(conn)
	if err != nil {
		return protocol.Response{}, wrapCtxErr(ctx, "read response frame", err)
	}

	// Verify echoed job_id when present
	if resp.JobID != "" && resp.JobID != req.JobID {
		return protocol.Response{}, fmt.Errorf("response job_id mismatch: got %q, want %q", resp.JobID, req.JobID)
	}

	// D7: A successfully read and decoded response wins against a concurrent cancellation.
	return resp, nil
}
