// SPDX-License-Identifier: LGPL-2.1-or-later

//go:build sendercapture

// Purpose: Integration test for Lua/native sender PUT capture (U-LUA-PUT-01).
// Spec reference: docs/PLANS/agent/FIX_v1.md section 6.5.
// Key Invariant: Verifies actual datagrams sent by native sender for versioned and unversioned PUTs.
// Boundary: Requires compiled rgw_tiering_sender.so and lua binary; skips if environment variables are not set.

package protocol

import (
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func TestU_LUA_PUT_01(t *testing.T) {
	soPath := os.Getenv("RGW_TIERING_SENDER_SO")
	if soPath == "" {
		t.Skip("skipping TestU_LUA_PUT_01: RGW_TIERING_SENDER_SO environment variable not set")
	}
	luaBin := os.Getenv("LUA_BIN")
	if luaBin == "" {
		t.Skip("skipping TestU_LUA_PUT_01: LUA_BIN environment variable not set")
	}

	putCaptureScript := os.Getenv("PUT_CAPTURE_LUA")
	if putCaptureScript == "" {
		candidates := []string{
			"../../lua/tests/put_capture.lua",
			"../lua/tests/put_capture.lua",
			"src/ingress/lua/tests/put_capture.lua",
		}
		for _, c := range candidates {
			if _, err := os.Stat(c); err == nil {
				putCaptureScript = c
				break
			}
		}
	}
	if putCaptureScript == "" {
		t.Fatal("cannot find put_capture.lua script")
	}

	tmpDir, err := os.MkdirTemp("", "sender_capture_test_*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	sockPath := filepath.Join(tmpDir, "access.sock")
	addr, err := net.ResolveUnixAddr("unixgram", sockPath)
	if err != nil {
		t.Fatalf("failed to resolve unix addr: %v", err)
	}

	conn, err := net.ListenUnixgram("unixgram", addr)
	if err != nil {
		t.Fatalf("failed to listen on unixgram socket: %v", err)
	}
	defer conn.Close()

	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("failed to set deadline: %v", err)
	}

	cmd := exec.Command(luaBin, putCaptureScript, soPath, sockPath)
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("put_capture.lua failed: %v, output: %s", err, string(output))
	}

	// Datagram 1: versioned PUT (kind 'v', instance 'abc')
	buf := make([]byte, MaxPacketSize)
	n1, err := conn.Read(buf)
	if err != nil {
		t.Fatalf("failed to read datagram 1: %v", err)
	}
	ev1, err := DecodeWirePacket(buf[:n1], MaxIdentityBytes)
	if err != nil {
		t.Fatalf("failed to decode datagram 1: %v", err)
	}
	if ev1.Kind != 'v' {
		t.Fatalf("datagram 1: expected kind 'v', got '%c'", ev1.Kind)
	}
	if ev1.Instance != "abc" {
		t.Fatalf("datagram 1: expected instance 'abc', got %q", ev1.Instance)
	}
	if ev1.ObjectName != "test-file.txt" {
		t.Fatalf("datagram 1: expected object 'test-file.txt', got %q", ev1.ObjectName)
	}
	if ev1.BucketName != "test-bucket" {
		t.Fatalf("datagram 1: expected bucket 'test-bucket', got %q", ev1.BucketName)
	}
	if ev1.Tenant != "mytenant" {
		t.Fatalf("datagram 1: expected tenant 'mytenant', got %q", ev1.Tenant)
	}

	// Datagram 2: unversioned PUT (kind 'u', instance '')
	n2, err := conn.Read(buf)
	if err != nil {
		t.Fatalf("failed to read datagram 2: %v", err)
	}
	ev2, err := DecodeWirePacket(buf[:n2], MaxIdentityBytes)
	if err != nil {
		t.Fatalf("failed to decode datagram 2: %v", err)
	}
	if ev2.Kind != 'u' {
		t.Fatalf("datagram 2: expected kind 'u', got '%c'", ev2.Kind)
	}
	if ev2.Instance != "" {
		t.Fatalf("datagram 2: expected empty instance, got %q", ev2.Instance)
	}
	if ev2.ObjectName != "test-file.txt" {
		t.Fatalf("datagram 2: expected object 'test-file.txt', got %q", ev2.ObjectName)
	}
	if ev2.BucketName != "test-bucket" {
		t.Fatalf("datagram 2: expected bucket 'test-bucket', got %q", ev2.BucketName)
	}
	if ev2.Tenant != "mytenant" {
		t.Fatalf("datagram 2: expected tenant 'mytenant', got %q", ev2.Tenant)
	}
}
