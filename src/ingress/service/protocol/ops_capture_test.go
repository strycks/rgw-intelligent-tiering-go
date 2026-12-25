// SPDX-License-Identifier: LGPL-2.1-or-later

//go:build sendercapture

// Purpose: Matrix test exercising the native sender with real AF_UNIX datagram reception (U-LUA-OPS-01).
// Spec reference: docs/PLANS/ingress/PLAN_v4.md §5.3.
// Key Invariant: Exactly 8 eligible access requests emit valid AccessEventV1 packets; all other 21 requests are skipped.
// Boundary: Requires compiled rgw_tiering_sender.so and lua5.3/lua5.4 executable.

package protocol

import (
	"bytes"
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestU_LUA_OPS_01(t *testing.T) {
	soPath := os.Getenv("RGW_TIERING_SENDER_SO")
	if soPath == "" {
		t.Skip("skipping TestU_LUA_OPS_01: RGW_TIERING_SENDER_SO environment variable not set")
	}
	luaBin := os.Getenv("LUA_BIN")
	if luaBin == "" {
		t.Skip("skipping TestU_LUA_OPS_01: LUA_BIN environment variable not set")
	}

	opsCaptureScript := os.Getenv("OPS_CAPTURE_LUA")
	if opsCaptureScript == "" {
		candidates := []string{
			"../../lua/tests/ops_capture.lua",
			"../lua/tests/ops_capture.lua",
			"src/ingress/lua/tests/ops_capture.lua",
		}
		for _, c := range candidates {
			if _, err := os.Stat(c); err == nil {
				opsCaptureScript = c
				break
			}
		}
	}
	if opsCaptureScript == "" {
		t.Fatal("cannot find ops_capture.lua script")
	}

	tmpDir, err := os.MkdirTemp("", "ops_capture_test_*")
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

	cmd := exec.Command(luaBin, opsCaptureScript, soPath, sockPath)
	var stderrBuf bytes.Buffer
	cmd.Stderr = &stderrBuf
	stdoutBytes, err := cmd.Output()
	if err != nil {
		t.Fatalf("ops_capture.lua failed: %v, stderr: %s", err, stderrBuf.String())
	}

	expectedCases := []struct {
		name string
		sent bool
	}{
		{"s01", true},
		{"k01", false},
		{"s02", true},
		{"k02", false},
		{"s03", true},
		{"k03", false},
		{"s04", true},
		{"k04", false},
		{"s05", true},
		{"k05", false},
		{"s06", true},
		{"k06", false},
		{"s07", true},
		{"k07", false},
		{"s08", true},
		{"k08", false},
		{"k09", false},
		{"k10", false},
		{"k11", false},
		{"k12", false},
		{"k13", false},
		{"k14", false},
		{"k15", false},
		{"k16", false},
		{"k17", false},
		{"k18", false},
		{"k19", false},
		{"k20", false},
		{"k21", false},
	}

	lines := strings.Split(strings.TrimSpace(string(stdoutBytes)), "\n")
	var nonEmptyLines []string
	for _, l := range lines {
		trimmed := strings.TrimSpace(l)
		if trimmed != "" {
			nonEmptyLines = append(nonEmptyLines, trimmed)
		}
	}
	if len(nonEmptyLines) != len(expectedCases) {
		t.Fatalf("expected %d output lines, got %d", len(expectedCases), len(nonEmptyLines))
	}
	for i, line := range nonEmptyLines {
		fields := strings.Fields(line)
		if len(fields) != 3 {
			t.Fatalf("line %d: expected 3 fields, got %d: %q", i+1, len(fields), line)
		}
		exp := expectedCases[i]
		if fields[0] != exp.name {
			t.Fatalf("line %d: expected name %q, got %q", i+1, exp.name, fields[0])
		}
		if exp.sent {
			if fields[1] != "true" || fields[2] != "sent" {
				t.Fatalf("case %s: expected true sent, got %s %s", exp.name, fields[1], fields[2])
			}
		} else {
			if fields[1] != "false" || fields[2] != "skipped" {
				t.Fatalf("case %s: expected false skipped, got %s %s", exp.name, fields[1], fields[2])
			}
		}
	}

	expectedDatagrams := []struct {
		objName  string
		kind     byte
		instance string
	}{
		{"obj-s01", 'u', ""},
		{"obj-s02", 'u', ""},
		{"obj-s03", 'u', ""},
		{"obj-s04", 'u', ""},
		{"obj-s05", 'v', "vc1"},
		{"obj-s06", 'u', ""},
		{"obj-s07", 'v', "vm1"},
		{"obj-s08", 'u', ""},
	}

	buf := make([]byte, MaxPacketSize)
	for i, exp := range expectedDatagrams {
		if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatalf("failed to set read deadline for datagram %d: %v", i+1, err)
		}
		n, err := conn.Read(buf)
		if err != nil {
			t.Fatalf("failed to read datagram %d (%s): %v", i+1, exp.objName, err)
		}
		ev, err := DecodeWirePacket(buf[:n], MaxIdentityBytes)
		if err != nil {
			t.Fatalf("failed to decode datagram %d (%s): %v", i+1, exp.objName, err)
		}
		if ev.Tenant != "" {
			t.Fatalf("datagram %d (%s): expected empty Tenant, got %q", i+1, exp.objName, ev.Tenant)
		}
		if ev.BucketInstance != "ops-inst" {
			t.Fatalf("datagram %d (%s): expected BucketInstance 'ops-inst', got %q", i+1, exp.objName, ev.BucketInstance)
		}
		if ev.BucketName != "ops-bucket" {
			t.Fatalf("datagram %d (%s): expected BucketName 'ops-bucket', got %q", i+1, exp.objName, ev.BucketName)
		}
		if ev.ObjectName != exp.objName {
			t.Fatalf("datagram %d: expected ObjectName %q, got %q", i+1, exp.objName, ev.ObjectName)
		}
		if ev.Kind != exp.kind {
			t.Fatalf("datagram %d (%s): expected Kind '%c', got '%c'", i+1, exp.objName, exp.kind, ev.Kind)
		}
		if ev.Instance != exp.instance {
			t.Fatalf("datagram %d (%s): expected Instance %q, got %q", i+1, exp.objName, exp.instance, ev.Instance)
		}
	}

	if err := conn.SetReadDeadline(time.Now().Add(300 * time.Millisecond)); err != nil {
		t.Fatalf("failed to set read deadline for extra datagram check: %v", err)
	}
	n, err := conn.Read(buf)
	if err != nil {
		var ne net.Error
		if !errors.As(err, &ne) || !ne.Timeout() {
			t.Fatalf("expected timeout error for extra datagram check, got: %v", err)
		}
	} else {
		extraObj := ""
		if ev, decErr := DecodeWirePacket(buf[:n], MaxIdentityBytes); decErr == nil {
			extraObj = ev.ObjectName
		}
		t.Fatalf("unexpected extra datagram received (len %d, object: %q)", n, extraObj)
	}
}
