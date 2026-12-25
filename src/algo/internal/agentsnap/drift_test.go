// SPDX-License-Identifier: LGPL-2.1-or-later

// Package agentsnap tests agent source snapshot integrity and drift.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §5.3, §14.1
// Key Invariant: Snapshot files remain byte-identical with the agent codebase.
// Boundary: Read-only verification of snapshot and source agent files.

package agentsnap_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"testing"
)

type snapshotFile struct {
	Src    string `json:"src"`
	Dst    string `json:"dst"`
	SHA256 string `json:"sha256"`
}

type snapshotManifest struct {
	Schema      string         `json:"schema"`
	AgentCommit string         `json:"agent_commit"`
	Files       []snapshotFile `json:"files"`
}

func findRepoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("failed to get current working directory: %v", err)
	}

	for {
		if _, err := os.Stat(filepath.Join(dir, "src", "agent", "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("could not locate repository root containing src/agent/go.mod; run scripts/sync-agentsnap.sh")
		}
		dir = parent
	}
}

func loadSnapshot(t *testing.T, root string) snapshotManifest {
	t.Helper()
	snapPath := filepath.Join(root, "src", "algo", "internal", "agentsnap", "SNAPSHOT.json")
	data, err := os.ReadFile(snapPath)
	if err != nil {
		t.Fatalf("failed to read SNAPSHOT.json at %s: %v. Run scripts/sync-agentsnap.sh", snapPath, err)
	}

	var manifest snapshotManifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		t.Fatalf("failed to parse SNAPSHOT.json: %v", err)
	}
	if len(manifest.Files) != 4 {
		t.Fatalf("expected 4 files in SNAPSHOT.json, got %d", len(manifest.Files))
	}
	return manifest
}

func fileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()

	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// TestU_SNAP_01 verifies that the destination snapshot files match the sha256 checksums in SNAPSHOT.json.
func TestU_SNAP_01(t *testing.T) {
	root := findRepoRoot(t)
	manifest := loadSnapshot(t, root)

	algoDir := filepath.Join(root, "src", "algo")
	for _, entry := range manifest.Files {
		dstPath := filepath.Join(algoDir, entry.Dst)
		gotSHA, err := fileSHA256(dstPath)
		if err != nil {
			t.Fatalf("destination file %s cannot be read: %v; run scripts/sync-agentsnap.sh", dstPath, err)
		}
		if gotSHA != entry.SHA256 {
			t.Errorf("destination file %s checksum mismatch: got %s, expected %s; run scripts/sync-agentsnap.sh", dstPath, gotSHA, entry.SHA256)
		}
	}
}

// TestU_SNAP_02 verifies that the source files in src/agent match the sha256 checksums in SNAPSHOT.json.
func TestU_SNAP_02(t *testing.T) {
	root := findRepoRoot(t)
	manifest := loadSnapshot(t, root)

	for _, entry := range manifest.Files {
		srcPath := filepath.Join(root, entry.Src)
		gotSHA, err := fileSHA256(srcPath)
		if err != nil {
			t.Fatalf("source file %s missing or unreadable: %v; run scripts/sync-agentsnap.sh", srcPath, err)
		}
		if gotSHA != entry.SHA256 {
			t.Errorf("source file %s has drifted from snapshot: got %s, expected %s; run scripts/sync-agentsnap.sh", srcPath, gotSHA, entry.SHA256)
		}
	}
}
