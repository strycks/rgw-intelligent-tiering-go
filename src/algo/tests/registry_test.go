// SPDX-License-Identifier: LGPL-2.1-or-later

// Package tests provides unit test registry and end-to-end regression tests.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §14, §14.4, docs/PLANS/algo/FIX_v1.md §11.1, docs/PLANS/algo/FIX_v2.md §10.1
// Key Invariant: Exact two-way correspondence between unit_registry.tsv and TestU_* test functions; deferred tests have no code.
// Boundary: Test harness verification and test catalog maintenance.

package tests

import (
	"bufio"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type regEntry struct {
	id       string
	pkg      string
	testFunc string
	desc     string
	status   string
}

// TestU_REG_01 verifies two-way consistency between unit_registry.tsv and TestU_* functions per FIX_v1 §11.1.
func TestU_REG_01(t *testing.T) {
	// Locate algo root
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatalf("failed to get current working directory: %v", err)
	}

	algoRoot := cwd
	for {
		if _, err := os.Stat(filepath.Join(algoRoot, "go.mod")); err == nil {
			break
		}
		parent := filepath.Dir(algoRoot)
		if parent == algoRoot {
			t.Fatalf("failed to locate algo root containing go.mod")
		}
		algoRoot = parent
	}

	tsvPath := filepath.Join(algoRoot, "tests", "unit_registry.tsv")
	f, err := os.Open(tsvPath)
	if err != nil {
		t.Fatalf("failed to open unit_registry.tsv at %s: %v", tsvPath, err)
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	registry := make(map[string]regEntry)
	funcToID := make(map[string]string)
	lineNum := 0

	for scanner.Scan() {
		lineNum++
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		parts := strings.Split(line, "\t")
		if len(parts) < 5 {
			t.Fatalf("line %d in %s has fewer than 5 columns: %q", lineNum, tsvPath, line)
		}
		id := strings.TrimSpace(parts[0])
		pkg := strings.TrimSpace(parts[1])
		testFunc := strings.TrimSpace(parts[2])
		desc := strings.TrimSpace(parts[3])
		status := strings.TrimSpace(parts[4])

		if id == "id" {
			// header line
			continue
		}

		if status != "active" && status != "deferred" && status != "retired" {
			t.Fatalf("line %d: invalid status %q for ID %q, must be 'active', 'deferred', or 'retired'", lineNum, status, id)
		}

		expectedFunc := "Test" + strings.ReplaceAll(id, "-", "_")
		if testFunc != expectedFunc {
			t.Errorf("line %d: test_func %q does not match expected convention %q for ID %q", lineNum, testFunc, expectedFunc, id)
		}

		if _, exists := registry[id]; exists {
			t.Fatalf("duplicate ID in registry: %s", id)
		}
		registry[id] = regEntry{id: id, pkg: pkg, testFunc: testFunc, desc: desc, status: status}
		if status == "active" {
			funcToID[testFunc] = id
		}
	}

	if err := scanner.Err(); err != nil {
		t.Fatalf("failed reading unit_registry.tsv: %v", err)
	}

	// Scan all Go test files in algoRoot
	codeFuncs := make(map[string]string) // testFuncName -> relPkgDir
	fset := token.NewFileSet()

	err = filepath.WalkDir(algoRoot, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		relPath, err := filepath.Rel(algoRoot, path)
		if err != nil {
			return err
		}
		if d.IsDir() {
			name := d.Name()
			if name == ".git" || name == "vendor" || name == "testdata" {
				return filepath.SkipDir
			}
			if relPath == filepath.Join("internal", "agentsnap", "ewma") || relPath == filepath.Join("internal", "agentsnap", "policy") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, "_test.go") {
			return nil
		}

		relDir := filepath.Dir(relPath)

		node, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return err
		}

		for _, decl := range node.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok {
				continue
			}
			fnName := fn.Name.Name
			if strings.HasPrefix(fnName, "TestU_") {
				if oldDir, exists := codeFuncs[fnName]; exists {
					t.Errorf("duplicate test function %s in %s and %s", fnName, oldDir, relDir)
				}
				codeFuncs[fnName] = relDir
			}
		}
		return nil
	})

	if err != nil {
		t.Fatalf("failed scanning Go test files: %v", err)
	}

	// 1. Verify registry entries vs codeFuncs
	for id, entry := range registry {
		foundDir, exists := codeFuncs[entry.testFunc]
		if entry.status == "deferred" || entry.status == "retired" {
			if exists {
				t.Errorf("registry ID %s is marked %s, but function %s was found in %s",
					id, entry.status, entry.testFunc, foundDir)
			}
			continue
		}

		// active entry must exist
		if !exists {
			t.Errorf("registry ID %s (%s) specifies active function %s in package %s, but function was not found in code",
				id, entry.desc, entry.testFunc, entry.pkg)
			continue
		}
		if filepath.Clean(entry.pkg) != filepath.Clean(foundDir) {
			t.Errorf("registry ID %s function %s is in directory %s, but registry says %s",
				id, entry.testFunc, foundDir, entry.pkg)
		}
	}

	// 2. Verify every TestU_* in codeFuncs exists in registry and is active
	for fnName, dir := range codeFuncs {
		id, exists := funcToID[fnName]
		if !exists {
			t.Errorf("test function %s in %s is not registered as active in unit_registry.tsv", fnName, dir)
			continue
		}
		_ = id
	}
}
