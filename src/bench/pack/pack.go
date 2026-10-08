package pack

import (
	"archive/tar"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/strycks/rgw-tiering-bench/secret"
)

// PackRun scans the runDir for secrets. If clean, packages it into <runID>.tar.gz
// and records its sha256 hash in SHA256SUMS. If secrets are found, returns an error
// and does NOT create the tar archive.
func PackRun(runDir string, destDir string) (string, error) {
	runDir = filepath.Clean(runDir)
	if destDir == "" {
		destDir = filepath.Dir(runDir)
	}
	if err := os.MkdirAll(destDir, 0o755); err != nil {
		return "", fmt.Errorf("failed to create destination dir: %w", err)
	}

	// 1. Secret scan entire run dir with warp benchdata exemption per FIX_v2 §2.1 (F2-D1)
	exempt := []string{
		"warp/put/warp-put.csv.zst",
		"warp/get/warp-get.csv.zst",
	}

	for _, ex := range exempt {
		exPath := filepath.Join(runDir, filepath.FromSlash(ex))
		if info, statErr := os.Stat(exPath); statErr == nil && !info.IsDir() {
			fmt.Fprintf(os.Stderr, "%s:exempt:warp benchdata\n", filepath.ToSlash(ex))
		}
	}

	scanner := secret.NewScanner()
	hits, unscannables, err := scanner.ScanDir(runDir, exempt)
	if err != nil {
		return "", fmt.Errorf("failed during secret scan: %w", err)
	}
	if len(hits) > 0 || len(unscannables) > 0 {
		formatted := secret.FormatViolations(hits, unscannables)
		for _, line := range formatted {
			fmt.Fprintln(os.Stderr, line)
		}
		return "", fmt.Errorf("secret scan failed with %d hit(s) and %d unscannable file(s); aborting pack", len(hits), len(unscannables))
	}

	// 2. Create <runID>.tar.gz
	runID := filepath.Base(runDir)
	tarPath := filepath.Join(destDir, runID+".tar.gz")

	tarFile, err := os.OpenFile(tarPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return "", fmt.Errorf("failed to create tar file: %w", err)
	}
	defer tarFile.Close()

	hasher := sha256.New()
	mw := io.MultiWriter(tarFile, hasher)
	gzWriter := gzip.NewWriter(mw)
	tarWriter := tar.NewWriter(gzWriter)

	err = filepath.WalkDir(runDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		// Skip the destination archive if it happens to be inside runDir
		if path == tarPath {
			return nil
		}
		rel, err := filepath.Rel(runDir, path)
		if err != nil {
			return err
		}
		if rel == "." {
			return nil
		}

		info, err := d.Info()
		if err != nil {
			return err
		}

		headerName := filepath.ToSlash(filepath.Join(runID, rel))
		header, err := tar.FileInfoHeader(info, "")
		if err != nil {
			return err
		}
		header.Name = headerName
		if d.IsDir() {
			header.Name += "/"
		}

		if err := tarWriter.WriteHeader(header); err != nil {
			return fmt.Errorf("failed to write tar header for %s: %w", headerName, err)
		}

		if !d.IsDir() {
			f, err := os.Open(path)
			if err != nil {
				return err
			}
			defer f.Close()
			if _, err := io.Copy(tarWriter, f); err != nil {
				return fmt.Errorf("failed to write file content for %s: %w", headerName, err)
			}
		}
		return nil
	})

	if err != nil {
		if rmErr := os.Remove(tarPath); rmErr != nil && !errors.Is(rmErr, fs.ErrNotExist) {
			return "", errors.Join(err, rmErr)
		}
		return "", fmt.Errorf("failed to package archive: %w", err)
	}

	if err := tarWriter.Close(); err != nil {
		if rmErr := os.Remove(tarPath); rmErr != nil && !errors.Is(rmErr, fs.ErrNotExist) {
			return "", errors.Join(err, rmErr)
		}
		return "", err
	}
	if err := gzWriter.Close(); err != nil {
		if rmErr := os.Remove(tarPath); rmErr != nil && !errors.Is(rmErr, fs.ErrNotExist) {
			return "", errors.Join(err, rmErr)
		}
		return "", err
	}
	if err := tarFile.Close(); err != nil {
		if rmErr := os.Remove(tarPath); rmErr != nil && !errors.Is(rmErr, fs.ErrNotExist) {
			return "", errors.Join(err, rmErr)
		}
		return "", err
	}

	// 3. Update SHA256SUMS
	sumHex := hex.EncodeToString(hasher.Sum(nil))
	shaLine := fmt.Sprintf("%s  %s.tar.gz", sumHex, runID)
	shaFile := filepath.Join(destDir, "SHA256SUMS")

	var existingLines []string
	if b, err := os.ReadFile(shaFile); err == nil {
		lines := strings.Split(string(b), "\n")
		for _, l := range lines {
			l = strings.TrimSpace(l)
			if l != "" && !strings.HasSuffix(l, " "+runID+".tar.gz") {
				existingLines = append(existingLines, l)
			}
		}
	}
	existingLines = append(existingLines, shaLine)
	outContent := strings.Join(existingLines, "\n") + "\n"
	if err := os.WriteFile(shaFile, []byte(outContent), 0o644); err != nil {
		return "", fmt.Errorf("failed to write SHA256SUMS: %w", err)
	}

	return tarPath, nil
}
