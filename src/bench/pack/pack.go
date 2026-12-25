// SPDX-License-Identifier: LGPL-2.1-or-later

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

var (
	rename = os.Rename
	remove = os.Remove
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

	runID := filepath.Base(runDir)
	shaFile := filepath.Join(destDir, "SHA256SUMS")

	// 2. Read <destDir>/SHA256SUMS: only fs.ErrNotExist is treated as not existing
	var existingLines []string
	b, err := os.ReadFile(shaFile)
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			return "", fmt.Errorf("failed to read SHA256SUMS: %w", err)
		}
	} else {
		lines := strings.Split(string(b), "\n")
		targetSuffix := "  " + runID + ".tar.gz"
		for _, l := range lines {
			trimmed := strings.TrimRight(l, "\r")
			if trimmed != "" && !strings.HasSuffix(trimmed, targetSuffix) {
				existingLines = append(existingLines, trimmed)
			}
		}
	}

	pid := os.Getpid()
	tarPath := filepath.Join(destDir, runID+".tar.gz")
	tarTmp := filepath.Join(destDir, fmt.Sprintf(".%s.tar.gz.tmp-%d", runID, pid))
	tarOld := filepath.Join(destDir, fmt.Sprintf(".%s.tar.gz.old-%d", runID, pid))
	shaTmp := filepath.Join(destDir, fmt.Sprintf(".SHA256SUMS.tmp-%d", pid))

	// 3. Write tar into <destDir>/.<RUN_ID>.tar.gz.tmp-<pid> (O_CREATE|O_EXCL)
	tarFile, err := os.OpenFile(tarTmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return "", fmt.Errorf("failed to create temp tar file %s: %w", tarTmp, err)
	}

	hasher := sha256.New()
	mw := io.MultiWriter(tarFile, hasher)
	gzWriter := gzip.NewWriter(mw)
	tarWriter := tar.NewWriter(gzWriter)

	walkErr := filepath.WalkDir(runDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		// Walker skips destination tar, temp files, backup files, and SHA256SUMS if inside runDir
		if path == tarPath || path == tarTmp || path == tarOld || path == shaTmp || path == shaFile {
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

	closeErr := func() error {
		var errs []error
		if err := tarWriter.Close(); err != nil {
			errs = append(errs, err)
		}
		if err := gzWriter.Close(); err != nil {
			errs = append(errs, err)
		}
		if err := tarFile.Close(); err != nil {
			errs = append(errs, err)
		}
		return errors.Join(errs...)
	}()

	if walkErr != nil || closeErr != nil {
		combinedErr := errors.Join(walkErr, closeErr)
		if rmErr := remove(tarTmp); rmErr != nil && !errors.Is(rmErr, fs.ErrNotExist) {
			combinedErr = errors.Join(combinedErr, fmt.Errorf("remove temp tar %s: %w", tarTmp, rmErr))
		}
		return "", fmt.Errorf("failed to package archive: %w", combinedErr)
	}

	// 4. Write new SHA256SUMS into <destDir>/.SHA256SUMS.tmp-<pid>
	sumHex := hex.EncodeToString(hasher.Sum(nil))
	shaLine := fmt.Sprintf("%s  %s.tar.gz", sumHex, runID)
	existingLines = append(existingLines, shaLine)
	newShaContent := strings.Join(existingLines, "\n") + "\n"

	if err := os.WriteFile(shaTmp, []byte(newShaContent), 0o644); err != nil {
		var cleanErrs []error
		cleanErrs = append(cleanErrs, err)
		if rmErr := remove(tarTmp); rmErr != nil && !errors.Is(rmErr, fs.ErrNotExist) {
			cleanErrs = append(cleanErrs, fmt.Errorf("remove temp tar %s: %w", tarTmp, rmErr))
		}
		if rmErr := remove(shaTmp); rmErr != nil && !errors.Is(rmErr, fs.ErrNotExist) {
			cleanErrs = append(cleanErrs, fmt.Errorf("remove temp checksum %s: %w", shaTmp, rmErr))
		}
		return "", fmt.Errorf("failed to write temp SHA256SUMS: %w", errors.Join(cleanErrs...))
	}

	// 5. If <RUN_ID>.tar.gz exists, rename to backup
	hasOldTar := false
	if _, err := os.Stat(tarPath); err == nil {
		hasOldTar = true
	}

	tarRenamed := false
	rollback := func(stepErr error) error {
		var rerr error = stepErr
		if tarRenamed {
			if rmErr := remove(tarPath); rmErr != nil && !errors.Is(rmErr, fs.ErrNotExist) {
				rerr = errors.Join(rerr, fmt.Errorf("remove new tar %s: %w", tarPath, rmErr))
			}
		}
		if hasOldTar {
			if renErr := rename(tarOld, tarPath); renErr != nil && !errors.Is(renErr, fs.ErrNotExist) {
				rerr = errors.Join(rerr, fmt.Errorf("restore backup %s to %s: %w", tarOld, tarPath, renErr))
			}
		}
		if rmErr := remove(tarTmp); rmErr != nil && !errors.Is(rmErr, fs.ErrNotExist) {
			rerr = errors.Join(rerr, fmt.Errorf("remove temp tar %s: %w", tarTmp, rmErr))
		}
		if rmErr := remove(shaTmp); rmErr != nil && !errors.Is(rmErr, fs.ErrNotExist) {
			rerr = errors.Join(rerr, fmt.Errorf("remove temp checksum %s: %w", shaTmp, rmErr))
		}
		return rerr
	}

	if hasOldTar {
		if err := rename(tarPath, tarOld); err != nil {
			return "", rollback(fmt.Errorf("backup existing tar %s: %w", tarPath, err))
		}
	}

	// 6. Rename temp tar -> <RUN_ID>.tar.gz
	if err := rename(tarTmp, tarPath); err != nil {
		return "", rollback(fmt.Errorf("publish tar %s: %w", tarPath, err))
	}
	tarRenamed = true

	// 7. Rename temp SHA256SUMS -> SHA256SUMS (COMMIT POINT)
	if err := rename(shaTmp, shaFile); err != nil {
		return "", rollback(fmt.Errorf("publish SHA256SUMS %s: %w", shaFile, err))
	}

	// 9. After commit point: remove backup if exists; error logs warning, exit 0
	if hasOldTar {
		if err := remove(tarOld); err != nil && !errors.Is(err, fs.ErrNotExist) {
			fmt.Fprintf(os.Stderr, "warning: failed to remove %s: %v\n", tarOld, err)
		}
	}

	return tarPath, nil
}
