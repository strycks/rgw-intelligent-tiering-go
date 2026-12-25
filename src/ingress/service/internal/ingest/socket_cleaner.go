// SPDX-License-Identifier: LGPL-2.1-or-later

package ingest

import (
	"fmt"
	"os"
	"path/filepath"
)

func CleanupStaleSocket(socketPath string) error {
	fi, err := os.Lstat(socketPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("lstat socket_path %s: %w", socketPath, err)
	}

	// Refuse regular file or symlink
	if fi.Mode()&os.ModeSocket == 0 {
		return fmt.Errorf("configured socket_path %s exists but is not a unix socket (mode: %v); refusing to unlink", socketPath, fi.Mode())
	}

	// Ensure parent directory is safe and clean
	dir := filepath.Dir(socketPath)
	if dir == "" || dir == "/" || dir == "." {
		return fmt.Errorf("unsafe parent directory for socket_path: %s", dir)
	}

	if err := os.Remove(socketPath); err != nil {
		return fmt.Errorf("remove stale socket %s: %w", socketPath, err)
	}

	return nil
}
