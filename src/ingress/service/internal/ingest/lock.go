// SPDX-License-Identifier: LGPL-2.1-or-later

package ingest

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

type ProcessLock struct {
	file *os.File
}

func AcquireProcessLock(lockPath string) (*ProcessLock, error) {
	if lockPath == "" {
		return nil, errors.New("lock_path must not be empty")
	}

	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, fmt.Errorf("open lock file %s: %w", lockPath, err)
	}

	err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if err != nil {
		f.Close()
		return nil, fmt.Errorf("acquire exclusive flock on %s: %w (another ingress instance is running)", lockPath, err)
	}

	return &ProcessLock{file: f}, nil
}

func (l *ProcessLock) Release() error {
	if l.file == nil {
		return nil
	}
	_ = syscall.Flock(int(l.file.Fd()), syscall.LOCK_UN)
	err := l.file.Close()
	l.file = nil
	return err
}
