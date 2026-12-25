// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Stub implementation of LibradosStore for builds without librados.
// Spec reference: PLAN_v1.md §4.1, §18.1; docs/PLANS/sched-scale/PLAN_v1.md §4.3.
// Key Invariant: Allows building agent binaries and unit tests without librados/cgo.
// Boundary: Returns ErrNoLibrados on instantiation attempts.

//go:build !librados

package store

import (
	"errors"

	"github.com/strycks/rgw-tiering-agent/internal/config"
)

var ErrNoLibrados = errors.New("built without librados")

type LibradosConn struct{}

func NewLibradosConn(cfg *config.ResolvedConfig) (*LibradosConn, error) {
	return nil, ErrNoLibrados
}

func (c *LibradosConn) Close() error {
	return nil
}

func (c *LibradosConn) ModeStore() ModeStore {
	return nil
}

type WorkerStores struct {
	State    StateStore
	Counter  CounterStore
	Schedule ScheduleStore
	Control  ControlStore
}

func (c *LibradosConn) NewWorkerStores(effectiveNS string) (*WorkerStores, error) {
	return nil, ErrNoLibrados
}

func (c *LibradosConn) NewSchedulerStores(effectiveNS string) (ScheduleStore, error) {
	return nil, ErrNoLibrados
}

func (c *LibradosConn) NewReconcilerStores(effectiveNS string) (*WorkerStores, error) {
	return nil, ErrNoLibrados
}
