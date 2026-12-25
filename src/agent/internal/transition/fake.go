// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: In-memory fake Transitioner implementation for worker unit testing.
// Spec reference: PLAN_v1.md §4.1, §21.2; docs/PLANS/agent/FIX_v3.md §7.1.
// Key Invariant: Records invocations and returns configured responses or errors.
// Boundary: In-memory test mock; no socket communication.

package transition

import (
	"context"
	"sync"

	tp "github.com/strycks/rgw-tiering-transition/protocol"
)

type FakeTransitioner struct {
	mu                 sync.Mutex
	DiscoverCalls      int
	TransitionCalls    int
	DiscoverRequests   []tp.Request
	TransitionRequests []tp.Request

	DiscoverFunc   func(ctx context.Context, req tp.Request) (tp.Response, error)
	TransitionFunc func(ctx context.Context, req tp.Request) (tp.Response, error)

	DefaultDiscoverResp   tp.Response
	DefaultDiscoverErr    error
	DefaultTransitionResp tp.Response
	DefaultTransitionErr  error
}

func NewFakeTransitioner() *FakeTransitioner {
	return &FakeTransitioner{
		DefaultDiscoverResp: tp.Response{
			Outcome:       tp.OutcomeDiscovered,
			StorageClass:  "STANDARD",
			SnapshotFlags: tp.SnapshotPresent | tp.SnapshotIDTagReal | tp.SnapshotIsCurrent,
			Size:          1024,
			MtimeNs:       1700000000000000000,
		},
		DefaultTransitionResp: tp.Response{
			Outcome: tp.OutcomeCompleted,
		},
	}
}

func (f *FakeTransitioner) Discover(ctx context.Context, req tp.Request) (tp.Response, error) {
	f.mu.Lock()
	f.DiscoverCalls++
	f.DiscoverRequests = append(f.DiscoverRequests, req)
	fn := f.DiscoverFunc
	resp := f.DefaultDiscoverResp
	err := f.DefaultDiscoverErr
	f.mu.Unlock()

	// Invariant: callbacks run without f.mu so that tests can observe concurrent RPCs.
	if fn != nil {
		return fn(ctx, req)
	}
	resp.JobID = req.JobID
	return resp, err
}

func (f *FakeTransitioner) Transition(ctx context.Context, req tp.Request) (tp.Response, error) {
	f.mu.Lock()
	f.TransitionCalls++
	f.TransitionRequests = append(f.TransitionRequests, req)
	fn := f.TransitionFunc
	resp := f.DefaultTransitionResp
	err := f.DefaultTransitionErr
	f.mu.Unlock()

	// Invariant: callbacks run without f.mu so that tests can observe concurrent RPCs.
	if fn != nil {
		return fn(ctx, req)
	}
	resp.JobID = req.JobID
	return resp, err
}
