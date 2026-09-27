// Purpose: In-memory fake Transitioner implementation for worker unit testing.
// Spec reference: PLAN_v1.md §4.1, §21.2.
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
	defer f.mu.Unlock()

	f.DiscoverCalls++
	f.DiscoverRequests = append(f.DiscoverRequests, req)

	if f.DiscoverFunc != nil {
		return f.DiscoverFunc(ctx, req)
	}
	resp := f.DefaultDiscoverResp
	resp.JobID = req.JobID
	return resp, f.DefaultDiscoverErr
}

func (f *FakeTransitioner) Transition(ctx context.Context, req tp.Request) (tp.Response, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.TransitionCalls++
	f.TransitionRequests = append(f.TransitionRequests, req)

	if f.TransitionFunc != nil {
		return f.TransitionFunc(ctx, req)
	}
	resp := f.DefaultTransitionResp
	resp.JobID = req.JobID
	return resp, f.DefaultTransitionErr
}
