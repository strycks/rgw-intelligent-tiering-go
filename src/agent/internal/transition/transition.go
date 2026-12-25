// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Transitioner interface and client adapter for communication with rgw-tier-transitiond.
// Spec reference: PLAN_v1.md §4.1, §11.2.
// Key Invariant: Direct delegation to transition client protocol; exposes mockable interface for worker.
// Boundary: RPC boundary to rgw-tier-transitiond Unix domain socket.

package transition

import (
	"context"
	"time"

	"github.com/strycks/rgw-tiering-transition/client"
	tp "github.com/strycks/rgw-tiering-transition/protocol"
)

// Transitioner defines the interface for communicating with rgw-tier-transitiond.
type Transitioner interface {
	Discover(ctx context.Context, req tp.Request) (tp.Response, error)
	Transition(ctx context.Context, req tp.Request) (tp.Response, error)
}

// NewClient creates a new Transitioner backed by rgw-tier-transitiond socket client.
func NewClient(socketPath string, dialTimeout time.Duration) Transitioner {
	return client.NewClient(socketPath, dialTimeout)
}
