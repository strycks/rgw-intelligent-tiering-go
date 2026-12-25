// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Common error variables for radosop compound operations.
// Spec reference: PLAN_v1.md section 8.1; docs/PLANS/gc/PLAN_v1.md section 5.
// Key Invariant: Independent error sentinels preventing circular imports between store and radosop.
// Boundary: Exported error sentinels shared with store package.

package radosop

import "errors"

var (
	ErrObjectNotFound = errors.New("rados object not found")
	ErrCASConflict    = errors.New("rados cas conflict")
	ErrTransient      = errors.New("rados transient error")
	ErrUnknownOutcome = errors.New("rados unknown outcome error")
	ErrPermanent      = errors.New("rados permanent error")
)
