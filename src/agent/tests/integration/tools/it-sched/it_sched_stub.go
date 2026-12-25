// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Stub for it-sched tool when built without librados build tag.
// Spec reference: docs/PLANS/sched-scale/PLAN_v1.md §9.1.
// Key Invariant: Allows go test ./... to build cleanly without system librados libraries.
// Boundary: CLI stub.

//go:build !librados

package main

import (
	"fmt"
	"os"
)

func main() {
	fmt.Fprintln(os.Stderr, "it-sched requires 'librados' build tag. Build with: go build -tags librados")
	os.Exit(1)
}
