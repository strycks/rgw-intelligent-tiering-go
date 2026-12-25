// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Stub for it-omap tool when built without librados build tag.
// Spec reference: docs/PLANS/agent/FIX_v1.md §8.3.
// Key Invariant: Allows go test ./... to build cleanly without system librados libraries.
// Boundary: CLI stub.

//go:build !librados

package main

import (
	"fmt"
	"os"
)

func main() {
	fmt.Fprintln(os.Stderr, "it-omap requires 'librados' build tag. Build with: go build -tags librados")
	os.Exit(1)
}
