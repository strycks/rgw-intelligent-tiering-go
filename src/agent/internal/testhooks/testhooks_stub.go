// Purpose: No-op stub for test hooks when compiled without testhooks build tag.
// Spec reference: PLAN_v1.md §21.3.
// Key Invariant: In production builds, test hooks are compiled out completely and have zero overhead.
// Boundary: In-process test execution hook stub.

//go:build !testhooks

package testhooks

const (
	PointAfterCasCommit = "after_cas_commit"
	PointAfterCas1      = "after_cas1"
)

// InitFromEnv is a no-op when compiled without testhooks tag.
func InitFromEnv() error {
	return nil
}

// Trigger is a no-op when compiled without testhooks tag.
func Trigger(point string) {}

// IsEnabled returns false for non-testhooks builds.
func IsEnabled() bool {
	return false
}
