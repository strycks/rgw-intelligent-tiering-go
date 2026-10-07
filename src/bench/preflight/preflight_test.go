package preflight

import (
	"context"
	"strings"
	"testing"
)

type fakeBucketChecker struct {
	empty bool
	err   error
}

func (f *fakeBucketChecker) IsBucketEmpty(ctx context.Context, bucket string) (bool, error) {
	return f.empty, f.err
}

// U-B-16: Fake warp --version differs from warp_version → exit 1; bucket does not exist or has the wrong placement → exit 1
func TestUB16_PreflightWarpAndBucket(t *testing.T) {
	ctx := context.Background()

	// 1. Warp version checks
	err := CheckWarpVersion("warp version v1.6.1 - bd3cedb\n", "v1.6.1")
	if err != nil {
		t.Errorf("expected v1.6.1 match, got error: %v", err)
	}

	err = CheckWarpVersion("warp version v1.5.0 - abc1234\n", "v1.6.1")
	if err == nil {
		t.Errorf("expected error on version mismatch, got nil")
	}
	if !strings.Contains(err.Error(), "warp version mismatch") {
		t.Errorf("expected error to mention version mismatch, got: %v", err)
	}

	// 2. Bucket does not exist
	err = CheckBucketPlacementAndEmpty(ctx, []byte(""), &fakeBucketChecker{empty: true}, "bench-it")
	if err == nil {
		t.Errorf("expected error when bucket stats is empty, got nil")
	}

	// 3. Bucket has wrong placement rule
	wrongPlacement := []byte(`{"bucket": "bench-it", "placement_rule": "default-placement"}`)
	err = CheckBucketPlacementAndEmpty(ctx, wrongPlacement, &fakeBucketChecker{empty: true}, "bench-it")
	if err == nil {
		t.Errorf("expected error on wrong placement rule, got nil")
	}
	if !strings.Contains(err.Error(), "expected 'intelligent-tiering'") {
		t.Errorf("expected error mentioning intelligent-tiering, got: %v", err)
	}

	// 4. Bucket is not empty
	correctPlacement := []byte(`{"bucket": "bench-it", "placement_rule": "intelligent-tiering"}`)
	err = CheckBucketPlacementAndEmpty(ctx, correctPlacement, &fakeBucketChecker{empty: false}, "bench-it")
	if err == nil {
		t.Errorf("expected error when bucket is not empty, got nil")
	}
	if !strings.Contains(err.Error(), "not empty") {
		t.Errorf("expected error mentioning not empty, got: %v", err)
	}

	// 5. Valid placement and empty bucket -> PASS
	err = CheckBucketPlacementAndEmpty(ctx, correctPlacement, &fakeBucketChecker{empty: true}, "bench-it")
	if err != nil {
		t.Errorf("unexpected error on valid bucket: %v", err)
	}
}
