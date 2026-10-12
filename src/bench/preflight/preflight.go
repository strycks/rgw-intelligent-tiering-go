package preflight

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/strycks/rgw-tiering-bench/config"
)

// CheckWarpVersion verifies that the output of `warp --version` contains the expected version string.
func CheckWarpVersion(versionOutput string, expectedVersion string) error {
	if !strings.Contains(versionOutput, expectedVersion) {
		return fmt.Errorf("warp version mismatch: expected to contain %q, got %q", expectedVersion, strings.TrimSpace(versionOutput))
	}
	return nil
}

type BucketLifecycleOutput struct {
	Present       *bool                  `json:"present"`
	Configuration *config.LifecycleConfig `json:"configuration,omitempty"`
	Error         string                 `json:"error,omitempty"`
}

type S3BucketChecker interface {
	IsBucketEmpty(ctx context.Context, bucket string) (bool, error)
	GetBucketLifecycle(ctx context.Context, bucket string) (*config.LifecycleConfig, bool, error)
}

type DefaultS3BucketChecker struct {
	client *s3.Client
}

func NewDefaultS3BucketChecker(client *s3.Client) *DefaultS3BucketChecker {
	return &DefaultS3BucketChecker{client: client}
}

func DefaultS3Client(endpoint, region, ak, sk string) *s3.Client {
	cfg := aws.Config{
		Region: region,
		Credentials: credentials.NewStaticCredentialsProvider(ak, sk, ""),
	}
	return s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(endpoint)
		o.UsePathStyle = true
	})
}

func (c *DefaultS3BucketChecker) IsBucketEmpty(ctx context.Context, bucket string) (bool, error) {
	out, err := c.client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
		Bucket:  aws.String(bucket),
		MaxKeys: aws.Int32(1),
	})
	if err != nil {
		return false, err
	}
	return len(out.Contents) == 0, nil
}

func (c *DefaultS3BucketChecker) GetBucketLifecycle(ctx context.Context, bucket string) (*config.LifecycleConfig, bool, error) {
	out, err := c.client.GetBucketLifecycleConfiguration(ctx, &s3.GetBucketLifecycleConfigurationInput{
		Bucket: aws.String(bucket),
	})
	if err != nil {
		var apiErr smithy.APIError
		if errors.As(err, &apiErr) && apiErr.ErrorCode() == "NoSuchLifecycleConfiguration" {
			return nil, false, nil
		}
		if strings.Contains(err.Error(), "NoSuchLifecycleConfiguration") {
			return nil, false, nil
		}
		return nil, false, err
	}

	if len(out.Rules) != 1 {
		return nil, false, fmt.Errorf("expected exactly 1 lifecycle rule, got %d", len(out.Rules))
	}
	rule := out.Rules[0]
	if rule.ID == nil || strings.TrimSpace(*rule.ID) == "" {
		return nil, false, fmt.Errorf("rule ID is empty")
	}
	if rule.Status != types.ExpirationStatusEnabled {
		return nil, false, fmt.Errorf("rule status is %s, expected Enabled", rule.Status)
	}

	prefix := ""
	if rule.Filter != nil {
		if rule.Filter.And != nil || rule.Filter.Tag != nil || rule.Filter.ObjectSizeGreaterThan != nil || rule.Filter.ObjectSizeLessThan != nil {
			return nil, false, fmt.Errorf("unsupported filter predicates in lifecycle rule")
		}
		if rule.Filter.Prefix != nil {
			prefix = *rule.Filter.Prefix
		}
	} else if rule.Prefix != nil {
		prefix = *rule.Prefix
	} else {
		return nil, false, fmt.Errorf("filter is missing")
	}
	if prefix != "" {
		return nil, false, fmt.Errorf("prefix must be empty, got %q", prefix)
	}

	if len(rule.Transitions) == 0 {
		return nil, false, fmt.Errorf("expected at least 1 transition")
	}

	if rule.Expiration != nil || rule.NoncurrentVersionExpiration != nil || len(rule.NoncurrentVersionTransitions) > 0 || rule.AbortIncompleteMultipartUpload != nil {
		return nil, false, fmt.Errorf("unsupported lifecycle rule actions present")
	}

	lc := &config.LifecycleConfig{
		ID:          *rule.ID,
		Status:      string(rule.Status),
		Prefix:      prefix,
		Transitions: make([]config.LifecycleTransition, len(rule.Transitions)),
	}

	for i, t := range rule.Transitions {
		if t.Days == nil || *t.Days < 1 {
			return nil, false, fmt.Errorf("transition days must be >= 1")
		}
		if i > 0 && *t.Days <= *rule.Transitions[i-1].Days {
			return nil, false, fmt.Errorf("transition days must strictly increase")
		}
		if t.StorageClass == "" {
			return nil, false, fmt.Errorf("transition storage class is empty")
		}
		lc.Transitions[i] = config.LifecycleTransition{
			Days:         int(*t.Days),
			StorageClass: string(t.StorageClass),
		}
	}

	return lc, true, nil
}

type BucketStats struct {
	Bucket        string `json:"bucket"`
	PlacementRule string `json:"placement_rule"`
}

// CheckBucketPlacementAndEmpty checks that bucketStats JSON has placement_rule == "intelligent-tiering"
// and that the bucket has no objects.
func CheckBucketPlacementAndEmpty(ctx context.Context, bucketStatsRaw []byte, checker S3BucketChecker, bucket string) error {
	if len(bytesTrim(bucketStatsRaw)) == 0 {
		return fmt.Errorf("bucket %q does not exist or bucket stats is empty", bucket)
	}

	var stats BucketStats
	if err := json.Unmarshal(bucketStatsRaw, &stats); err != nil {
		return fmt.Errorf("failed to parse bucket stats for %q: %w", bucket, err)
	}

	if stats.PlacementRule != "intelligent-tiering" {
		return fmt.Errorf("bucket %q has placement rule %q, expected 'intelligent-tiering'", bucket, stats.PlacementRule)
	}

	if checker == nil {
		return fmt.Errorf("s3 bucket checker is required")
	}
	empty, err := checker.IsBucketEmpty(ctx, bucket)
	if err != nil {
		return fmt.Errorf("failed to check if bucket %q is empty: %w", bucket, err)
	}
	if !empty {
		return fmt.Errorf("bucket %q is not empty", bucket)
	}

	return nil
}

func bytesTrim(b []byte) []byte {
	return []byte(strings.TrimSpace(string(b)))
}
