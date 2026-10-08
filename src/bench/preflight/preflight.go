package preflight

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// CheckWarpVersion verifies that the output of `warp --version` contains the expected version string.
func CheckWarpVersion(versionOutput string, expectedVersion string) error {
	if !strings.Contains(versionOutput, expectedVersion) {
		return fmt.Errorf("warp version mismatch: expected to contain %q, got %q", expectedVersion, strings.TrimSpace(versionOutput))
	}
	return nil
}

type S3BucketChecker interface {
	IsBucketEmpty(ctx context.Context, bucket string) (bool, error)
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
