package warp

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/strycks/rgw-tiering-bench/config"
	"github.com/strycks/rgw-tiering-bench/phases"
	"github.com/strycks/rgw-tiering-bench/runner"
	"github.com/strycks/rgw-tiering-bench/warpdata"
)

// FormatEndpoints strips schemes and checks if TLS is used.
func FormatEndpoints(endpoints []string) (hostString string, useTLS bool, err error) {
	var hosts []string
	for _, ep := range endpoints {
		u, err := url.Parse(ep)
		if err != nil {
			return "", false, fmt.Errorf("invalid endpoint URL %q: %w", ep, err)
		}
		if u.Scheme == "https" {
			useTLS = true
		}
		host := u.Host
		if host == "" {
			host = ep
		}
		hosts = append(hosts, host)
	}
	return strings.Join(hosts, ","), useTLS, nil
}

// BuildWarpPutArgs formats argv for warp put according to PLAN_v1 §8.2.
func BuildWarpPutArgs(cfg *config.Config, benchdataPrefix string) ([]string, error) {
	hosts, useTLS, err := FormatEndpoints(cfg.S3Endpoints)
	if err != nil {
		return nil, err
	}

	args := append([]string{}, cfg.WarpCmd...)
	args = append(args,
		"get",
		"--host", hosts,
		"--host-select", "roundrobin",
	)
	if useTLS {
		args = append(args, "--tls")
	}
	args = append(args,
		"--lookup", "path",
		"--region", cfg.S3Region,
		"--bucket", cfg.Bucket,
		"--objects", strconv.FormatInt(cfg.ObjectCount, 10),
		"--obj.size", cfg.ObjectSize,
		"--concurrent", strconv.Itoa(cfg.PutConcurrent),
		"--duration", cfg.PutTailDuration,
		"--noclear",
		"--full",
		"--benchdata", benchdataPrefix,
	)
	return args, nil
}

// BuildWarpGetArgs formats argv for warp get according to PLAN_v1 §8.3.
func BuildWarpGetArgs(cfg *config.Config, benchdataPrefix string) ([]string, error) {
	hosts, useTLS, err := FormatEndpoints(cfg.S3Endpoints)
	if err != nil {
		return nil, err
	}

	args := append([]string{}, cfg.WarpCmd...)
	args = append(args,
		"get",
		"--host", hosts,
		"--host-select", "roundrobin",
	)
	if useTLS {
		args = append(args, "--tls")
	}
	args = append(args,
		"--lookup", "path",
		"--region", cfg.S3Region,
		"--bucket", cfg.Bucket,
		"--list-existing",
		"--concurrent", strconv.Itoa(cfg.GetConcurrent),
		"--duration", cfg.GetDuration,
		"--noclear",
		"--full",
		"--benchdata", benchdataPrefix,
	)
	return args, nil
}

// GetWarpEnv returns WARP_ACCESS_KEY and WARP_SECRET_KEY environment variables.
func GetWarpEnv() ([]string, error) {
	ak := os.Getenv("WARP_ACCESS_KEY")
	if ak == "" {
		ak = os.Getenv("AWS_ACCESS_KEY_ID")
	}
	sk := os.Getenv("WARP_SECRET_KEY")
	if sk == "" {
		sk = os.Getenv("AWS_SECRET_ACCESS_KEY")
	}
	if ak == "" || sk == "" {
		return nil, fmt.Errorf("missing S3 credentials: AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY (or WARP_*) must be set")
	}
	return []string{
		"WARP_ACCESS_KEY=" + ak,
		"WARP_SECRET_KEY=" + sk,
	}, nil
}

// LocateBenchdataFile finds the actual benchdata file created by warp.
func LocateBenchdataFile(prefix string) (string, error) {
	candidates := []string{
		prefix + ".csv.zst",
		prefix + ".csv",
		prefix,
	}
	for _, c := range candidates {
		if _, err := os.Stat(c); err == nil {
			return c, nil
		}
	}
	// Also check if warp created a file with glob
	matches, err := filepath.Glob(prefix + "*")
	if err == nil && len(matches) > 0 {
		return matches[0], nil
	}
	return "", fmt.Errorf("benchdata file not found for prefix %s", prefix)
}

type S3Lister interface {
	ListAllObjects(ctx context.Context, bucket string) ([]BucketObject, error)
}

type BucketObject struct {
	Key          string `json:"key"`
	StorageClass string `json:"storage_class"`
	Size         int64  `json:"size"`
}

type DefaultS3Lister struct {
	client *s3.Client
}

func NewDefaultS3Lister(endpoint, region, ak, sk string) *DefaultS3Lister {
	cfg := aws.Config{
		Region: region,
		Credentials: credentials.NewStaticCredentialsProvider(ak, sk, ""),
	}
	client := s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(endpoint)
		o.UsePathStyle = true
	})
	return &DefaultS3Lister{client: client}
}

func (l *DefaultS3Lister) ListAllObjects(ctx context.Context, bucket string) ([]BucketObject, error) {
	var objects []BucketObject
	var token *string
	for {
		out, err := l.client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
			Bucket:            aws.String(bucket),
			ContinuationToken: token,
		})
		if err != nil {
			return nil, err
		}
		for _, item := range out.Contents {
			sc := "STANDARD"
			if item.StorageClass != "" {
				sc = string(item.StorageClass)
			}
			objects = append(objects, BucketObject{
				Key:          aws.ToString(item.Key),
				StorageClass: sc,
				Size:         aws.ToInt64(item.Size),
			})
		}
		if out.IsTruncated != nil && *out.IsTruncated && out.NextContinuationToken != nil {
			token = out.NextContinuationToken
		} else {
			break
		}
	}
	return objects, nil
}

// RunPut executes the warp put phase according to PLAN_v1 §8.2.
func RunPut(ctx context.Context, cfg *config.Config, runDir string, r *runner.Runner, rec *phases.Recorder, lister S3Lister, daySeconds int64) error {
	putDir := filepath.Join(runDir, "warp", "put")
	if err := os.MkdirAll(putDir, 0o755); err != nil {
		return err
	}

	benchdataPrefix := filepath.Join(putDir, "warp-put")
	args, err := BuildWarpPutArgs(cfg, benchdataPrefix)
	if err != nil {
		return err
	}

	env, err := GetWarpEnv()
	if err != nil {
		return err
	}

	if err := rec.StartPhase("put"); err != nil {
		return err
	}
	putStart := time.Now().UTC()

	stdoutFile, err := os.Create(filepath.Join(putDir, "stdout.log"))
	if err != nil {
		return err
	}
	defer stdoutFile.Close()

	stderrFile, err := os.Create(filepath.Join(putDir, "stderr.log"))
	if err != nil {
		return err
	}
	defer stderrFile.Close()

	opts := runner.RunOpts{
		Env:           env,
		CaptureStdout: stdoutFile,
		CaptureStderr: stderrFile,
	}

	_, runErr := r.Run(ctx, "warp-put", args, opts)
	if runErr != nil {
		_ = rec.EndPhase("put", "FAILED")
		return fmt.Errorf("warp put failed: %w", runErr)
	}

	// Analyze benchdata
	benchdataFile, err := LocateBenchdataFile(benchdataPrefix)
	if err == nil {
		analyzeArgs := append([]string{}, cfg.WarpCmd...)
		analyzeArgs = append(analyzeArgs, "analyze", "--json", benchdataFile)
		analyzeRes, err := r.Run(ctx, "warp-analyze-put", analyzeArgs)
		if err == nil {
			_ = os.WriteFile(filepath.Join(putDir, "analyze.json"), analyzeRes.Stdout, 0o644)
		}
	}

	// Listing validation
	if lister != nil {
		objs, err := lister.ListAllObjects(ctx, cfg.Bucket)
		if err != nil {
			_ = rec.EndPhase("put", "FAILED")
			return fmt.Errorf("listing bucket failed: %w", err)
		}

		type listingData struct {
			Total   int            `json:"total"`
			Objects []BucketObject `json:"objects"`
		}
		listBytes, _ := json.MarshalIndent(listingData{Total: len(objs), Objects: objs}, "", "  ")
		_ = os.WriteFile(filepath.Join(putDir, "listing.json"), listBytes, 0o644)

		if int64(len(objs)) != cfg.ObjectCount {
			_ = rec.EndPhase("put", "FAILED")
			return fmt.Errorf("listing object count %d != expected object_count %d", len(objs), cfg.ObjectCount)
		}
	}

	// Parse benchdata --full
	if benchdataFile != "" {
		records, err := warpdata.ParseBenchdataFile(benchdataFile)
		if err == nil {
			_ = warpdata.WriteOutputs(putDir, records, putStart, true, cfg.ObjectCount, daySeconds)
		}
	}

	if err := rec.EndPhase("put", "OK"); err != nil {
		return err
	}
	return nil
}

// RunGet executes the warp get phase according to PLAN_v1 §8.3.
func RunGet(ctx context.Context, cfg *config.Config, runDir string, r *runner.Runner, rec *phases.Recorder, daySeconds int64) error {
	getDir := filepath.Join(runDir, "warp", "get")
	if err := os.MkdirAll(getDir, 0o755); err != nil {
		return err
	}

	benchdataPrefix := filepath.Join(getDir, "warp-get")
	args, err := BuildWarpGetArgs(cfg, benchdataPrefix)
	if err != nil {
		return err
	}

	env, err := GetWarpEnv()
	if err != nil {
		return err
	}

	if err := rec.StartPhase("get"); err != nil {
		return err
	}
	getStart := time.Now().UTC()

	stdoutFile, err := os.Create(filepath.Join(getDir, "stdout.log"))
	if err != nil {
		return err
	}
	defer stdoutFile.Close()

	stderrFile, err := os.Create(filepath.Join(getDir, "stderr.log"))
	if err != nil {
		return err
	}
	defer stderrFile.Close()

	opts := runner.RunOpts{
		Env:           env,
		CaptureStdout: stdoutFile,
		CaptureStderr: stderrFile,
	}

	_, runErr := r.Run(ctx, "warp-get", args, opts)
	if runErr != nil {
		_ = rec.EndPhase("get", "FAILED")
		return fmt.Errorf("warp get failed: %w", runErr)
	}

	// Analyze benchdata
	benchdataFile, err := LocateBenchdataFile(benchdataPrefix)
	if err == nil {
		analyzeArgs := append([]string{}, cfg.WarpCmd...)
		analyzeArgs = append(analyzeArgs, "analyze", "--json", benchdataFile)
		analyzeRes, err := r.Run(ctx, "warp-analyze-get", analyzeArgs)
		if err == nil {
			_ = os.WriteFile(filepath.Join(getDir, "analyze.json"), analyzeRes.Stdout, 0o644)
		}
	}

	// Parse benchdata --full
	if benchdataFile != "" {
		records, err := warpdata.ParseBenchdataFile(benchdataFile)
		if err == nil {
			_ = warpdata.WriteOutputs(getDir, records, getStart, false, cfg.ObjectCount, daySeconds)
		}
	}

	if err := rec.EndPhase("get", "OK"); err != nil {
		return err
	}
	return nil
}
