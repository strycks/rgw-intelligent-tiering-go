// SPDX-License-Identifier: LGPL-2.1-or-later

package warp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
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
)

type Credentials struct {
	AccessKeyID     string
	SecretAccessKey string
}

// GetS3Credentials reads AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY from process environment.
// Returns a config.ConfigError (exit 2) if missing or empty.
func GetS3Credentials() (Credentials, error) {
	ak := os.Getenv("AWS_ACCESS_KEY_ID")
	sk := os.Getenv("AWS_SECRET_ACCESS_KEY")
	if ak == "" || sk == "" {
		return Credentials{}, &config.ConfigError{
			Err: fmt.Errorf("missing S3 credentials: AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY must be set in process environment"),
		}
	}
	return Credentials{AccessKeyID: ak, SecretAccessKey: sk}, nil
}

// GetWarpEnv returns WARP_ACCESS_KEY and WARP_SECRET_KEY environment variables derived only from AWS credentials.
func GetWarpEnv() ([]string, error) {
	creds, err := GetS3Credentials()
	if err != nil {
		return nil, err
	}
	return []string{
		"WARP_ACCESS_KEY=" + creds.AccessKeyID,
		"WARP_SECRET_KEY=" + creds.SecretAccessKey,
	}, nil
}

// UpdateManifest updates manifest.json atomically using a temporary file.
func UpdateManifest(runDir string, updateFn func(m map[string]any) error) error {
	mPath := filepath.Join(runDir, "manifest.json")
	data, err := os.ReadFile(mPath)
	if err != nil {
		return fmt.Errorf("failed to read manifest %s: %w", mPath, err)
	}
	var m map[string]any
	if err := json.Unmarshal(data, &m); err != nil {
		return fmt.Errorf("failed to unmarshal manifest: %w", err)
	}
	if err := updateFn(m); err != nil {
		return err
	}
	outData, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal manifest: %w", err)
	}
	tmpPath := filepath.Join(runDir, fmt.Sprintf("manifest.json.tmp.%d", os.Getpid()))
	if err := os.WriteFile(tmpPath, outData, 0o644); err != nil {
		return fmt.Errorf("failed to write temp manifest: %w", err)
	}
	if err := os.Rename(tmpPath, mPath); err != nil {
		rmErr := os.Remove(tmpPath)
		if rmErr != nil && !errors.Is(rmErr, fs.ErrNotExist) {
			return errors.Join(fmt.Errorf("failed to rename temp manifest: %w", err), rmErr)
		}
		return fmt.Errorf("failed to rename temp manifest: %w", err)
	}
	return nil
}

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
		Region:      region,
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

func failPhase(rec *phases.Recorder, phase string, origErr error) error {
	endErr := rec.EndPhase(phase, "FAILED")
	if endErr != nil {
		return errors.Join(origErr, endErr)
	}
	return origErr
}

// RunPut executes the warp put phase according to FIX_v1 §4.5 and FIX_v2 §2.4.
func RunPut(ctx context.Context, cfg *config.Config, runDir string, r *runner.Runner, rec *phases.Recorder, lister S3Lister) error {
	// 1. Credentials checked before call; manifest.json must exist
	mPath := filepath.Join(runDir, "manifest.json")
	if _, err := os.Stat(mPath); err != nil {
		return fmt.Errorf("manifest.json missing in run dir: %w", err)
	}

	putDir := filepath.Join(runDir, "warp", "put")
	if entries, err := os.ReadDir(putDir); err == nil && len(entries) > 0 {
		return fmt.Errorf("warp/put directory already exists and is non-empty")
	}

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

	// 2. Start phase put
	if err := rec.StartPhase("put"); err != nil {
		return err
	}

	stdoutFile, err := os.Create(filepath.Join(putDir, "stdout.log"))
	if err != nil {
		return failPhase(rec, "put", err)
	}
	defer stdoutFile.Close()

	stderrFile, err := os.Create(filepath.Join(putDir, "stderr.log"))
	if err != nil {
		return failPhase(rec, "put", err)
	}
	defer stderrFile.Close()

	opts := runner.RunOpts{
		Env:           env,
		CaptureStdout: stdoutFile,
		CaptureStderr: stderrFile,
	}

	resPut, runErr := r.Run(ctx, "warp-put", args, opts)
	_ = resPut
	if runErr != nil {
		return failPhase(rec, "put", fmt.Errorf("warp put failed: %w", runErr))
	}

	// 3. Benchdata file must exist exactly as <run>/warp/put/warp-put.csv.zst
	benchdataFile := filepath.Join(putDir, "warp-put.csv.zst")
	if _, err := os.Stat(benchdataFile); err != nil {
		return failPhase(rec, "put", fmt.Errorf("benchdata file not found: %s", benchdataFile))
	}

	// 4. warp analyze --json per FIX_v2 §2.4
	analyzeArgs := append([]string{}, cfg.WarpCmd...)
	analyzeArgs = append(analyzeArgs, "analyze", "--json", benchdataFile)
	analyzeRes, analyzeErr := r.Run(ctx, "warp-analyze-put", analyzeArgs)
	if analyzeRes == nil {
		return failPhase(rec, "put", fmt.Errorf("failed to run warp analyze: %w", analyzeErr))
	}
	if analyzeErr != nil {
		transcriptPath := analyzeRes.TranscriptFile
		if transcriptPath == "" {
			return failPhase(rec, "put", fmt.Errorf("analyze transcript path is empty"))
		}
		warnMsg := fmt.Sprintf("warp analyze failed: %v", analyzeErr)
		fmt.Fprintf(os.Stderr, "WARNING: %s\n", warnMsg)
		if err := UpdateManifest(runDir, func(m map[string]any) error {
			var warnings []any
			if w, ok := m["warnings"].([]any); ok {
				warnings = w
			}
			warnings = append(warnings, map[string]any{
				"phase":      "put",
				"warning":    "warp analyze failed",
				"transcript": transcriptPath,
			})
			m["warnings"] = warnings
			return nil
		}); err != nil {
			return failPhase(rec, "put", fmt.Errorf("failed to update manifest with analyze warning: %w", err))
		}
	} else {
		analyzePath := filepath.Join(putDir, "analyze.json")
		tmpAnalyze := filepath.Join(putDir, fmt.Sprintf(".analyze.json.tmp-%d", os.Getpid()))
		if err := os.WriteFile(tmpAnalyze, analyzeRes.Stdout, 0o644); err != nil {
			return failPhase(rec, "put", fmt.Errorf("failed to write %s: %w", tmpAnalyze, err))
		}
		if err := os.Rename(tmpAnalyze, analyzePath); err != nil {
			rmErr := os.Remove(tmpAnalyze)
			if rmErr != nil && !errors.Is(rmErr, fs.ErrNotExist) {
				return failPhase(rec, "put", errors.Join(fmt.Errorf("failed to publish %s: %w", analyzePath, err), rmErr))
			}
			return failPhase(rec, "put", fmt.Errorf("failed to publish %s: %w", analyzePath, err))
		}
	}

	// 5. Full bucket listing (mandatory)
	if lister == nil {
		return failPhase(rec, "put", fmt.Errorf("s3 lister dependency is required"))
	}

	tsStart := time.Now().UTC()
	objs, err := lister.ListAllObjects(ctx, cfg.Bucket)
	tsEnd := time.Now().UTC()
	if err != nil {
		return failPhase(rec, "put", fmt.Errorf("listing bucket failed: %w", err))
	}

	classes := make(map[string]int64)
	for _, o := range objs {
		classes[o.StorageClass]++
	}
	total := int64(len(objs))

	listingData := map[string]any{
		"ts_start": tsStart,
		"ts_end":   tsEnd,
		"total":    total,
		"classes":  classes,
	}
	listBytes, err := json.MarshalIndent(listingData, "", "  ")
	if err != nil {
		return failPhase(rec, "put", fmt.Errorf("failed to marshal listing: %w", err))
	}
	if err := os.WriteFile(filepath.Join(putDir, "listing.json"), listBytes, 0o644); err != nil {
		return failPhase(rec, "put", fmt.Errorf("failed to write listing.json: %w", err))
	}

	if total != cfg.ObjectCount {
		return failPhase(rec, "put", fmt.Errorf("listing object count %d != expected object_count %d", total, cfg.ObjectCount))
	}

	// Update manifest with n_observed = total
	if err := UpdateManifest(runDir, func(m map[string]any) error {
		m["n_observed"] = total
		return nil
	}); err != nil {
		return failPhase(rec, "put", fmt.Errorf("failed to update manifest with n_observed: %w", err))
	}

	// 6. Phase put end OK
	if err := rec.EndPhase("put", "OK"); err != nil {
		return err
	}
	return nil
}

// RunGet executes the warp get phase according to FIX_v1 §4.6 and FIX_v2 §2.4.
func RunGet(ctx context.Context, cfg *config.Config, runDir string, r *runner.Runner, rec *phases.Recorder) error {
	// 1. Credentials checked before call; manifest.json must exist
	mPath := filepath.Join(runDir, "manifest.json")
	if _, err := os.Stat(mPath); err != nil {
		return fmt.Errorf("manifest.json missing in run dir: %w", err)
	}

	getDir := filepath.Join(runDir, "warp", "get")
	if entries, err := os.ReadDir(getDir); err == nil && len(entries) > 0 {
		return fmt.Errorf("warp/get directory already exists and is non-empty")
	}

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

	// 2. Start phase get
	if err := rec.StartPhase("get"); err != nil {
		return err
	}

	stdoutFile, err := os.Create(filepath.Join(getDir, "stdout.log"))
	if err != nil {
		return failPhase(rec, "get", err)
	}
	defer stdoutFile.Close()

	stderrFile, err := os.Create(filepath.Join(getDir, "stderr.log"))
	if err != nil {
		return failPhase(rec, "get", err)
	}
	defer stderrFile.Close()

	opts := runner.RunOpts{
		Env:           env,
		CaptureStdout: stdoutFile,
		CaptureStderr: stderrFile,
	}

	resGet, runErr := r.Run(ctx, "warp-get", args, opts)
	_ = resGet
	if runErr != nil {
		return failPhase(rec, "get", fmt.Errorf("warp get failed: %w", runErr))
	}

	// 3. Benchdata file must exist exactly as <run>/warp/get/warp-get.csv.zst
	benchdataFile := filepath.Join(getDir, "warp-get.csv.zst")
	if _, err := os.Stat(benchdataFile); err != nil {
		return failPhase(rec, "get", fmt.Errorf("benchdata file not found: %s", benchdataFile))
	}

	// 4. warp analyze --json per FIX_v2 §2.4
	analyzeArgs := append([]string{}, cfg.WarpCmd...)
	analyzeArgs = append(analyzeArgs, "analyze", "--json", benchdataFile)
	analyzeRes, analyzeErr := r.Run(ctx, "warp-analyze-get", analyzeArgs)
	if analyzeRes == nil {
		return failPhase(rec, "get", fmt.Errorf("failed to run warp analyze: %w", analyzeErr))
	}
	if analyzeErr != nil {
		transcriptPath := analyzeRes.TranscriptFile
		if transcriptPath == "" {
			return failPhase(rec, "get", fmt.Errorf("analyze transcript path is empty"))
		}
		warnMsg := fmt.Sprintf("warp analyze failed: %v", analyzeErr)
		fmt.Fprintf(os.Stderr, "WARNING: %s\n", warnMsg)
		if err := UpdateManifest(runDir, func(m map[string]any) error {
			var warnings []any
			if w, ok := m["warnings"].([]any); ok {
				warnings = w
			}
			warnings = append(warnings, map[string]any{
				"phase":      "get",
				"warning":    "warp analyze failed",
				"transcript": transcriptPath,
			})
			m["warnings"] = warnings
			return nil
		}); err != nil {
			return failPhase(rec, "get", fmt.Errorf("failed to update manifest with analyze warning: %w", err))
		}
	} else {
		analyzePath := filepath.Join(getDir, "analyze.json")
		tmpAnalyze := filepath.Join(getDir, fmt.Sprintf(".analyze.json.tmp-%d", os.Getpid()))
		if err := os.WriteFile(tmpAnalyze, analyzeRes.Stdout, 0o644); err != nil {
			return failPhase(rec, "get", fmt.Errorf("failed to write %s: %w", tmpAnalyze, err))
		}
		if err := os.Rename(tmpAnalyze, analyzePath); err != nil {
			rmErr := os.Remove(tmpAnalyze)
			if rmErr != nil && !errors.Is(rmErr, fs.ErrNotExist) {
				return failPhase(rec, "get", errors.Join(fmt.Errorf("failed to publish %s: %w", analyzePath, err), rmErr))
			}
			return failPhase(rec, "get", fmt.Errorf("failed to publish %s: %w", analyzePath, err))
		}
	}

	// 5. Phase get end OK (no listing step)
	if err := rec.EndPhase("get", "OK"); err != nil {
		return err
	}
	return nil
}
