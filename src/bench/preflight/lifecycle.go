package preflight

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/strycks/rgw-tiering-bench/config"
	"github.com/strycks/rgw-tiering-bench/prom"
	"github.com/strycks/rgw-tiering-bench/runner"
	"github.com/strycks/rgw-tiering-bench/warp"
)

var lcOptions = []string{
	"rgw_lc_debug_interval",
	"rgw_lc_max_worker",
	"rgw_lc_max_wp_worker",
	"rgw_lc_max_objs",
	"rgw_lifecycle_work_time",
	"rgw_lc_lock_max_time",
}

func copyLifecycleConfigFile(src, dst string) error {
	data, err := os.ReadFile(src)
	if err != nil {
		return fmt.Errorf("failed to read lifecycle_config_file %q: %w", src, err)
	}
	if err := os.WriteFile(dst, data, 0o644); err != nil {
		return fmt.Errorf("failed to copy lifecycle config to %q: %w", dst, err)
	}
	return nil
}

func diffLifecycleConfig(expected, actual *config.LifecycleConfig) error {
	if expected == nil || actual == nil {
		return fmt.Errorf("one of lifecycle configurations is nil")
	}
	if expected.ID != actual.ID {
		return fmt.Errorf("ID mismatch: expected %q, got %q", expected.ID, actual.ID)
	}
	if expected.Status != actual.Status {
		return fmt.Errorf("Status mismatch: expected %q, got %q", expected.Status, actual.Status)
	}
	if expected.Prefix != actual.Prefix {
		return fmt.Errorf("Prefix mismatch: expected %q, got %q", expected.Prefix, actual.Prefix)
	}
	if len(expected.Transitions) != len(actual.Transitions) {
		return fmt.Errorf("Transitions count mismatch: expected %d, got %d", len(expected.Transitions), len(actual.Transitions))
	}
	for i := range expected.Transitions {
		et := expected.Transitions[i]
		at := actual.Transitions[i]
		if et.Days != at.Days {
			return fmt.Errorf("Transitions[%d].Days mismatch: expected %d, got %d", i, et.Days, at.Days)
		}
		if et.StorageClass != at.StorageClass {
			return fmt.Errorf("Transitions[%d].StorageClass mismatch: expected %q, got %q", i, et.StorageClass, at.StorageClass)
		}
	}
	return nil
}

func runLifecyclePreflight(
	ctx context.Context,
	cfg *config.Config,
	r *runner.Runner,
	runID string,
	customChecker S3BucketChecker,
	runDir string,
	preDir string,
	cfgDir string,
	cephPrefix []string,
	creds warp.Credentials,
	clockOffsets map[string]float64,
) error {
	_ = cfgDir
	// 5.3.1. Check no tiering containers running on each host
	for _, h := range cfg.Hosts {
		hostContDir := filepath.Join(preDir, "containers", h.Name)
		if err := os.MkdirAll(hostContDir, 0o755); err != nil {
			return err
		}
		dockerPsCmd := BuildHostCmd(cfg, h.Address, append(append([]string{}, cfg.DockerCmd...), "ps", "--filter", "name=^rgw-tiering-", "--format", "{{.Names}}"))
		resPs, err := r.Run(ctx, fmt.Sprintf("docker-ps-%s", h.Name), dockerPsCmd)
		if err != nil {
			return fmt.Errorf("docker ps failed on %s: %w", h.Name, err)
		}
		psOutPath := filepath.Join(hostContDir, "docker_ps.txt")
		if err := os.WriteFile(psOutPath, resPs.Stdout, 0o644); err != nil {
			return fmt.Errorf("failed to save docker_ps.txt: %w", err)
		}
		trimmed := strings.TrimSpace(string(resPs.Stdout))
		if trimmed != "" {
			return fmt.Errorf("tiering containers are currently running on %s: %s", h.Name, trimmed)
		}
	}

	// 5.3.2. Check no Lua postrequest script
	scriptGetCmd := append(append([]string{}, cephPrefix...), "radosgw-admin", "script", "get", "--context=postrequest")
	resScript, scriptErr := r.Run(ctx, "rgw-script-get", scriptGetCmd, runner.RunOpts{AllowExitCodes: []int{0, 1, 2, 22}})
	if resScript == nil {
		return fmt.Errorf("failed to run rgw-script-get: %w", scriptErr)
	}
	scriptRecord := struct {
		ExitCode int    `json:"exit_code"`
		Stdout   string `json:"stdout"`
	}{
		ExitCode: resScript.ExitCode,
		Stdout:   string(resScript.Stdout),
	}
	scriptRecordData, err := json.MarshalIndent(scriptRecord, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal rgw_script_postrequest.json: %w", err)
	}
	if err := os.WriteFile(filepath.Join(preDir, "rgw_script_postrequest.json"), scriptRecordData, 0o644); err != nil {
		return fmt.Errorf("failed to save rgw_script_postrequest.json: %w", err)
	}
	var matchErr error
	if resScript.ExitCode != 0 || strings.TrimSpace(string(resScript.Stdout)) != "no script exists for context: postrequest" {
		matchErr = fmt.Errorf("unexpected rgw script postrequest state (exit %d, stdout %q)", resScript.ExitCode, strings.TrimSpace(string(resScript.Stdout)))
	}
	if scriptErr != nil {
		if matchErr != nil {
			return errors.Join(scriptErr, matchErr)
		}
		return scriptErr
	}
	if matchErr != nil {
		return matchErr
	}

	// 5.3.3. RGW LC config check
	lcConfigMap := make(map[string]map[string]string)
	var expectedDaySeconds int64 = -1
	for _, who := range cfg.RgwDaemons {
		lcConfigMap[who] = make(map[string]string)
		for _, opt := range lcOptions {
			cfgCmd := append(append([]string{}, cephPrefix...), "ceph", "config", "show", who, opt)
			resCfg, err := r.Run(ctx, fmt.Sprintf("rgw-config-%s-%s", who, opt), cfgCmd, runner.RunOpts{Timeout: 30 * time.Second})
			if err != nil {
				return fmt.Errorf("failed to get rgw config %s for %s: %w", opt, who, err)
			}
			if resCfg == nil || resCfg.ExitCode != 0 {
				return fmt.Errorf("failed to get rgw config %s for %s: non-zero exit code", opt, who)
			}
			val := strings.TrimSpace(string(resCfg.Stdout))
			lcConfigMap[who][opt] = val

			if opt == "rgw_lc_debug_interval" {
				sec, pErr := strconv.ParseInt(val, 10, 64)
				if pErr != nil || sec <= 0 {
					return fmt.Errorf("invalid rgw_lc_debug_interval %q for daemon %s: must be integer > 0", val, who)
				}
				if expectedDaySeconds == -1 {
					expectedDaySeconds = sec
				} else if sec != expectedDaySeconds {
					return fmt.Errorf("mismatched rgw_lc_debug_interval between daemons: %d != %d", sec, expectedDaySeconds)
				}
			}
		}
	}
	lcConfigData, err := json.MarshalIndent(lcConfigMap, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal rgw_lc_config.json: %w", err)
	}
	if err := os.WriteFile(filepath.Join(preDir, "rgw_lc_config.json"), lcConfigData, 0o644); err != nil {
		return fmt.Errorf("failed to save rgw_lc_config.json: %w", err)
	}
	daySeconds := expectedDaySeconds

	// Provenance
	var provParsed map[string]any
	if cfg.ProvenanceFile != "" {
		provRaw, err := os.ReadFile(cfg.ProvenanceFile)
		if err != nil {
			return fmt.Errorf("failed to read provenance file %q: %w", cfg.ProvenanceFile, err)
		}
		if err := json.Unmarshal(provRaw, &provParsed); err != nil {
			return fmt.Errorf("failed to parse provenance file %q: %w", cfg.ProvenanceFile, err)
		}
		if err := os.WriteFile(filepath.Join(runDir, "provenance.json"), provRaw, 0o644); err != nil {
			return fmt.Errorf("failed to copy provenance.json: %w", err)
		}
	} else {
		provParsed = map[string]any{}
	}

	// Bucket stats and empty/placement check
	bucketStatsCmd := append(append([]string{}, cephPrefix...), "radosgw-admin", "bucket", "stats", "--bucket", cfg.Bucket)
	resBucket, err := r.Run(ctx, "bucket-stats", bucketStatsCmd)
	if err != nil {
		return fmt.Errorf("bucket stats failed for %q: %w", cfg.Bucket, err)
	}
	if err := os.WriteFile(filepath.Join(preDir, "bucket_stats.json"), resBucket.Stdout, 0o644); err != nil {
		return fmt.Errorf("failed to save bucket_stats.json: %w", err)
	}

	var checker S3BucketChecker = customChecker
	if checker == nil {
		s3Client := DefaultS3Client(cfg.S3Endpoints[0], cfg.S3Region, creds.AccessKeyID, creds.SecretAccessKey)
		checker = NewDefaultS3BucketChecker(s3Client)
	}
	if err := CheckBucketPlacementAndEmpty(ctx, resBucket.Stdout, checker, cfg.Bucket); err != nil {
		return err
	}

	// 5.3.4. Bucket lifecycle check
	lcPath := filepath.Join(preDir, "bucket_lifecycle.json")
	lcConfig, lcPresent, lcErr := checker.GetBucketLifecycle(ctx, cfg.Bucket)
	if lcErr != nil {
		out := BucketLifecycleOutput{
			Present: nil,
			Error:   lcErr.Error(),
		}
		outData, errMarshal := json.MarshalIndent(out, "", "  ")
		if errMarshal != nil {
			return fmt.Errorf("failed to marshal bucket_lifecycle.json: %w", errMarshal)
		}
		if writeErr := os.WriteFile(lcPath, outData, 0o644); writeErr != nil {
			return fmt.Errorf("failed to save bucket_lifecycle.json: %w", writeErr)
		}
		return fmt.Errorf("failed to get bucket lifecycle configuration: %w", lcErr)
	}

	if !lcPresent {
		bFalse := false
		out := BucketLifecycleOutput{
			Present: &bFalse,
		}
		outData, errMarshal := json.MarshalIndent(out, "", "  ")
		if errMarshal != nil {
			return fmt.Errorf("failed to marshal bucket_lifecycle.json: %w", errMarshal)
		}
		if writeErr := os.WriteFile(lcPath, outData, 0o644); writeErr != nil {
			return fmt.Errorf("failed to save bucket_lifecycle.json: %w", writeErr)
		}
		return fmt.Errorf("bucket %q has no lifecycle configuration; lifecycle system requires active lifecycle", cfg.Bucket)
	}

	bTrue := true
	out := BucketLifecycleOutput{
		Present:       &bTrue,
		Configuration: lcConfig,
	}
	outData, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal bucket_lifecycle.json: %w", err)
	}
	if err := os.WriteFile(lcPath, outData, 0o644); err != nil {
		return fmt.Errorf("failed to save bucket_lifecycle.json: %w", err)
	}

	expectedLC := cfg.Lifecycle
	if expectedLC == nil && cfg.LifecycleConfigFile != "" {
		raw, readErr := os.ReadFile(cfg.LifecycleConfigFile)
		if readErr != nil {
			return fmt.Errorf("failed to read lifecycle_config_file %q: %w", cfg.LifecycleConfigFile, readErr)
		}
		parsedLC, parseErr := config.ParseLifecycleConfig(raw, cfg.StorageClasses, cfg.TargetStorageClass)
		if parseErr != nil {
			return fmt.Errorf("failed to parse lifecycle_config_file: %w", parseErr)
		}
		expectedLC = parsedLC
	}
	if err := diffLifecycleConfig(expectedLC, lcConfig); err != nil {
		return fmt.Errorf("bucket lifecycle does not match lifecycle_config_file: %w", err)
	}

	// 5.3.5. Extra information (rgw-lc-get, rgw-lc-list)
	lcGetCmd := append(append([]string{}, cephPrefix...), "radosgw-admin", "lc", "get", "--bucket", cfg.Bucket)
	resLcGet, err := r.Run(ctx, "rgw-lc-get", lcGetCmd)
	if err != nil {
		return fmt.Errorf("radosgw-admin lc get failed: %w", err)
	}
	if err := os.WriteFile(filepath.Join(preDir, "rgw_lc_get.json"), resLcGet.Stdout, 0o644); err != nil {
		return fmt.Errorf("failed to save rgw_lc_get.json: %w", err)
	}

	lcListCmd := append(append([]string{}, cephPrefix...), "radosgw-admin", "lc", "list")
	resLcList, err := r.Run(ctx, "rgw-lc-list", lcListCmd)
	if err != nil {
		return fmt.Errorf("radosgw-admin lc list failed: %w", err)
	}
	if err := os.WriteFile(filepath.Join(preDir, "rgw_lc_list.json"), resLcList.Stdout, 0o644); err != nil {
		return fmt.Errorf("failed to save rgw_lc_list.json: %w", err)
	}

	// Warp version check & Prometheus
	warpVerCmd := append(append([]string{}, cfg.WarpCmd...), "--version")
	resWarpVer, err := r.Run(ctx, "warp-version", warpVerCmd)
	if err != nil {
		return fmt.Errorf("failed to run warp --version: %w", err)
	}
	if err := CheckWarpVersion(string(resWarpVer.Stdout), cfg.WarpVersion); err != nil {
		return err
	}

	promDir := filepath.Join(runDir, "prometheus")
	promClient := prom.NewClient(cfg.PrometheusURL)
	queries, err := prom.LoadQueries()
	if err != nil {
		return fmt.Errorf("failed to load queries: %w", err)
	}
	if err := promClient.CheckAvailability(ctx, promDir, queries); err != nil {
		return fmt.Errorf("prometheus availability check failed: %w", err)
	}

	// Manifest write
	manifest := map[string]any{
		"run_id":             runID,
		"tool_version":       "1.0.0",
		"start_time":         time.Now().UTC().Format(time.RFC3339Nano),
		"bucket":             cfg.Bucket,
		"day_seconds":        daySeconds,
		"object_count":       cfg.ObjectCount,
		"object_size":        cfg.ObjectSize,
		"configuration":      cfg,
		"clock_offsets_s":    clockOffsets,
		"images":             []any{},
		"provenance":         provParsed,
		"warnings":           []any{},
		"system":             cfg.System,
		"day_seconds_source": "rgw_lc_debug_interval",
	}
	mBytes, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal manifest: %w", err)
	}
	tmpManifest := filepath.Join(runDir, fmt.Sprintf("manifest.json.tmp.%d", os.Getpid()))
	if err := os.WriteFile(tmpManifest, mBytes, 0o644); err != nil {
		return fmt.Errorf("failed to write tmp manifest: %w", err)
	}
	if err := os.Rename(tmpManifest, filepath.Join(runDir, "manifest.json")); err != nil {
		return fmt.Errorf("failed to rename manifest: %w", err)
	}

	return nil
}
