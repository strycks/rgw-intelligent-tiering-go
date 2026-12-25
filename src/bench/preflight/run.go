// SPDX-License-Identifier: LGPL-2.1-or-later

package preflight

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/strycks/rgw-tiering-bench/config"
	"github.com/strycks/rgw-tiering-bench/prom"
	"github.com/strycks/rgw-tiering-bench/runner"
	"github.com/strycks/rgw-tiering-bench/secret"
	"github.com/strycks/rgw-tiering-bench/warp"
)

var nowFunc = time.Now

// SetNowFunc overrides the clock for GenerateRunID (for testing).
func SetNowFunc(fn func() time.Time) {
	nowFunc = fn
}

// ResetNowFunc restores the default clock for GenerateRunID.
func ResetNowFunc() {
	nowFunc = time.Now
}

// GenerateRunID creates a UTC run ID in the format YYYYMMDDTHHMMSSZ
func GenerateRunID() string {
	return nowFunc().UTC().Format("20060102T150405Z")
}

// BuildHostCmd constructs argv for running a command locally or over SSH.
func BuildHostCmd(cfg *config.Config, hostAddress string, argv []string) []string {
	if hostAddress == "local" || hostAddress == "127.0.0.1" || hostAddress == "localhost" {
		return argv
	}
	sshArgs := []string{"ssh"}
	sshArgs = append(sshArgs, cfg.SSH.Options...)
	userHost := hostAddress
	if cfg.SSH.User != "" {
		userHost = fmt.Sprintf("%s@%s", cfg.SSH.User, hostAddress)
	}
	sshArgs = append(sshArgs, userHost, strings.Join(argv, " "))
	return sshArgs
}

// CheckCephVersions validates that overall map is non-empty and every version string contains 18.2.5.
func CheckCephVersions(rawJSON []byte) error {
	var verMap map[string]map[string]int
	if err := json.Unmarshal(rawJSON, &verMap); err != nil {
		return fmt.Errorf("failed to parse ceph versions json: %w", err)
	}
	overall, ok := verMap["overall"]
	if !ok || len(overall) == 0 {
		return fmt.Errorf("ceph versions json missing or empty 'overall' map")
	}
	for daemonType, versions := range verMap {
		for vStr := range versions {
			if !strings.Contains(vStr, "18.2.5") {
				return fmt.Errorf("ceph daemon %s has unexpected version %q (expected 18.2.5)", daemonType, vStr)
			}
		}
	}
	return nil
}

type ImageCheck struct {
	Host              string  `json:"host"`
	Component         string  `json:"component"`
	ContainerID       string  `json:"container_id"`
	RunningImageID    string  `json:"running_image_id"`
	ProvenanceImageID *string `json:"provenance_image_id"`
	Matches           bool    `json:"matches"`
}

// ExecutePreflight runs the complete preflight phase according to FIX_v1 §4.4.
func ExecutePreflight(ctx context.Context, cfg *config.Config, r *runner.Runner, runID string, customChecker S3BucketChecker) error {
	runDir := filepath.Join(cfg.EvidenceRoot, runID)
	// 1. Evidence root run directory check
	if _, err := os.Stat(runDir); err == nil {
		return fmt.Errorf("run directory %q already exists", runDir)
	}
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		return fmt.Errorf("failed to create run directory: %w", err)
	}

	// 2. Credential check
	creds, err := warp.GetS3Credentials()
	if err != nil {
		return err
	}

	// Copy bench.json into config/bench.json
	cfgDir := filepath.Join(runDir, "config")
	if err := os.MkdirAll(cfgDir, 0o755); err != nil {
		return err
	}
	cfgData, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal config: %w", err)
	}
	if err := os.WriteFile(filepath.Join(cfgDir, "bench.json"), cfgData, 0o644); err != nil {
		return err
	}
	if cfg.System == "lifecycle" && cfg.LifecycleConfigFile != "" {
		if err := copyLifecycleConfigFile(cfg.LifecycleConfigFile, filepath.Join(cfgDir, "lifecycle.json")); err != nil {
			return err
		}
	}

	preDir := filepath.Join(runDir, "preflight")
	if err := os.MkdirAll(preDir, 0o755); err != nil {
		return err
	}

	// 3. Ceph versions and status commands
	cephPrefix := cfg.CephCmd
	cephVerCmd := append(append([]string{}, cephPrefix...), "ceph", "versions", "-f", "json")
	resVer, err := r.Run(ctx, "ceph-versions", cephVerCmd)
	if err != nil {
		return fmt.Errorf("ceph versions command failed: %w", err)
	}
	if err := os.WriteFile(filepath.Join(preDir, "ceph_versions.json"), resVer.Stdout, 0o644); err != nil {
		return fmt.Errorf("failed to save ceph_versions.json: %w", err)
	}
	if err := CheckCephVersions(resVer.Stdout); err != nil {
		return fmt.Errorf("ceph version check failed: %w", err)
	}

	saveCmds := []struct {
		name     string
		file     string
		argsTail []string
	}{
		{"ceph-status", "ceph_status.json", []string{"ceph", "-s", "-f", "json"}},
		{"ceph-health", "ceph_health.json", []string{"ceph", "health", "detail", "-f", "json"}},
		{"ceph-df", "ceph_df.json", []string{"ceph", "df", "-f", "json"}},
		{"ceph-pools", "ceph_pools.json", []string{"ceph", "osd", "pool", "ls", "detail", "-f", "json"}},
		{"rgw-placement", "rgw_placement.json", []string{"radosgw-admin", "zonegroup", "placement", "list"}},
	}
	for _, sc := range saveCmds {
		cmd := append(append([]string{}, cephPrefix...), sc.argsTail...)
		res, err := r.Run(ctx, sc.name, cmd)
		if err != nil {
			return fmt.Errorf("command %s failed: %w", sc.name, err)
		}
		if err := os.WriteFile(filepath.Join(preDir, sc.file), res.Stdout, 0o644); err != nil {
			return fmt.Errorf("failed to save %s: %w", sc.file, err)
		}
	}

	// 4. Host clock offsets
	clockOffsets := make(map[string]float64)
	for _, h := range cfg.Hosts {
		tBefore := time.Now().UTC()
		dateCmd := BuildHostCmd(cfg, h.Address, []string{"date", "+%s.%N"})
		resDate, err := r.Run(ctx, fmt.Sprintf("date-%s", h.Name), dateCmd)
		tAfter := time.Now().UTC()
		if err != nil {
			return fmt.Errorf("failed to get date from host %s: %w", h.Name, err)
		}
		dateStr := strings.TrimSpace(string(resDate.Stdout))
		hostSec, err := strconv.ParseFloat(dateStr, 64)
		if err != nil {
			return fmt.Errorf("failed to parse host %s date output %q: %w", h.Name, dateStr, err)
		}
		midSec := float64(tBefore.UnixNano()+tAfter.UnixNano()) / 2.0 / 1e9
		clockOffsets[h.Name] = hostSec - midSec
	}

	if cfg.System == "lifecycle" {
		return runLifecyclePreflight(ctx, cfg, r, runID, customChecker, runDir, preDir, cfgDir, cephPrefix, creds, clockOffsets)
	}

	// 5. Container inspect
	type InspectState struct {
		Running   bool      `json:"Running"`
		StartedAt time.Time `json:"StartedAt"`
	}
	type InspectContainer struct {
		ID           string       `json:"Id"`
		Image        string       `json:"Image"`
		RestartCount int          `json:"RestartCount"`
		State        InspectState `json:"State"`
		HostConfig   struct {
			LogConfig struct {
				Type   string            `json:"Type"`
				Config map[string]string `json:"Config"`
			} `json:"LogConfig"`
		} `json:"HostConfig"`
	}

	nowUTC := nowFunc().UTC()
	type containerInfo struct {
		host  string
		comp  string
		cData InspectContainer
	}
	var inspectedContainers []containerInfo

	for _, h := range cfg.Hosts {
		hostContDir := filepath.Join(preDir, "containers", h.Name)
		if err := os.MkdirAll(hostContDir, 0o755); err != nil {
			return err
		}
		for _, comp := range h.Components {
			cName := "rgw-tiering-" + comp
			inspectCmd := BuildHostCmd(cfg, h.Address, append(append([]string{}, cfg.DockerCmd...), "inspect", cName))
			resInsp, err := r.Run(ctx, fmt.Sprintf("inspect-%s-%s", h.Name, comp), inspectCmd)
			if err != nil {
				return fmt.Errorf("failed to inspect container %s on %s: %w", cName, h.Name, err)
			}
			outPath := filepath.Join(hostContDir, cName+".json")
			if err := os.WriteFile(outPath, resInsp.Stdout, 0o644); err != nil {
				return fmt.Errorf("failed to save inspect output: %w", err)
			}
			var inspectList []InspectContainer
			if err := json.Unmarshal(resInsp.Stdout, &inspectList); err != nil || len(inspectList) == 0 {
				return fmt.Errorf("invalid inspect output for container %s on %s", cName, h.Name)
			}
			cData := inspectList[0]

			if !cData.State.Running {
				return fmt.Errorf("container %s on %s is not running", cName, h.Name)
			}
			if cData.RestartCount != 0 {
				return fmt.Errorf("container %s on %s has restarted (RestartCount=%d)", cName, h.Name, cData.RestartCount)
			}
			if cData.HostConfig.LogConfig.Type != "json-file" {
				return fmt.Errorf("container %s on %s does not use json-file log driver (uses %s)", cName, h.Name, cData.HostConfig.LogConfig.Type)
			}
			logCfg := cData.HostConfig.LogConfig.Config
			if logCfg["max-size"] == "" || logCfg["max-file"] == "" {
				return fmt.Errorf("container %s on %s uses json-file without max-size/max-file (unbounded log)", cName, h.Name)
			}
			if cfg.MaxContainerAgeS > 0 && !cData.State.StartedAt.IsZero() {
				age := nowUTC.Sub(cData.State.StartedAt)
				if age > time.Duration(cfg.MaxContainerAgeS)*time.Second {
					return fmt.Errorf("container %s on %s is too old (started %v ago, max %ds)", cName, h.Name, age, cfg.MaxContainerAgeS)
				}
			}
			inspectedContainers = append(inspectedContainers, containerInfo{
				host:  h.Name,
				comp:  comp,
				cData: cData,
			})
		}
	}

	// 6. Provenance (F-D6)
	provRaw, err := os.ReadFile(cfg.ProvenanceFile)
	if err != nil {
		return fmt.Errorf("failed to read provenance file %q: %w", cfg.ProvenanceFile, err)
	}
	var provParsed map[string]any
	if err := json.Unmarshal(provRaw, &provParsed); err != nil {
		return fmt.Errorf("failed to parse provenance file %q: %w", cfg.ProvenanceFile, err)
	}
	// Copy provenance.json verbatim
	if err := os.WriteFile(filepath.Join(runDir, "provenance.json"), provRaw, 0o644); err != nil {
		return fmt.Errorf("failed to copy provenance.json: %w", err)
	}

	// Build images check list
	provImages, _ := provParsed["images"].(map[string]any)
	var imageChecks []ImageCheck
	for _, ci := range inspectedContainers {
		var provImageID *string
		matches := false
		if provImages != nil {
			if compEntry, ok := provImages[ci.comp].(map[string]any); ok {
				if idVal, ok := compEntry["image_id"].(string); ok && idVal != "" {
					provImageID = &idVal
					// Exact string equality comparison
					matches = (ci.cData.Image == idVal)
				}
			}
		}

		if !matches {
			pStr := "null"
			if provImageID != nil {
				pStr = *provImageID
			}
			fmt.Fprintf(os.Stderr, "WARNING: image ID mismatch for %s on %s: running %s != provenance %s\n", ci.comp, ci.host, ci.cData.Image, pStr)
		}

		imageChecks = append(imageChecks, ImageCheck{
			Host:              ci.host,
			Component:         ci.comp,
			ContainerID:       ci.cData.ID,
			RunningImageID:    ci.cData.Image,
			ProvenanceImageID: provImageID,
			Matches:           matches,
		})
	}

	// 7. mode get
	agHosts := cfg.AgentHosts()
	if len(agHosts) == 0 {
		return fmt.Errorf("no agent host configured")
	}

	type hostDaySec struct {
		host string
		val  int64
	}
	var daySecList []hostDaySec

	for _, agHost := range agHosts {
		label := "agent-mode-get"
		if len(agHosts) >= 2 {
			label = fmt.Sprintf("agent-mode-get-%s", agHost.Name)
		}
		modeCmd := BuildHostCmd(cfg, agHost.Address, append(append([]string{}, cfg.DockerCmd...), "exec", "rgw-tiering-agent", "rgw-tiering-agent", "mode", "get", "--config", cfg.AgentConfigInContainer))
		resMode, err := r.Run(ctx, label, modeCmd)
		if err != nil {
			return fmt.Errorf("agent mode get command failed: %w", err)
		}
		var modeRes struct {
			DaySeconds int64 `json:"day_seconds"`
		}
		if err := json.Unmarshal(resMode.Stdout, &modeRes); err != nil {
			return fmt.Errorf("failed to parse agent mode get JSON: %w", err)
		}
		if modeRes.DaySeconds <= 0 {
			return fmt.Errorf("invalid day_seconds %d from agent mode get", modeRes.DaySeconds)
		}
		daySecList = append(daySecList, hostDaySec{host: agHost.Name, val: modeRes.DaySeconds})
	}

	for i := 1; i < len(daySecList); i++ {
		if daySecList[i].val != daySecList[0].val {
			var parts []string
			for _, item := range daySecList {
				parts = append(parts, fmt.Sprintf("%s=%d", item.host, item.val))
			}
			return fmt.Errorf("agents disagree on day_seconds: %s", strings.Join(parts, ", "))
		}
	}
	daySeconds := daySecList[0].val

	// 8. Copy config from containers & secret scan
	secScanner := secret.NewScanner()
	for _, h := range cfg.Hosts {
		hostCfgDir := filepath.Join(cfgDir, h.Name)
		if err := os.MkdirAll(hostCfgDir, 0o755); err != nil {
			return err
		}
		for _, comp := range h.Components {
			cName := "rgw-tiering-" + comp
			cfgPathInContainer := "/etc/rgw-tiering/" + comp + ".json"
			if comp == "agent" {
				cfgPathInContainer = cfg.AgentConfigInContainer
			} else if comp == "transitiond" {
				cfgPathInContainer = "/opt/rgw-tiering/transition/config.json"
			}
			catCmd := BuildHostCmd(cfg, h.Address, append(append([]string{}, cfg.DockerCmd...), "exec", cName, "cat", cfgPathInContainer))
			resCat, err := r.Run(ctx, fmt.Sprintf("cat-config-%s-%s", h.Name, comp), catCmd)
			if err != nil {
				return fmt.Errorf("failed to cat config for %s on %s: %w", cName, h.Name, err)
			}
			if len(strings.TrimSpace(string(resCat.Stdout))) == 0 {
				return fmt.Errorf("config for %s on %s is empty", cName, h.Name)
			}
			dstFile := filepath.Join(hostCfgDir, comp+".json")
			if err := os.WriteFile(dstFile, resCat.Stdout, 0o644); err != nil {
				return fmt.Errorf("failed to save config file: %w", err)
			}
			hits, unscannables, err := secScanner.ScanFile(dstFile)
			if err != nil || len(hits) > 0 || len(unscannables) > 0 {
				return fmt.Errorf("secret scan failed for container config %s on %s (hits: %v, unscannables: %v)", cName, h.Name, hits, unscannables)
			}
		}
	}

	// 8b. Agent shards check
	expectedShardCount := len(agHosts)
	type agentShardRecord struct {
		Host       string `json:"host"`
		ShardCount int    `json:"shard_count"`
		ShardIndex int    `json:"shard_index"`
	}
	var shardRecords []agentShardRecord
	seenShardIndexes := make(map[int]string) // index -> host

	for _, h := range agHosts {
		agentCfgFile := filepath.Join(cfgDir, h.Name, "agent.json")
		rawCfg, err := os.ReadFile(agentCfgFile)
		if err != nil {
			return fmt.Errorf("failed to read agent config for %s: %w", h.Name, err)
		}
		var parsed map[string]json.RawMessage
		if err := json.Unmarshal(rawCfg, &parsed); err != nil {
			return fmt.Errorf("failed to parse agent config for %s: %w", h.Name, err)
		}
		readShardInt := func(key string, def int) (int, error) {
			raw, ok := parsed[key]
			if !ok {
				return def, nil
			}
			var v int
			if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) || json.Unmarshal(raw, &v) != nil {
				return 0, fmt.Errorf("agent %s has invalid %s: must be a JSON integer", h.Name, key)
			}
			return v, nil
		}
		shardCount, err := readShardInt("agent_shard_count", 1)
		if err != nil {
			return err
		}
		shardIndex, err := readShardInt("agent_shard_index", 0)
		if err != nil {
			return err
		}

		if shardCount != expectedShardCount {
			return fmt.Errorf("agent %s has agent_shard_count %d, expected %d (number of agent hosts)", h.Name, shardCount, expectedShardCount)
		}
		if shardIndex < 0 || shardIndex >= shardCount {
			return fmt.Errorf("agent %s has agent_shard_index %d outside [0,%d)", h.Name, shardIndex, shardCount)
		}
		if prevHost, exists := seenShardIndexes[shardIndex]; exists {
			return fmt.Errorf("agents %s and %s share agent_shard_index %d", prevHost, h.Name, shardIndex)
		}
		seenShardIndexes[shardIndex] = h.Name

		shardRecords = append(shardRecords, agentShardRecord{
			Host:       h.Name,
			ShardCount: shardCount,
			ShardIndex: shardIndex,
		})
	}

	shardsBytes, err := json.MarshalIndent(shardRecords, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal agent_shards.json: %w", err)
	}
	if err := os.WriteFile(filepath.Join(preDir, "agent_shards.json"), shardsBytes, 0o644); err != nil {
		return fmt.Errorf("failed to save agent_shards.json: %w", err)
	}

	// 9. Bucket check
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

	// 9b. Bucket lifecycle check (PLAN_v1 §5.1, §5.2)
	lcPath := filepath.Join(preDir, "bucket_lifecycle.json")
	lcConfig, lcPresent, lcErr := checker.GetBucketLifecycle(ctx, cfg.Bucket)
	if lcErr != nil {
		out := BucketLifecycleOutput{
			Present: nil,
			Error:   lcErr.Error(),
		}
		outData, err := json.MarshalIndent(out, "", "  ")
		if err != nil {
			return fmt.Errorf("failed to marshal bucket_lifecycle.json: %w", err)
		}
		if err := os.WriteFile(lcPath, outData, 0o644); err != nil {
			return fmt.Errorf("failed to save bucket_lifecycle.json: %w", err)
		}
		return fmt.Errorf("failed to get bucket lifecycle configuration: %w", lcErr)
	}

	if lcPresent {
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
		if cfg.System == "agent" {
			return fmt.Errorf("bucket %q has active lifecycle configuration; agent requires bucket with no lifecycle", cfg.Bucket)
		}
	} else {
		bFalse := false
		out := BucketLifecycleOutput{
			Present: &bFalse,
		}
		outData, err := json.MarshalIndent(out, "", "  ")
		if err != nil {
			return fmt.Errorf("failed to marshal bucket_lifecycle.json: %w", err)
		}
		if err := os.WriteFile(lcPath, outData, 0o644); err != nil {
			return fmt.Errorf("failed to save bucket_lifecycle.json: %w", err)
		}
	}

	// 10. Warp version check & Prometheus availability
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

	daySecondsSource := "agent_mode_get"
	if cfg.System == "lifecycle" {
		daySecondsSource = "rgw_lc_debug_interval"
	}

	// 11. Write manifest.json atomically
	manifest := map[string]any{
		"run_id":          runID,
		"tool_version":    "1.0.0",
		"start_time":      time.Now().UTC().Format(time.RFC3339Nano),
		"bucket":          cfg.Bucket,
		"day_seconds":     daySeconds,
		"object_count":    cfg.ObjectCount,
		"object_size":     cfg.ObjectSize,
		"configuration":   cfg,
		"clock_offsets_s": clockOffsets,
		"images":          imageChecks,
		"provenance":      provParsed,
		"warnings":        []any{},
	}
	manifest["system"] = cfg.System
	manifest["day_seconds_source"] = daySecondsSource
	mBytes, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal manifest: %w", err)
	}
	tmpManifest := filepath.Join(runDir, fmt.Sprintf("manifest.json.tmp.%d", os.Getpid()))
	if err := os.WriteFile(tmpManifest, mBytes, 0o644); err != nil {
		return fmt.Errorf("failed to write temp manifest: %w", err)
	}
	manifestPath := filepath.Join(runDir, "manifest.json")
	if err := os.Rename(tmpManifest, manifestPath); err != nil {
		var rerr error = fmt.Errorf("failed to save manifest.json: %w", err)
		if remErr := os.Remove(tmpManifest); remErr != nil && !errors.Is(remErr, fs.ErrNotExist) {
			rerr = errors.Join(rerr, fmt.Errorf("remove %s: %w", tmpManifest, remErr))
		}
		return rerr
	}

	return nil
}
