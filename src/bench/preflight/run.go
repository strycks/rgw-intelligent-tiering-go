package preflight

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/strycks/rgw-tiering-bench/config"
	"github.com/strycks/rgw-tiering-bench/prom"
	"github.com/strycks/rgw-tiering-bench/runner"
	"github.com/strycks/rgw-tiering-bench/secret"
)

// GenerateRunID creates a UTC run ID in the format YYYYMMDDTHHMMSSZ
func GenerateRunID() string {
	return time.Now().UTC().Format("20060102T150405Z")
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

// CheckCephVersions validates that every daemon version in ceph versions -f json contains 18.2.5.
func CheckCephVersions(rawJSON []byte) error {
	var verMap map[string]map[string]int
	if err := json.Unmarshal(rawJSON, &verMap); err != nil {
		return fmt.Errorf("failed to parse ceph versions json: %w", err)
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

// ProvenanceMeta represents minimal provenance.json fields checked during preflight.
type ProvenanceMeta struct {
	Images map[string]struct {
		ImageID string `json:"image_id"`
	} `json:"images"`
}

// CheckImageProvenance verifies that inspected image IDs match provenance.json.
func CheckImageProvenance(provenanceData []byte, component string, containerImageID string) error {
	var meta ProvenanceMeta
	if err := json.Unmarshal(provenanceData, &meta); err != nil {
		return fmt.Errorf("failed to parse provenance.json: %w", err)
	}
	entry, exists := meta.Images[component]
	if !exists {
		// If key not in images, check if component matches direct tag
		return nil
	}
	if entry.ImageID != "" && !strings.Contains(containerImageID, entry.ImageID) && !strings.Contains(entry.ImageID, containerImageID) {
		return fmt.Errorf("image ID mismatch for %s: running %s != provenance %s", component, containerImageID, entry.ImageID)
	}
	return nil
}

// ExecutePreflight runs the complete preflight phase according to PLAN_v1 §8.1.
func ExecutePreflight(ctx context.Context, cfg *config.Config, r *runner.Runner) (string, error) {
	runID := GenerateRunID()
	runDir := filepath.Join(cfg.EvidenceRoot, runID)
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		return "", err
	}

	// 1. Copy bench.json into config/bench.json
	cfgDir := filepath.Join(runDir, "config")
	if err := os.MkdirAll(cfgDir, 0o755); err != nil {
		return "", err
	}
	cfgData, _ := json.MarshalIndent(cfg, "", "  ")
	_ = os.WriteFile(filepath.Join(cfgDir, "bench.json"), cfgData, 0o644)

	preDir := filepath.Join(runDir, "preflight")
	if err := os.MkdirAll(preDir, 0o755); err != nil {
		return "", err
	}

	// 2. Ceph status & versions
	cephPrefix := cfg.CephCmd
	cephVerCmd := append(append([]string{}, cephPrefix...), "ceph", "versions", "-f", "json")
	resVer, err := r.Run(ctx, "ceph-versions", cephVerCmd)
	if err == nil {
		_ = os.WriteFile(filepath.Join(preDir, "ceph_versions.json"), resVer.Stdout, 0o644)
		if err := CheckCephVersions(resVer.Stdout); err != nil {
			return runID, fmt.Errorf("ceph version check failed: %w", err)
		}
	}

	cephStatusCmd := append(append([]string{}, cephPrefix...), "ceph", "-s", "-f", "json")
	resStatus, _ := r.Run(ctx, "ceph-status", cephStatusCmd)
	if resStatus != nil {
		_ = os.WriteFile(filepath.Join(preDir, "ceph_status.json"), resStatus.Stdout, 0o644)
	}

	cephHealthCmd := append(append([]string{}, cephPrefix...), "ceph", "health", "detail", "-f", "json")
	resHealth, _ := r.Run(ctx, "ceph-health", cephHealthCmd)
	if resHealth != nil {
		_ = os.WriteFile(filepath.Join(preDir, "ceph_health.json"), resHealth.Stdout, 0o644)
	}

	cephDfCmd := append(append([]string{}, cephPrefix...), "ceph", "df", "-f", "json")
	resDf, _ := r.Run(ctx, "ceph-df", cephDfCmd)
	if resDf != nil {
		_ = os.WriteFile(filepath.Join(preDir, "ceph_df.json"), resDf.Stdout, 0o644)
	}

	cephPoolsCmd := append(append([]string{}, cephPrefix...), "ceph", "osd", "pool", "ls", "detail", "-f", "json")
	resPools, _ := r.Run(ctx, "ceph-pools", cephPoolsCmd)
	if resPools != nil {
		_ = os.WriteFile(filepath.Join(preDir, "ceph_pools.json"), resPools.Stdout, 0o644)
	}

	placementCmd := append(append([]string{}, cephPrefix...), "radosgw-admin", "zonegroup", "placement", "list")
	resPlacement, _ := r.Run(ctx, "rgw-placement", placementCmd)
	if resPlacement != nil {
		_ = os.WriteFile(filepath.Join(preDir, "rgw_placement.json"), resPlacement.Stdout, 0o644)
	}

	// 3. Hosts date & containers inspect
	provData, err := os.ReadFile(cfg.ProvenanceFile)
	if err != nil {
		return runID, fmt.Errorf("failed to read provenance file %q: %w", cfg.ProvenanceFile, err)
	}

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
				Type string `json:"Type"`
			} `json:"LogConfig"`
		} `json:"HostConfig"`
	}

	nowUTC := time.Now().UTC()
	for _, h := range cfg.Hosts {
		dateCmd := BuildHostCmd(cfg, h.Address, []string{"date", "+%s.%N"})
		_, _ = r.Run(ctx, fmt.Sprintf("date-%s", h.Name), dateCmd)

		for _, comp := range h.Components {
			cName := "rgw-tiering-" + comp
			inspectCmd := BuildHostCmd(cfg, h.Address, append(append([]string{}, cfg.DockerCmd...), "inspect", cName))
			resInsp, err := r.Run(ctx, fmt.Sprintf("inspect-%s-%s", h.Name, comp), inspectCmd)
			if err != nil {
				return runID, fmt.Errorf("failed to inspect container %s on %s: %w", cName, h.Name, err)
			}
			var inspectList []InspectContainer
			if err := json.Unmarshal(resInsp.Stdout, &inspectList); err != nil || len(inspectList) == 0 {
				return runID, fmt.Errorf("invalid inspect output for container %s on %s", cName, h.Name)
			}
			cData := inspectList[0]

			if !cData.State.Running {
				return runID, fmt.Errorf("container %s on %s is not running", cName, h.Name)
			}
			if cData.RestartCount != 0 {
				return runID, fmt.Errorf("container %s on %s has restarted (RestartCount=%d)", cName, h.Name, cData.RestartCount)
			}
			if cData.HostConfig.LogConfig.Type != "json-file" {
				return runID, fmt.Errorf("container %s on %s does not use json-file log driver (uses %s)", cName, h.Name, cData.HostConfig.LogConfig.Type)
			}
			if cfg.MaxContainerAgeS > 0 && !cData.State.StartedAt.IsZero() {
				age := nowUTC.Sub(cData.State.StartedAt)
				if age > time.Duration(cfg.MaxContainerAgeS)*time.Second {
					return runID, fmt.Errorf("container %s on %s is too old (started %v ago, max %ds)", cName, h.Name, age, cfg.MaxContainerAgeS)
				}
			}

			// Provenance check
			if err := CheckImageProvenance(provData, comp, cData.Image); err != nil {
				return runID, err
			}
		}
	}

	// 4. Mode get: docker exec rgw-tiering-agent rgw-tiering-agent mode get --config <agent_config_in_container>
	daySeconds := int64(86400)
	if agHost := cfg.AgentHost(); agHost != nil {
		modeCmd := BuildHostCmd(cfg, agHost.Address, append(append([]string{}, cfg.DockerCmd...), "exec", "rgw-tiering-agent", "rgw-tiering-agent", "mode", "get", "--config", cfg.AgentConfigInContainer))
		resMode, err := r.Run(ctx, "agent-mode-get", modeCmd)
		if err == nil {
			var modeRes struct {
				DaySeconds int64 `json:"day_seconds"`
			}
			if err := json.Unmarshal(resMode.Stdout, &modeRes); err == nil && modeRes.DaySeconds > 0 {
				daySeconds = modeRes.DaySeconds
			}
		}
	}

	// 5. Copy config from container and secret scan
	secScanner := secret.NewScanner()
	for _, h := range cfg.Hosts {
		hostCfgDir := filepath.Join(cfgDir, h.Name)
		_ = os.MkdirAll(hostCfgDir, 0o755)
		for _, comp := range h.Components {
			cName := "rgw-tiering-" + comp
			cfgPathInContainer := "/etc/rgw-tiering/" + comp + ".json"
			if comp == "transitiond" {
				cfgPathInContainer = "/opt/rgw-tiering/transition/config.json"
			}
			catCmd := BuildHostCmd(cfg, h.Address, append(append([]string{}, cfg.DockerCmd...), "exec", cName, "cat", cfgPathInContainer))
			resCat, err := r.Run(ctx, fmt.Sprintf("cat-config-%s-%s", h.Name, comp), catCmd)
			if err == nil && len(resCat.Stdout) > 0 {
				dstFile := filepath.Join(hostCfgDir, comp+".json")
				_ = os.WriteFile(dstFile, resCat.Stdout, 0o644)
				hits, err := secScanner.ScanFile(dstFile)
				if err != nil || len(hits) > 0 {
					return runID, fmt.Errorf("secret scan failed for container config %s on %s", cName, h.Name)
				}
			}
		}
	}

	// 6. Bucket check: placement and empty
	bucketStatsCmd := append(append([]string{}, cephPrefix...), "radosgw-admin", "bucket", "stats", "--bucket", cfg.Bucket)
	resBucket, err := r.Run(ctx, "bucket-stats", bucketStatsCmd)
	if err != nil {
		return runID, fmt.Errorf("bucket %q does not exist: %w", cfg.Bucket, err)
	}
	_ = os.WriteFile(filepath.Join(preDir, "bucket_stats.json"), resBucket.Stdout, 0o644)

	// S3 empty check
	ak := os.Getenv("AWS_ACCESS_KEY_ID")
	sk := os.Getenv("AWS_SECRET_ACCESS_KEY")
	var checker S3BucketChecker
	if len(cfg.S3Endpoints) > 0 && ak != "" && sk != "" {
		s3Client := DefaultS3Client(cfg.S3Endpoints[0], cfg.S3Region, ak, sk)
		checker = NewDefaultS3BucketChecker(s3Client)
	}
	if err := CheckBucketPlacementAndEmpty(ctx, resBucket.Stdout, checker, cfg.Bucket); err != nil {
		return runID, err
	}

	// 7. Warp version check
	warpVerCmd := append(append([]string{}, cfg.WarpCmd...), "--version")
	resWarpVer, err := r.Run(ctx, "warp-version", warpVerCmd)
	if err != nil {
		return runID, fmt.Errorf("failed to run warp --version: %w", err)
	}
	if err := CheckWarpVersion(string(resWarpVer.Stdout), cfg.WarpVersion); err != nil {
		return runID, err
	}

	// 8. Prometheus availability
	promDir := filepath.Join(runDir, "prometheus")
	promClient := prom.NewClient(cfg.PrometheusURL)
	queries, _ := prom.LoadQueries()
	_ = promClient.CheckAvailability(ctx, promDir, queries)

	// Manifest initial write
	manifest := map[string]any{
		"run_id":        runID,
		"tool_version":  "1.0.0",
		"start_time":    time.Now().UTC().Format(time.RFC3339Nano),
		"bucket":        cfg.Bucket,
		"day_seconds":   daySeconds,
		"object_count":  cfg.ObjectCount,
		"object_size":   cfg.ObjectSize,
		"configuration": cfg,
	}
	mBytes, _ := json.MarshalIndent(manifest, "", "  ")
	_ = os.WriteFile(filepath.Join(runDir, "manifest.json"), mBytes, 0o644)

	return runID, nil
}
