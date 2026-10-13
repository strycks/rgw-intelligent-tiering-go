package collect

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/strycks/rgw-tiering-bench/config"
	"github.com/strycks/rgw-tiering-bench/logparse"
	"github.com/strycks/rgw-tiering-bench/phases"
	"github.com/strycks/rgw-tiering-bench/preflight"
	"github.com/strycks/rgw-tiering-bench/prom"
	"github.com/strycks/rgw-tiering-bench/runner"
)

type CollectError struct {
	Step      string `json:"step"`
	Host      string `json:"host,omitempty"`
	Container string `json:"container,omitempty"`
	Error     string `json:"error"`
}

type ContainerCheckResult struct {
	Host         string `json:"host"`
	Container    string `json:"container"`
	PreflightID  string `json:"preflight_id"`
	PostID       string `json:"post_id"`
	Running      bool   `json:"running"`
	RestartCount int    `json:"restart_count"`
	OK           bool   `json:"ok"`
}

type QueryStatus struct {
	ID     string `json:"id"`
	Status string `json:"status"` // "OK" | "EMPTY" | "ERROR" | "SKIPPED"
	Reason string `json:"reason,omitempty"`
}

type inspectContainer struct {
	ID           string `json:"Id"`
	RestartCount int    `json:"RestartCount"`
	State        struct {
		Running bool `json:"Running"`
	} `json:"State"`
}

// RunCollect executes the evidence collection phase according to FIX_v1 §4.8 and FIX_v2 §2.2, §2.3.
func RunCollect(ctx context.Context, cfg *config.Config, runDir string, r *runner.Runner) error {
	postDir := filepath.Join(runDir, "post")
	logsDir := filepath.Join(runDir, "logs")
	containersPostDir := filepath.Join(postDir, "containers")
	promDir := filepath.Join(runDir, "prometheus")
	grafanaDir := filepath.Join(runDir, "grafana")

	var collectErrors []CollectError
	addError := func(step, host, container, msg string) {
		collectErrors = append(collectErrors, CollectError{
			Step:      step,
			Host:      host,
			Container: container,
			Error:     msg,
		})
	}

	removeTarget := func(step, path string) {
		fi, err := os.Lstat(path)
		if err != nil {
			if !errors.Is(err, fs.ErrNotExist) {
				addError(step, "", "", fmt.Sprintf("failed to stat prior output %s: %v", path, err))
			}
			return
		}
		if fi.IsDir() {
			// Leave directory collision intact so writing later fails and records evidence error
			return
		}
		if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			addError(step, "", "", fmt.Sprintf("failed to remove prior output %s: %v", path, err))
		}
	}

	// Validate options / output directories upfront (FIX_v1 §3.6)
	if strings.TrimSpace(runDir) == "" {
		return errors.New("runDir is required")
	}

	for _, d := range []string{postDir, logsDir, containersPostDir, promDir, grafanaDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			return fmt.Errorf("failed to create output directory %s: %w", d, err)
		}
		probeFile := filepath.Join(d, fmt.Sprintf(".write_probe-%d", os.Getpid()))
		if err := os.WriteFile(probeFile, []byte("ok"), 0o600); err != nil {
			return fmt.Errorf("output directory %s is not writable: %w", d, err)
		}
		if err := os.Remove(probeFile); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("failed to remove probe file %s: %w", probeFile, err)
		}
	}

	// 0. Clean prior collect_errors.json if present
	removeTarget("collect_errors", filepath.Join(postDir, "collect_errors.json"))

	// Clean stale files directly under logsDir
	if entries, err := os.ReadDir(logsDir); err == nil {
		for _, e := range entries {
			if !e.IsDir() {
				p := filepath.Join(logsDir, e.Name())
				if err := os.Remove(p); err != nil && !errors.Is(err, fs.ErrNotExist) {
					addError("logs", "", "", fmt.Sprintf("failed to remove prior artifact %s: %v", p, err))
				}
			}
		}
	}

	// Load queries early to know files to clean and evaluate
	queries, qErr := prom.LoadQueries()
	if qErr != nil {
		addError("prometheus", "", "", fmt.Sprintf("failed to load queries: %v", qErr))
	}

	// Read preflight container IDs from manifest.json or preflight directory
	preflightIDs := make(map[string]string)
	manifestPath := filepath.Join(runDir, "manifest.json")
	if mData, err := os.ReadFile(manifestPath); err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			addError("manifest", "", "", fmt.Sprintf("failed to read manifest.json: %v", err))
		}
	} else {
		var manifest struct {
			Images []struct {
				Host        string `json:"host"`
				Component   string `json:"component"`
				ContainerID string `json:"container_id"`
			} `json:"images"`
		}
		if err := json.Unmarshal(mData, &manifest); err != nil {
			addError("manifest", "", "", fmt.Sprintf("failed to unmarshal manifest.json: %v", err))
		} else {
			for _, img := range manifest.Images {
				cName := "rgw-tiering-" + img.Component
				preflightIDs[img.Host+"/"+cName] = img.ContainerID
			}
		}
	}

	// 1. Containers inspect and logs for each host
	var containerChecks []ContainerCheckResult
	if cfg.System == "lifecycle" {
		CollectLifecycleCommands(ctx, cfg, runDir, r, addError)
	}
	for _, h := range cfg.Hosts {
		if cfg.System == "lifecycle" {
			continue
		}
		hostLogsDir := filepath.Join(logsDir, h.Name)
		hostPostDir := filepath.Join(containersPostDir, h.Name)
		if err := os.MkdirAll(hostLogsDir, 0o755); err != nil {
			addError("logs", h.Name, "", fmt.Sprintf("failed to create host logs dir %s: %v", hostLogsDir, err))
		} else {
			// Clean stale files/directories in hostLogsDir before docker logs stream into it (FIX_v1 §3.6)
			if entries, err := os.ReadDir(hostLogsDir); err == nil {
				for _, e := range entries {
					p := filepath.Join(hostLogsDir, e.Name())
					if err := os.RemoveAll(p); err != nil && !errors.Is(err, fs.ErrNotExist) {
						addError("logs", h.Name, "", fmt.Sprintf("failed to remove prior artifact %s: %v", p, err))
					}
				}
			}
		}
		if err := os.MkdirAll(hostPostDir, 0o755); err != nil {
			addError("inspect", h.Name, "", fmt.Sprintf("failed to create host post dir %s: %v", hostPostDir, err))
		}

		for _, comp := range h.Components {
			containerName := "rgw-tiering-" + comp

			// Fallback: check preflight inspect file if manifest had no container_id
			key := h.Name + "/" + containerName
			if preflightIDs[key] == "" {
				preInspectPath := filepath.Join(runDir, "preflight", "containers", h.Name, containerName+".json")
				if raw, err := os.ReadFile(preInspectPath); err == nil {
					var list []inspectContainer
					if json.Unmarshal(raw, &list) == nil && len(list) > 0 {
						preflightIDs[key] = list[0].ID
					} else {
						var single inspectContainer
						if json.Unmarshal(raw, &single) == nil {
							preflightIDs[key] = single.ID
						}
					}
				}
			}

			// Clean prior inspect file
			inspectFile := filepath.Join(hostPostDir, containerName+".json")
			removeTarget("inspect", inspectFile)

			// Docker inspect
			var postInspect *inspectContainer
			inspectCmd := preflight.BuildHostCmd(cfg, h.Address, append(append([]string{}, cfg.DockerCmd...), "inspect", containerName))
			resInspect, err := r.Run(ctx, fmt.Sprintf("inspect-%s-%s", h.Name, comp), inspectCmd)
			if err != nil {
				addError("inspect", h.Name, containerName, fmt.Sprintf("docker inspect failed: %v", err))
			} else if len(resInspect.Stdout) == 0 {
				addError("inspect", h.Name, containerName, "docker inspect stdout is empty")
			} else {
				if err := os.WriteFile(inspectFile, resInspect.Stdout, 0o644); err != nil {
					addError("inspect", h.Name, containerName, fmt.Sprintf("failed to write inspect json: %v", err))
				}
				var list []inspectContainer
				if json.Unmarshal(resInspect.Stdout, &list) == nil && len(list) > 0 {
					postInspect = &list[0]
				} else {
					var single inspectContainer
					if json.Unmarshal(resInspect.Stdout, &single) == nil {
						postInspect = &single
					}
				}
			}

			// Clean prior log files
			stdoutFile := filepath.Join(hostLogsDir, containerName+".stdout.log")
			stderrFile := filepath.Join(hostLogsDir, containerName+".stderr.log")
			removeTarget("logs", stdoutFile)
			removeTarget("logs", stderrFile)

			// Docker logs
			logsCmd := preflight.BuildHostCmd(cfg, h.Address, append(append([]string{}, cfg.DockerCmd...), "logs", "--timestamps", containerName))
			resLogs, err := r.Run(ctx, fmt.Sprintf("logs-%s-%s", h.Name, comp), logsCmd)
			if err != nil {
				addError("logs", h.Name, containerName, fmt.Sprintf("docker logs failed: %v", err))
			} else {
				if len(resLogs.Stdout) == 0 {
					addError("logs", h.Name, containerName, "docker logs stdout is empty")
				} else {
					if err := os.WriteFile(stdoutFile, resLogs.Stdout, 0o644); err != nil {
						addError("logs", h.Name, containerName, fmt.Sprintf("failed to write stdout log: %v", err))
					} else if comp == "agent" {
						parsed, _ := logparse.ParseReader(bytes.NewReader(resLogs.Stdout), "agent")
						if parsed == nil || len(parsed.Entries) == 0 || parsed.Entries[0].Event != "startup" {
							addError("logs", h.Name, containerName, "agent log head lost (startup event missing; log rotated or truncated)")
						}
					}
				}
				if len(resLogs.Stderr) > 0 {
					if err := os.WriteFile(stderrFile, resLogs.Stderr, 0o644); err != nil {
						addError("logs", h.Name, containerName, fmt.Sprintf("failed to write stderr log: %v", err))
					}
				}
			}

			prefID := preflightIDs[key]
			postID := ""
			running := false
			restartCount := -1
			if postInspect != nil {
				postID = postInspect.ID
				running = postInspect.State.Running
				restartCount = postInspect.RestartCount
			}

			ok := (prefID != "" && prefID == postID && running && restartCount == 0)
			containerChecks = append(containerChecks, ContainerCheckResult{
				Host:         h.Name,
				Container:    containerName,
				PreflightID:  prefID,
				PostID:       postID,
				Running:      running,
				RestartCount: restartCount,
				OK:           ok,
			})
			if !ok {
				addError("containers_check", h.Name, containerName, fmt.Sprintf("container check failed: preflight_id=%q post_id=%q running=%v restart_count=%d", prefID, postID, running, restartCount))
			}
		}
	}

	// Write post/containers_check.json
	ccPath := filepath.Join(postDir, "containers_check.json")
	removeTarget("containers_check", ccPath)
	if containerChecks == nil {
		containerChecks = []ContainerCheckResult{}
	}
	ccBytes, ccMarshalErr := json.MarshalIndent(containerChecks, "", "  ")
	if ccMarshalErr != nil {
		addError("containers_check", "", "", fmt.Sprintf("failed to marshal containers_check: %v", ccMarshalErr))
	} else {
		if err := os.WriteFile(ccPath, ccBytes, 0o644); err != nil {
			addError("containers_check", "", "", fmt.Sprintf("failed to write containers_check.json: %v", err))
		}
	}

	// Clean stale prometheus output files and orphan artifacts per FIX_v1 §3.6
	knownPromTargets := make(map[string]bool)
	for _, q := range queries {
		knownPromTargets[q.ID+".json"] = true
	}
	knownPromTargets["status.json"] = true

	if entries, err := os.ReadDir(promDir); err == nil {
		for _, e := range entries {
			targetPath := filepath.Join(promDir, e.Name())
			if e.IsDir() && knownPromTargets[e.Name()] {
				// Leave directory collision intact so writing later fails and records evidence error
				continue
			}
			if err := os.RemoveAll(targetPath); err != nil && !errors.Is(err, fs.ErrNotExist) {
				addError("prometheus", "", "", fmt.Sprintf("failed to remove prior prometheus artifact %s: %v", targetPath, err))
			}
		}
	}

	// 2. Determine Prometheus query bounds per FIX_v2 §2.3
	phasesPath := filepath.Join(runDir, "phases.jsonl")
	var phaseBoundsErr string
	phaseRecords, readPhasesErr := phases.ReadAll(phasesPath)
	var putStart time.Time
	var lastEnd time.Time

	if readPhasesErr != nil {
		phaseBoundsErr = fmt.Sprintf("failed to read phases.jsonl: %v", readPhasesErr)
	} else if phaseRecords == nil {
		phaseBoundsErr = "phases.jsonl does not exist"
	} else {
		for _, pr := range phaseRecords {
			if pr.Phase == "put" && pr.Event == "start" {
				putStart = pr.Ts
			}
			if pr.Event == "end" {
				if lastEnd.IsZero() || pr.Ts.After(lastEnd) {
					lastEnd = pr.Ts
				}
			}
		}
		if putStart.IsZero() {
			phaseBoundsErr = "no put start found in phases.jsonl"
		} else if lastEnd.IsZero() {
			phaseBoundsErr = "no phase end found in phases.jsonl"
		} else if !lastEnd.After(putStart) {
			phaseBoundsErr = fmt.Sprintf("lastEnd (%s) is not after putStart (%s)", lastEnd.Format(time.RFC3339Nano), putStart.Format(time.RFC3339Nano))
		}
	}

	var statuses []QueryStatus

	recordQueryResponse := func(qID string, body []byte, expectedStatus string, expectedReason string) {
		respFile := filepath.Join(promDir, qID+".json")
		if writeErr := os.WriteFile(respFile, body, 0o644); writeErr != nil {
			addError("prometheus", "", "", fmt.Sprintf("failed to write %s.json: %v", qID, writeErr))
			statuses = append(statuses, QueryStatus{
				ID:     qID,
				Status: "ERROR",
				Reason: fmt.Sprintf("failed to write response: %v", writeErr),
			})
		} else {
			statuses = append(statuses, QueryStatus{
				ID:     qID,
				Status: expectedStatus,
				Reason: expectedReason,
			})
		}
	}

	if phaseBoundsErr != "" {
		// Phase bounds unavailable: do NOT send any Prometheus request
		addError("phases", "", "", phaseBoundsErr)
		for _, q := range queries {
			if cfg.PrometheusURL == "" {
				skippedBody := []byte(`{"status": "SKIPPED", "reason": "prometheus disabled"}`)
				recordQueryResponse(q.ID, skippedBody, "SKIPPED", "prometheus disabled")
			} else {
				reason := "phase bounds unavailable: " + phaseBoundsErr
				errBody := []byte(fmt.Sprintf(`{"status":"ERROR","error":%q}`, reason))
				recordQueryResponse(q.ID, errBody, "ERROR", reason)
			}
		}
	} else {
		// Valid phase bounds: [putStart - 5m, lastEnd + 5m]
		promStart := putStart.Add(-5 * time.Minute)
		promEnd := lastEnd.Add(5 * time.Minute)

		if cfg.PrometheusURL == "" {
			for _, q := range queries {
				skippedBody := []byte(`{"status": "SKIPPED", "reason": "prometheus disabled"}`)
				recordQueryResponse(q.ID, skippedBody, "SKIPPED", "prometheus disabled")
			}
		} else {
			promClient := prom.NewClient(cfg.PrometheusURL)
			for _, q := range queries {
				body, err := promClient.QueryRange(ctx, q.Expr, promStart, promEnd, cfg.PrometheusStepS)
				if err != nil {
					addError("prometheus", "", "", fmt.Sprintf("query %s error: %v", q.ID, err))
					var errBody []byte
					if len(body) > 0 {
						errBody = body
					} else {
						errBody = []byte(fmt.Sprintf(`{"status":"ERROR","error":%q}`, err.Error()))
					}
					recordQueryResponse(q.ID, errBody, "ERROR", err.Error())
				} else {
					var promResp struct {
						Status string `json:"status"`
						Data   struct {
							ResultType string `json:"resultType"`
							Result     []any  `json:"result"`
						} `json:"data"`
						Error string `json:"error"`
					}
					if err := json.Unmarshal(body, &promResp); err != nil {
						addError("prometheus", "", "", fmt.Sprintf("query %s JSON unmarshal error: %v", q.ID, err))
						recordQueryResponse(q.ID, body, "ERROR", fmt.Sprintf("parse error: %v", err))
					} else if promResp.Status != "success" {
						reason := promResp.Error
						if reason == "" {
							reason = "status " + promResp.Status
						}
						addError("prometheus", "", "", fmt.Sprintf("query %s error: %s", q.ID, reason))
						recordQueryResponse(q.ID, body, "ERROR", reason)
					} else if len(promResp.Data.Result) == 0 {
						recordQueryResponse(q.ID, body, "EMPTY", "")
					} else {
						recordQueryResponse(q.ID, body, "OK", "")
					}
				}
			}
		}
	}

	stBytes, stMarshalErr := json.MarshalIndent(statuses, "", "  ")
	if stMarshalErr != nil {
		addError("prometheus", "", "", fmt.Sprintf("failed to marshal status.json: %v", stMarshalErr))
	} else {
		if err := os.WriteFile(filepath.Join(promDir, "status.json"), stBytes, 0o644); err != nil {
			addError("prometheus", "", "", fmt.Sprintf("failed to write status.json: %v", err))
		}
	}

	// 3. Grafana links (only when phase bounds valid)
	linksPath := filepath.Join(grafanaDir, "links.txt")
	removeTarget("grafana", linksPath)
	if err := os.MkdirAll(filepath.Join(grafanaDir, "screenshots"), 0o755); err != nil {
		addError("grafana", "", "", fmt.Sprintf("failed to create screenshots dir: %v", err))
	}
	if phaseBoundsErr == "" && cfg.GrafanaURL != "" {
		var links []string
		for _, ph := range []string{"put", "settle", "get", "resettle"} {
			s, e, _, ok := phases.GetLastPhaseBounds(phaseRecords, ph)
			if ok {
				fromMs := s.UnixMilli()
				toMs := e.UnixMilli()
				link := fmt.Sprintf("%s/d/tiering-overview?from=%d&to=%d&var-phase=%s", strings.TrimRight(cfg.GrafanaURL, "/"), fromMs, toMs, ph)
				links = append(links, fmt.Sprintf("%s: %s", ph, link))
			}
		}
		if len(links) > 0 {
			if err := os.WriteFile(linksPath, []byte(strings.Join(links, "\n")+"\n"), 0o644); err != nil {
				addError("grafana", "", "", fmt.Sprintf("failed to write links.txt: %v", err))
			}
		}
	}

	// 4. Write post/collect_errors.json using temp file + rename
	if collectErrors == nil {
		collectErrors = []CollectError{}
	}
	finalCePath := filepath.Join(postDir, "collect_errors.json")
	tmpCePath := filepath.Join(postDir, fmt.Sprintf(".collect_errors.tmp-%d", os.Getpid()))
	ceBytes, err := json.MarshalIndent(collectErrors, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal collect_errors (%s): %w", finalCePath, err)
	}
	if err := os.WriteFile(tmpCePath, ceBytes, 0o644); err != nil {
		return fmt.Errorf("failed to write %s: %w", tmpCePath, err)
	}
	if err := os.Rename(tmpCePath, finalCePath); err != nil {
		rmErr := os.Remove(tmpCePath)
		if rmErr != nil && !errors.Is(rmErr, fs.ErrNotExist) {
			return fmt.Errorf("failed to publish %s (cleanup %s failed: %v): %w", finalCePath, tmpCePath, rmErr, err)
		}
		return fmt.Errorf("failed to publish %s: %w", finalCePath, err)
	}

	if len(collectErrors) > 0 {
		return fmt.Errorf("collect completed with %d error(s)", len(collectErrors))
	}
	return nil
}
