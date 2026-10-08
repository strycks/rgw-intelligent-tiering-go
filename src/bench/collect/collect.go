package collect

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/strycks/rgw-tiering-bench/config"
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

// RunCollect executes the evidence collection phase according to FIX_v1 §4.8.
func RunCollect(ctx context.Context, cfg *config.Config, runDir string, r *runner.Runner) error {
	postDir := filepath.Join(runDir, "post")
	logsDir := filepath.Join(runDir, "logs")
	containersPostDir := filepath.Join(postDir, "containers")
	promDir := filepath.Join(runDir, "prometheus")
	grafanaDir := filepath.Join(runDir, "grafana")

	for _, d := range []string{postDir, logsDir, containersPostDir, promDir, grafanaDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			return err
		}
	}

	var collectErrors []CollectError
	addError := func(step, host, container, msg string) {
		collectErrors = append(collectErrors, CollectError{
			Step:      step,
			Host:      host,
			Container: container,
			Error:     msg,
		})
	}

	// Read preflight container IDs from manifest.json or preflight directory
	preflightIDs := make(map[string]string)
	manifestPath := filepath.Join(runDir, "manifest.json")
	if mData, err := os.ReadFile(manifestPath); err == nil {
		var manifest struct {
			Images []struct {
				Host        string `json:"host"`
				Component   string `json:"component"`
				ContainerID string `json:"container_id"`
			} `json:"images"`
		}
		if json.Unmarshal(mData, &manifest) == nil {
			for _, img := range manifest.Images {
				cName := "rgw-tiering-" + img.Component
				preflightIDs[img.Host+"/"+cName] = img.ContainerID
			}
		}
	}

	// 1. Containers inspect and logs for each host
	var containerChecks []ContainerCheckResult
	for _, h := range cfg.Hosts {
		hostLogsDir := filepath.Join(logsDir, h.Name)
		hostPostDir := filepath.Join(containersPostDir, h.Name)
		_ = os.MkdirAll(hostLogsDir, 0o755)
		_ = os.MkdirAll(hostPostDir, 0o755)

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

			// Docker inspect
			var postInspect *inspectContainer
			inspectCmd := preflight.BuildHostCmd(cfg, h.Address, append(append([]string{}, cfg.DockerCmd...), "inspect", containerName))
			resInspect, err := r.Run(ctx, fmt.Sprintf("inspect-%s-%s", h.Name, comp), inspectCmd)
			if err != nil {
				addError("inspect", h.Name, containerName, fmt.Sprintf("docker inspect failed: %v", err))
			} else if len(resInspect.Stdout) == 0 {
				addError("inspect", h.Name, containerName, "docker inspect stdout is empty")
			} else {
				if err := os.WriteFile(filepath.Join(hostPostDir, containerName+".json"), resInspect.Stdout, 0o644); err != nil {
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

			// Docker logs
			logsCmd := preflight.BuildHostCmd(cfg, h.Address, append(append([]string{}, cfg.DockerCmd...), "logs", "--timestamps", containerName))
			resLogs, err := r.Run(ctx, fmt.Sprintf("logs-%s-%s", h.Name, comp), logsCmd)
			stdoutFile := filepath.Join(hostLogsDir, containerName+".stdout.log")
			stderrFile := filepath.Join(hostLogsDir, containerName+".stderr.log")

			if err != nil {
				addError("logs", h.Name, containerName, fmt.Sprintf("docker logs failed: %v", err))
			} else {
				if len(resLogs.Stdout) == 0 {
					addError("logs", h.Name, containerName, "stdout log is empty")
				}
				if err := os.WriteFile(stdoutFile, resLogs.Stdout, 0o644); err != nil {
					addError("logs", h.Name, containerName, fmt.Sprintf("failed to write stdout log: %v", err))
				}
				if err := os.WriteFile(stderrFile, resLogs.Stderr, 0o644); err != nil {
					addError("logs", h.Name, containerName, fmt.Sprintf("failed to write stderr log: %v", err))
				}
			}

			// 2. Container check (post vs preflight)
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
	ccBytes, _ := json.MarshalIndent(containerChecks, "", "  ")
	_ = os.WriteFile(filepath.Join(postDir, "containers_check.json"), ccBytes, 0o644)

	// 3. Prometheus metrics collection [put start - 5m, last phase end + 5m]
	phaseRecords, _ := phases.ReadAll(filepath.Join(runDir, "phases.jsonl"))
	var putStart time.Time
	var lastEnd time.Time

	for _, pr := range phaseRecords {
		if pr.Phase == "put" && pr.Event == "start" {
			putStart = pr.Ts
		}
		if pr.Event == "end" && (lastEnd.IsZero() || pr.Ts.After(lastEnd)) {
			lastEnd = pr.Ts
		}
	}
	if putStart.IsZero() {
		putStart = time.Now().UTC().Add(-10 * time.Minute)
	}
	if lastEnd.IsZero() {
		lastEnd = time.Now().UTC()
	}

	promStart := putStart.Add(-5 * time.Minute)
	promEnd := lastEnd.Add(5 * time.Minute)

	queries, _ := prom.LoadQueries()
	var statuses []QueryStatus

	if cfg.PrometheusURL == "" {
		for _, q := range queries {
			statuses = append(statuses, QueryStatus{
				ID:     q.ID,
				Status: "SKIPPED",
				Reason: "prometheus disabled",
			})
			skippedBody := []byte(`{"status": "SKIPPED", "reason": "prometheus disabled"}`)
			_ = os.WriteFile(filepath.Join(promDir, q.ID+".json"), skippedBody, 0o644)
		}
	} else {
		promClient := prom.NewClient(cfg.PrometheusURL)
		for _, q := range queries {
			respFile := filepath.Join(promDir, q.ID+".json")
			body, err := promClient.QueryRange(ctx, q.Expr, promStart, promEnd, cfg.PrometheusStepS)
			if err != nil {
				addError("prometheus", "", "", fmt.Sprintf("query %s error: %v", q.ID, err))
				statuses = append(statuses, QueryStatus{
					ID:     q.ID,
					Status: "ERROR",
					Reason: err.Error(),
				})
				if len(body) > 0 {
					_ = os.WriteFile(respFile, body, 0o644)
				} else {
					_ = os.WriteFile(respFile, []byte(fmt.Sprintf(`{"status":"ERROR","error":%q}`, err.Error())), 0o644)
				}
			} else {
				_ = os.WriteFile(respFile, body, 0o644)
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
					statuses = append(statuses, QueryStatus{
						ID:     q.ID,
						Status: "ERROR",
						Reason: fmt.Sprintf("parse error: %v", err),
					})
				} else if promResp.Status != "success" {
					reason := promResp.Error
					if reason == "" {
						reason = "status " + promResp.Status
					}
					addError("prometheus", "", "", fmt.Sprintf("query %s error: %s", q.ID, reason))
					statuses = append(statuses, QueryStatus{
						ID:     q.ID,
						Status: "ERROR",
						Reason: reason,
					})
				} else if len(promResp.Data.Result) == 0 {
					statuses = append(statuses, QueryStatus{
						ID:     q.ID,
						Status: "EMPTY",
					})
				} else {
					statuses = append(statuses, QueryStatus{
						ID:     q.ID,
						Status: "OK",
					})
				}
			}
		}
	}

	stBytes, _ := json.MarshalIndent(statuses, "", "  ")
	_ = os.WriteFile(filepath.Join(promDir, "status.json"), stBytes, 0o644)

	// 4. Grafana links
	_ = os.MkdirAll(filepath.Join(grafanaDir, "screenshots"), 0o755)
	if cfg.GrafanaURL != "" {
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
			if err := os.WriteFile(filepath.Join(grafanaDir, "links.txt"), []byte(strings.Join(links, "\n")+"\n"), 0o644); err != nil {
				addError("grafana", "", "", fmt.Sprintf("failed to write links.txt: %v", err))
			}
		}
	}

	// 5. Write post/collect_errors.json
	if collectErrors == nil {
		collectErrors = []CollectError{}
	}
	ceBytes, _ := json.MarshalIndent(collectErrors, "", "  ")
	_ = os.WriteFile(filepath.Join(postDir, "collect_errors.json"), ceBytes, 0o644)

	if len(collectErrors) > 0 {
		return fmt.Errorf("collect completed with %d error(s)", len(collectErrors))
	}
	return nil
}
