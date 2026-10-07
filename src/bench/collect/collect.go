package collect

import (
	"context"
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

// RunCollect executes the evidence collection phase according to PLAN_v1 §8.5.
func RunCollect(ctx context.Context, cfg *config.Config, runDir string, r *runner.Runner) error {
	postDir := filepath.Join(runDir, "post")
	logsDir := filepath.Join(runDir, "logs")
	if err := os.MkdirAll(postDir, 0o755); err != nil {
		return err
	}
	if err := os.MkdirAll(logsDir, 0o755); err != nil {
		return err
	}

	// 1. Containers inspect and logs for each host
	for _, h := range cfg.Hosts {
		hostLogsDir := filepath.Join(logsDir, h.Name)
		hostPostDir := filepath.Join(postDir, "containers", h.Name)
		_ = os.MkdirAll(hostLogsDir, 0o755)
		_ = os.MkdirAll(hostPostDir, 0o755)

		for _, comp := range h.Components {
			containerName := "rgw-tiering-" + comp

			// Docker inspect
			inspectCmd := preflight.BuildHostCmd(cfg, h.Address, append(append([]string{}, cfg.DockerCmd...), "inspect", containerName))
			resInspect, err := r.Run(ctx, fmt.Sprintf("inspect-%s-%s", h.Name, comp), inspectCmd)
			if err == nil && len(resInspect.Stdout) > 0 {
				_ = os.WriteFile(filepath.Join(hostPostDir, containerName+".json"), resInspect.Stdout, 0o644)
			}

			// Docker logs
			logsCmd := preflight.BuildHostCmd(cfg, h.Address, append(append([]string{}, cfg.DockerCmd...), "logs", "--timestamps", containerName))
			resLogs, err := r.Run(ctx, fmt.Sprintf("logs-%s-%s", h.Name, comp), logsCmd)
			if err != nil {
				return fmt.Errorf("failed to fetch logs for container %s on %s: %w", containerName, h.Name, err)
			}

			stdoutFile := filepath.Join(hostLogsDir, containerName+".stdout.log")
			stderrFile := filepath.Join(hostLogsDir, containerName+".stderr.log")

			if len(resLogs.Stdout) == 0 {
				return fmt.Errorf("stdout log is empty for container %s on %s", containerName, h.Name)
			}

			_ = os.WriteFile(stdoutFile, resLogs.Stdout, 0o644)
			_ = os.WriteFile(stderrFile, resLogs.Stderr, 0o644)
		}
	}

	// 2. Ceph post-run status
	cephPrefix := cfg.CephCmd
	cephStatusCmd := append(append([]string{}, cephPrefix...), "ceph", "-s", "-f", "json")
	resStatus, _ := r.Run(ctx, "ceph-status-post", cephStatusCmd)
	if resStatus != nil {
		_ = os.WriteFile(filepath.Join(postDir, "ceph_status.json"), resStatus.Stdout, 0o644)
	}

	cephHealthCmd := append(append([]string{}, cephPrefix...), "ceph", "health", "detail", "-f", "json")
	resHealth, _ := r.Run(ctx, "ceph-health-post", cephHealthCmd)
	if resHealth != nil {
		_ = os.WriteFile(filepath.Join(postDir, "ceph_health.json"), resHealth.Stdout, 0o644)
	}

	cephDfCmd := append(append([]string{}, cephPrefix...), "ceph", "df", "-f", "json")
	resDf, _ := r.Run(ctx, "ceph-df-post", cephDfCmd)
	if resDf != nil {
		_ = os.WriteFile(filepath.Join(postDir, "ceph_df.json"), resDf.Stdout, 0o644)
	}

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

	promDir := filepath.Join(runDir, "prometheus")
	promClient := prom.NewClient(cfg.PrometheusURL)
	_ = promClient.CollectAll(ctx, promDir, promStart, promEnd, cfg.PrometheusStepS)

	// 4. Grafana links
	grafanaDir := filepath.Join(runDir, "grafana")
	_ = os.MkdirAll(filepath.Join(grafanaDir, "screenshots"), 0o755)
	if cfg.GrafanaURL != "" {
		var links []string
		for _, ph := range []string{"put", "settle", "get", "quiet"} {
			s, e, _, ok := phases.GetLastPhaseBounds(phaseRecords, ph)
			if ok {
				fromMs := s.UnixMilli()
				toMs := e.UnixMilli()
				link := fmt.Sprintf("%s/d/tiering-overview?from=%d&to=%d&var-phase=%s", strings.TrimRight(cfg.GrafanaURL, "/"), fromMs, toMs, ph)
				links = append(links, fmt.Sprintf("%s: %s", ph, link))
			}
		}
		_ = os.WriteFile(filepath.Join(grafanaDir, "links.txt"), []byte(strings.Join(links, "\n")+"\n"), 0o644)
	}

	return nil
}
