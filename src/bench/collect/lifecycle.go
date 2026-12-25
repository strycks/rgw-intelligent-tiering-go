// SPDX-License-Identifier: LGPL-2.1-or-later

package collect

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"github.com/strycks/rgw-tiering-bench/config"
	"github.com/strycks/rgw-tiering-bench/runner"
)

// CollectLifecycleCommands executes the 5 post-run RGW lifecycle and Ceph status commands
// per PLAN_v1 §6.
func CollectLifecycleCommands(ctx context.Context, cfg *config.Config, runDir string, r *runner.Runner, addError func(step, host, container, msg string), removeTarget func(step, path string)) {
	postDir := filepath.Join(runDir, "post")

	cmds := []struct {
		step string
		name string
		file string
		args []string
	}{
		{"rgw_lc_list", "rgw-lc-list", "rgw_lc_list.json", []string{"radosgw-admin", "lc", "list"}},
		{"rgw_lc_get", "rgw-lc-get", "rgw_lc_get.json", []string{"radosgw-admin", "lc", "get", "--bucket", cfg.Bucket}},
		{"bucket_stats", "bucket-stats", "bucket_stats.json", []string{"radosgw-admin", "bucket", "stats", "--bucket", cfg.Bucket}},
		{"ceph_status", "ceph-status", "ceph_status.json", []string{"ceph", "-s", "-f", "json"}},
		{"ceph_health", "ceph-health", "ceph_health.json", []string{"ceph", "health", "detail", "-f", "json"}},
	}

	for _, sc := range cmds {
		outPath := filepath.Join(postDir, sc.file)
		removeTarget(sc.step, outPath)
		fullCmd := append(append([]string{}, cfg.CephCmd...), sc.args...)
		res, err := r.Run(ctx, sc.name, fullCmd)
		if err != nil {
			addError(sc.step, "", "", fmt.Sprintf("command %s failed: %v", sc.name, err))
			continue
		}
		if err := os.WriteFile(outPath, res.Stdout, 0o644); err != nil {
			addError(sc.step, "", "", fmt.Sprintf("failed to write %s: %v", sc.file, err))
		}
	}
}
