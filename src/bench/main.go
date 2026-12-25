// SPDX-License-Identifier: LGPL-2.1-or-later

package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/strycks/rgw-tiering-bench/collect"
	"github.com/strycks/rgw-tiering-bench/compare"
	"github.com/strycks/rgw-tiering-bench/config"
	"github.com/strycks/rgw-tiering-bench/export"
	"github.com/strycks/rgw-tiering-bench/pack"
	"github.com/strycks/rgw-tiering-bench/phases"
	"github.com/strycks/rgw-tiering-bench/preflight"
	"github.com/strycks/rgw-tiering-bench/runner"
	"github.com/strycks/rgw-tiering-bench/wait"
	"github.com/strycks/rgw-tiering-bench/warp"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	code := runCLI(ctx, os.Args[1:])
	os.Exit(code)
}

func runCLI(ctx context.Context, args []string) int {
	if len(args) == 0 {
		printUsage()
		return config.ExitUsage // 2
	}

	subcmd := args[0]
	rest := args[1:]

	// Handle two-word subcommands like "warp put" and "warp get"
	if subcmd == "warp" && len(rest) > 0 {
		subcmd = "warp " + rest[0]
		rest = rest[1:]
	}

	switch subcmd {
	case "preflight":
		return runPreflightCmd(ctx, rest)
	case "warp put", "warp-put":
		return runWarpPutCmd(ctx, rest)
	case "warp get", "warp-get":
		return runWarpGetCmd(ctx, rest)
	case "wait":
		return runWaitCmd(ctx, rest)
	case "collect":
		return runCollectCmd(ctx, rest)
	case "pack":
		return runPackCmd(ctx, rest)
	case "export":
		return runExportCmd(ctx, rest)
	case "compare":
		return runCompareCmd(ctx, rest)
	case "mark":
		return runMarkCmd(ctx, rest)
	default:
		fmt.Fprintf(os.Stderr, "Unknown subcommand: %q\n", subcmd)
		printUsage()
		return config.ExitUsage // 2
	}
}

func printUsage() {
	fmt.Fprintf(os.Stderr, `Usage: rgw-tiering-bench <subcommand> [flags]

Subcommands:
  preflight    Run preflight verification and initialize run directory
  warp put     Execute warp put benchmark phase
  warp get     Execute warp get benchmark phase
  wait         Wait for settle or resettle phase (--phase settle|resettle)
  collect      Collect container logs, inspect details, and Prometheus data
  pack         Perform secret scan and package evidence archive
  export       Export evidence to graphs CSV files
  compare      Compare two exported evidence directories
  mark         Record a manual mark event in phases.jsonl
`)
}

func parseCommonFlags(fs *flag.FlagSet, args []string, requireRun bool) (cfgPath, runID string, err error) {
	fs.StringVar(&cfgPath, "config", "bench.json", "Path to bench.json config file")
	fs.StringVar(&runID, "run", "", "Run ID")
	if err := fs.Parse(args); err != nil {
		return "", "", err
	}
	if requireRun && runID == "" {
		return "", "", fmt.Errorf("--run <RUN_ID> is required")
	}
	return cfgPath, runID, nil
}

func readDaySeconds(runDir string) int64 {
	mPath := filepath.Join(runDir, "manifest.json")
	if b, err := os.ReadFile(mPath); err == nil {
		var m struct {
			DaySeconds int64 `json:"day_seconds"`
		}
		if err := json.Unmarshal(b, &m); err == nil && m.DaySeconds > 0 {
			return m.DaySeconds
		}
	}
	return 86400
}

var _ = readDaySeconds

func runPreflightCmd(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("preflight", flag.ContinueOnError)
	var cfgPath string
	fs.StringVar(&cfgPath, "config", "bench.json", "Path to bench.json config file")
	if err := fs.Parse(args); err != nil {
		return config.ExitUsage
	}

	if _, err := warp.GetS3Credentials(); err != nil {
		fmt.Fprintf(os.Stderr, "%v\n", err)
		return config.ExitUsage
	}

	cfg, err := config.LoadConfig(cfgPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "config error: %v\n", err)
		return config.ExitUsage
	}

	runID := preflight.GenerateRunID()
	runDir := filepath.Join(cfg.EvidenceRoot, runID)
	r := runner.NewRunner(runDir)
	if err := preflight.ExecutePreflight(ctx, cfg, r, runID, nil); err != nil {
		fmt.Fprintf(os.Stderr, "preflight error: %v\n", err)
		return config.ExitRuntime
	}
	fmt.Println(runID)
	return config.ExitOK
}

func runWarpPutCmd(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("warp put", flag.ContinueOnError)
	cfgPath, runID, err := parseCommonFlags(fs, args, true)
	if err != nil {
		fmt.Fprintf(os.Stderr, "%v\n", err)
		return config.ExitUsage
	}

	creds, err := warp.GetS3Credentials()
	if err != nil {
		fmt.Fprintf(os.Stderr, "%v\n", err)
		return config.ExitUsage
	}

	cfg, err := config.LoadConfig(cfgPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "config error: %v\n", err)
		return config.ExitUsage
	}

	runDir := filepath.Join(cfg.EvidenceRoot, runID)
	r := runner.NewRunner(runDir)
	rec := phases.NewRecorder(runDir)

	lister := warp.NewDefaultS3Lister(cfg.S3Endpoints[0], cfg.S3Region, creds.AccessKeyID, creds.SecretAccessKey)

	if err := warp.RunPut(ctx, cfg, runDir, r, rec, lister); err != nil {
		fmt.Fprintf(os.Stderr, "warp put error: %v\n", err)
		return config.ExitRuntime
	}
	return config.ExitOK
}

func resolveSystem(cfg *config.Config, runDir string) string {
	if cfg == nil {
		return "agent"
	}
	sys := cfg.System
	if runDir != "" {
		if mData, err := os.ReadFile(filepath.Join(runDir, "manifest.json")); err == nil {
			var m struct {
				System string `json:"system"`
			}
			if json.Unmarshal(mData, &m) == nil && m.System != "" {
				sys = m.System
			}
		}
	}
	if sys == "" {
		sys = "agent"
	}
	return sys
}

func runWarpGetCmd(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("warp get", flag.ContinueOnError)
	cfgPath, runID, err := parseCommonFlags(fs, args, true)
	if err != nil {
		fmt.Fprintf(os.Stderr, "%v\n", err)
		return config.ExitUsage
	}

	if _, err := warp.GetS3Credentials(); err != nil {
		fmt.Fprintf(os.Stderr, "%v\n", err)
		return config.ExitUsage
	}

	cfg, err := config.LoadConfig(cfgPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "config error: %v\n", err)
		return config.ExitUsage
	}

	runDir := filepath.Join(cfg.EvidenceRoot, runID)
	if resolveSystem(cfg, runDir) == "lifecycle" {
		fmt.Fprintln(os.Stderr, "warp get is not supported for system lifecycle (settle-only)")
		return config.ExitUsage
	}
	r := runner.NewRunner(runDir)
	rec := phases.NewRecorder(runDir)

	if err := warp.RunGet(ctx, cfg, runDir, r, rec); err != nil {
		fmt.Fprintf(os.Stderr, "warp get error: %v\n", err)
		return config.ExitRuntime
	}
	return config.ExitOK
}

func runWaitCmd(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("wait", flag.ContinueOnError)
	var phase string
	fs.StringVar(&phase, "phase", "", "Wait phase: settle or resettle")
	var cfgPath, runID string
	fs.StringVar(&cfgPath, "config", "bench.json", "Path to bench.json config file")
	fs.StringVar(&runID, "run", "", "Run ID")
	if err := fs.Parse(args); err != nil {
		return config.ExitUsage
	}
	if runID == "" {
		fmt.Fprintln(os.Stderr, "--run is required")
		return config.ExitUsage
	}
	if phase != "settle" && phase != "resettle" {
		fmt.Fprintf(os.Stderr, "--phase must be 'settle' or 'resettle', got %q\n", phase)
		return config.ExitUsage
	}

	creds, err := warp.GetS3Credentials()
	if err != nil {
		fmt.Fprintf(os.Stderr, "%v\n", err)
		return config.ExitUsage
	}

	cfg, err := config.LoadConfig(cfgPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "config error: %v\n", err)
		return config.ExitUsage
	}

	runDir := filepath.Join(cfg.EvidenceRoot, runID)
	if phase == "resettle" && resolveSystem(cfg, runDir) == "lifecycle" {
		fmt.Fprintln(os.Stderr, "wait --phase resettle is not supported for system lifecycle (settle-only)")
		return config.ExitUsage
	}
	r := runner.NewRunner(runDir)
	rec := phases.NewRecorder(runDir)

	lister := warp.NewDefaultS3Lister(cfg.S3Endpoints[0], cfg.S3Region, creds.AccessKeyID, creds.SecretAccessKey)
	sampler := wait.NewDefaultListingSampler(lister, cfg.Bucket)

	if err := wait.RunWait(ctx, cfg, runDir, r, rec, sampler, phase); err != nil {
		fmt.Fprintf(os.Stderr, "wait finished: %v\n", err)
		var condErr *wait.WaitConditionError
		if errors.As(err, &condErr) {
			return config.ExitCondition // 3
		}
		return config.ExitRuntime // 1
	}
	return config.ExitOK
}

func runCollectCmd(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("collect", flag.ContinueOnError)
	cfgPath, runID, err := parseCommonFlags(fs, args, true)
	if err != nil {
		fmt.Fprintf(os.Stderr, "%v\n", err)
		return config.ExitUsage
	}

	cfg, err := config.LoadConfig(cfgPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "config error: %v\n", err)
		return config.ExitUsage
	}

	runDir := filepath.Join(cfg.EvidenceRoot, runID)
	cfg.System = resolveSystem(cfg, runDir)
	r := runner.NewRunner(runDir)

	if err := collect.RunCollect(ctx, cfg, runDir, r); err != nil {
		fmt.Fprintf(os.Stderr, "collect error: %v\n", err)
		return config.ExitRuntime
	}
	return config.ExitOK
}


func runPackCmd(_ context.Context, args []string) int {
	fs := flag.NewFlagSet("pack", flag.ContinueOnError)
	var evidenceDir string
	fs.StringVar(&evidenceDir, "evidence", "", "Evidence directory")
	cfgPath, runID, _ := parseCommonFlags(fs, args, false)

	targetDir := evidenceDir
	if targetDir == "" && runID != "" {
		cfg, err := config.LoadConfig(cfgPath)
		if err == nil {
			targetDir = filepath.Join(cfg.EvidenceRoot, runID)
		}
	}
	if targetDir == "" {
		fmt.Fprintln(os.Stderr, "Either --evidence <dir> or --run <RUN_ID> is required")
		return config.ExitUsage
	}

	tarPath, err := pack.PackRun(targetDir, "")
	if err != nil {
		fmt.Fprintf(os.Stderr, "pack error: %v\n", err)
		return config.ExitRuntime
	}
	fmt.Printf("Created archive: %s\n", tarPath)
	return config.ExitOK
}


func runExportCmd(_ context.Context, args []string) int {
	fs := flag.NewFlagSet("export", flag.ContinueOnError)
	var evidenceDir, outDir string
	fs.StringVar(&evidenceDir, "evidence", "", "Evidence directory")
	fs.StringVar(&outDir, "out", "", "Output graphs directory")
	if err := fs.Parse(args); err != nil {
		return config.ExitUsage
	}
	if evidenceDir == "" {
		fmt.Fprintln(os.Stderr, "--evidence <dir> is required")
		return config.ExitUsage
	}

	if outDir == "" {
		outDir = filepath.Join(evidenceDir, "graphs")
	}

	if err := export.ExportRun(evidenceDir, outDir); err != nil {
		fmt.Fprintf(os.Stderr, "export error: %v\n", err)
		return config.ExitRuntime
	}
	return config.ExitOK
}

func runCompareCmd(_ context.Context, args []string) int {
	fs := flag.NewFlagSet("compare", flag.ContinueOnError)
	var evidenceDirs stringSliceFlag
	var outDir string
	fs.Var(&evidenceDirs, "evidence", "Evidence directory (must be specified exactly twice)")
	fs.StringVar(&outDir, "out", "", "Output directory")
	if err := fs.Parse(args); err != nil {
		return config.ExitUsage
	}

	code, err := compare.RunCompare(evidenceDirs, outDir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "compare error: %v\n", err)
	}
	return code
}

type stringSliceFlag []string

func (s *stringSliceFlag) String() string {
	return strings.Join(*s, ",")
}

func (s *stringSliceFlag) Set(val string) error {
	*s = append(*s, val)
	return nil
}

func runMarkCmd(_ context.Context, args []string) int {
	fs := flag.NewFlagSet("mark", flag.ContinueOnError)
	var name string
	fs.StringVar(&name, "name", "", "Mark event description")
	cfgPath, runID, err := parseCommonFlags(fs, args, true)
	if err != nil {
		fmt.Fprintf(os.Stderr, "%v\n", err)
		return config.ExitUsage
	}
	if name == "" {
		fmt.Fprintln(os.Stderr, "--name <text> is required")
		return config.ExitUsage
	}

	cfg, err := config.LoadConfig(cfgPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "config error: %v\n", err)
		return config.ExitUsage
	}

	runDir := filepath.Join(cfg.EvidenceRoot, runID)
	rec := phases.NewRecorder(runDir)
	if err := rec.Mark(name); err != nil {
		fmt.Fprintf(os.Stderr, "mark error: %v\n", err)
		return config.ExitRuntime
	}
	return config.ExitOK
}
