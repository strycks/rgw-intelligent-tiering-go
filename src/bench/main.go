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
	"syscall"

	"github.com/strycks/rgw-tiering-bench/collect"
	"github.com/strycks/rgw-tiering-bench/config"
	"github.com/strycks/rgw-tiering-bench/export"
	"github.com/strycks/rgw-tiering-bench/pack"
	"github.com/strycks/rgw-tiering-bench/phases"
	"github.com/strycks/rgw-tiering-bench/preflight"
	"github.com/strycks/rgw-tiering-bench/report"
	"github.com/strycks/rgw-tiering-bench/runner"
	"github.com/strycks/rgw-tiering-bench/verify"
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
	case "verify":
		return runVerifyCmd(ctx, rest)
	case "pack":
		return runPackCmd(ctx, rest)
	case "report":
		return runReportCmd(ctx, rest)
	case "export":
		return runExportCmd(ctx, rest)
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
  wait         Wait until cluster is settled or quiet (--until settled|quiet)
  collect      Collect container logs, inspect details, and Prometheus data
  verify       Evaluate verification checks V-01..V-15
  pack         Perform secret scan and package evidence archive
  report       Generate report.md from evidence directory
  export       Export evidence to graphs CSV files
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

func runPreflightCmd(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("preflight", flag.ContinueOnError)
	var cfgPath string
	fs.StringVar(&cfgPath, "config", "bench.json", "Path to bench.json config file")
	if err := fs.Parse(args); err != nil {
		return config.ExitUsage
	}

	cfg, err := config.LoadConfig(cfgPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "config error: %v\n", err)
		return config.ExitUsage
	}

	tempRunID := preflight.GenerateRunID()
	r := runner.NewRunner(filepath.Join(cfg.EvidenceRoot, tempRunID))
	runID, err := preflight.ExecutePreflight(ctx, cfg, r)
	if err != nil {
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

	cfg, err := config.LoadConfig(cfgPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "config error: %v\n", err)
		return config.ExitUsage
	}

	runDir := filepath.Join(cfg.EvidenceRoot, runID)
	r := runner.NewRunner(runDir)
	rec := phases.NewRecorder(runDir)

	ak := os.Getenv("AWS_ACCESS_KEY_ID")
	sk := os.Getenv("AWS_SECRET_ACCESS_KEY")
	var lister warp.S3Lister
	if len(cfg.S3Endpoints) > 0 && ak != "" && sk != "" {
		lister = warp.NewDefaultS3Lister(cfg.S3Endpoints[0], cfg.S3Region, ak, sk)
	}

	daySeconds := readDaySeconds(runDir)

	if err := warp.RunPut(ctx, cfg, runDir, r, rec, lister, daySeconds); err != nil {
		fmt.Fprintf(os.Stderr, "warp put error: %v\n", err)
		return config.ExitRuntime
	}
	return config.ExitOK
}

func runWarpGetCmd(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("warp get", flag.ContinueOnError)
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
	r := runner.NewRunner(runDir)
	rec := phases.NewRecorder(runDir)

	daySeconds := readDaySeconds(runDir)

	if err := warp.RunGet(ctx, cfg, runDir, r, rec, daySeconds); err != nil {
		fmt.Fprintf(os.Stderr, "warp get error: %v\n", err)
		return config.ExitRuntime
	}
	return config.ExitOK
}

func runWaitCmd(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("wait", flag.ContinueOnError)
	var until string
	fs.StringVar(&until, "until", "", "Wait condition: settled or quiet")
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
	if until != "settled" && until != "quiet" {
		fmt.Fprintf(os.Stderr, "--until must be 'settled' or 'quiet', got %q\n", until)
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

	ak := os.Getenv("AWS_ACCESS_KEY_ID")
	sk := os.Getenv("AWS_SECRET_ACCESS_KEY")
	var sampler wait.ListingSampler
	if len(cfg.S3Endpoints) > 0 && ak != "" && sk != "" {
		lister := warp.NewDefaultS3Lister(cfg.S3Endpoints[0], cfg.S3Region, ak, sk)
		sampler = wait.NewDefaultListingSampler(lister, cfg.Bucket)
	}

	if err := wait.RunWait(ctx, cfg, runDir, r, rec, sampler, until); err != nil {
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
	r := runner.NewRunner(runDir)

	if err := collect.RunCollect(ctx, cfg, runDir, r); err != nil {
		fmt.Fprintf(os.Stderr, "collect error: %v\n", err)
		return config.ExitRuntime
	}
	return config.ExitOK
}

func runVerifyCmd(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("verify", flag.ContinueOnError)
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

	checks, err := verify.RunAndSaveChecks(targetDir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "verify error: %v\n", err)
		return config.ExitRuntime
	}

	failed := false
	for _, c := range checks {
		if c.Status == "FAIL" {
			failed = true
			fmt.Fprintf(os.Stderr, "CHECK FAIL: %s - %s: %s\n", c.ID, c.Name, c.Reason)
		}
	}
	if failed {
		return config.ExitRuntime
	}
	return config.ExitOK
}

func runPackCmd(ctx context.Context, args []string) int {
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

func runReportCmd(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("report", flag.ContinueOnError)
	var evidenceDir, outPath string
	fs.StringVar(&evidenceDir, "evidence", "", "Evidence directory")
	fs.StringVar(&outPath, "out", "", "Output report.md path")
	if err := fs.Parse(args); err != nil {
		return config.ExitUsage
	}
	if evidenceDir == "" {
		fmt.Fprintln(os.Stderr, "--evidence <dir> is required")
		return config.ExitUsage
	}

	if err := report.GenerateReport(evidenceDir, outPath); err != nil {
		fmt.Fprintf(os.Stderr, "report error: %v\n", err)
		return config.ExitRuntime
	}
	return config.ExitOK
}

func runExportCmd(ctx context.Context, args []string) int {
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

func runMarkCmd(ctx context.Context, args []string) int {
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
