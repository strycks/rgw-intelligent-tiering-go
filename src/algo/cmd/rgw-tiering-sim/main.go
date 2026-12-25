// SPDX-License-Identifier: LGPL-2.1-or-later

// Package main provides the command-line interface for the RGW tiering simulator.
// Spec reference: docs/PLANS/algo/FIX_v1.md §9.1, §9.3, §9.5, docs/PLANS/algo/FIX_v2.md §5.1, §6.1, §6.2, §7.7, docs/PLANS/algo/FIX_v3.md §6
// Key Invariant: Independent size category pipelines; fail-closed on unknown categories and missing inputs.
// Boundary: Simulator CLI entrypoint and subcommand dispatch.

package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/policy"
	"github.com/strycks/rgw-tiering-algo/internal/aggregate"
	"github.com/strycks/rgw-tiering-algo/internal/artifact"
	"github.com/strycks/rgw-tiering-algo/internal/config"
	"github.com/strycks/rgw-tiering-algo/internal/cost"
	"github.com/strycks/rgw-tiering-algo/internal/fast"
	"github.com/strycks/rgw-tiering-algo/internal/fullsim"
	"github.com/strycks/rgw-tiering-algo/internal/gen"
	"github.com/strycks/rgw-tiering-algo/internal/recency"
	"github.com/strycks/rgw-tiering-algo/internal/report"
	"github.com/strycks/rgw-tiering-algo/internal/trace"
	"github.com/strycks/rgw-tiering-algo/internal/viterbi"
)

var runIDRegex = regexp.MustCompile(`^[0-9A-Za-z._-]{1,64}$`)

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	cmd := os.Args[1]
	args := os.Args[2:]

	var err error
	switch cmd {
	case "gen":
		err = handleGen(args)
	case "opt":
		err = handleOpt(args)
	case "sweep":
		err = handleSweep(args)
	case "simulate":
		err = handleSimulate(args)
	case "propose":
		err = handlePropose(args)
	case "recency":
		err = handleRecency(args)
	case "report":
		err = handleReport(args)
	case "run":
		err = handleRun(args)
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n", cmd)
		printUsage()
		os.Exit(1)
	}

	if err != nil {
		msg := err.Error()
		if !strings.HasPrefix(msg, cmd+":") && !strings.HasPrefix(msg, cmd+" [") {
			msg = cmd + ": " + msg
		}
		fmt.Fprintf(os.Stderr, "error: %s\n", strings.ReplaceAll(msg, "\n", " "))
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Fprintf(os.Stderr, "Usage: rgw-tiering-sim <subcommand> [flags]\n")
	fmt.Fprintf(os.Stderr, "Subcommands:\n")
	fmt.Fprintf(os.Stderr, "  gen      --config <synthetic.json> --out-dir <dir>\n")
	fmt.Fprintf(os.Stderr, "  opt      --experiment <exp.json> --category <name> --out <opt.json> [--trace <trace>]\n")
	fmt.Fprintf(os.Stderr, "  sweep    --experiment <exp.json> --category <name> --opt <opt.json> --out <sweep.json> [--trace <trace>]\n")
	fmt.Fprintf(os.Stderr, "  simulate --experiment <exp.json> --category <name> --sweep <sweep.json> --opt <opt.json> --out <full.json> [--trace <trace>]\n")
	fmt.Fprintf(os.Stderr, "  propose  --experiment <exp.json> --category <name> --full <full.json> --out-dir <dir>\n")
	fmt.Fprintf(os.Stderr, "  recency  --experiment <exp.json> --category <name> --opt <opt.json> --out <recency.json> [--trace <trace>] [--idle-days 30,90] [--min-size-bytes 131072]\n")
	fmt.Fprintf(os.Stderr, "  report   --run-dir <dir> --out <report.md>\n")
	fmt.Fprintf(os.Stderr, "  run      --experiment <exp.json> --out-dir <dir> [--run-id <id>] [--recency-idle-days 30,90] [--recency-min-size-bytes 131072]\n")
}

func writeAtomicFile(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("mkdir for %s: %w", path, err)
	}
	tmpFile, err := os.CreateTemp(dir, fmt.Sprintf("%s.tmp.*", filepath.Base(path)))
	if err != nil {
		return fmt.Errorf("create temp for %s: %w", path, err)
	}
	tmpName := tmpFile.Name()
	if _, err := tmpFile.Write(data); err != nil {
		tmpFile.Close()
		os.Remove(tmpName)
		return fmt.Errorf("write temp for %s: %w", path, err)
	}
	if err := tmpFile.Close(); err != nil {
		os.Remove(tmpName)
		return fmt.Errorf("close temp for %s: %w", path, err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		os.Remove(tmpName)
		return fmt.Errorf("rename temp for %s: %w", path, err)
	}
	return nil
}

func checkOutDirEmpty(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("read out-dir %s: %w", dir, err)
	}
	if len(entries) > 0 {
		return fmt.Errorf("out-dir %s is not empty", dir)
	}
	return nil
}

func findCategory(exp *config.Experiment, name string) (config.SizeCategory, error) {
	if name == "" {
		return config.SizeCategory{}, fmt.Errorf("--category is required")
	}
	for _, cat := range exp.SizeCategories {
		if cat.Name == name {
			return cat, nil
		}
	}
	return config.SizeCategory{}, fmt.Errorf("category %q not found in experiment size_categories", name)
}

func handleGen(args []string) error {
	fs := flag.NewFlagSet("gen", flag.ContinueOnError)
	configPath := fs.String("config", "", "path to synthetic trace config JSON")
	outDir := fs.String("out-dir", "", "output directory for generated trace files")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *configPath == "" || *outDir == "" {
		return fmt.Errorf("both --config and --out-dir must be specified")
	}

	cfg, cfgSHA256, err := gen.LoadConfig(*configPath)
	if err != nil {
		return fmt.Errorf("failed to load gen config: %w", err)
	}

	if err := os.MkdirAll(*outDir, 0755); err != nil {
		return fmt.Errorf("failed to create out-dir %s: %w", *outDir, err)
	}

	meta, err := gen.Generate(cfg, cfgSHA256, *outDir)
	if err != nil {
		return fmt.Errorf("gen: generate trace: %w", err)
	}
	fmt.Fprintf(os.Stderr, "gen: created %d objects across %d days\n", cfg.NObjects, meta.NDays)
	return nil
}

func handleOpt(args []string) error {
	fs := flag.NewFlagSet("opt", flag.ContinueOnError)
	expPath := fs.String("experiment", "", "path to experiment.json")
	catName := fs.String("category", "", "size category name")
	traceOverride := fs.String("trace", "", "optional path to trace file override")
	outPath := fs.String("out", "", "output path for opt.json")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *expPath == "" || *catName == "" || *outPath == "" {
		return fmt.Errorf("all of --experiment, --category, and --out must be specified")
	}

	exp, err := config.Load(*expPath)
	if err != nil {
		return fmt.Errorf("opt: failed to load experiment: %w", err)
	}
	cat, err := findCategory(exp, *catName)
	if err != nil {
		return fmt.Errorf("opt: %w", err)
	}
	if *traceOverride != "" {
		exp.ResolvedTrace = *traceOverride
	}

	cm, err := cost.Load(exp.ResolvedCost)
	if err != nil {
		return fmt.Errorf("opt: failed to load cost model: %w", err)
	}

	basePol, err := loadPolicy(exp.ResolvedBasePol)
	if err != nil {
		return fmt.Errorf("opt: failed to load base policy: %w", err)
	}

	if err := cost.ValidateAgainstPolicy(cm, basePol); err != nil {
		return fmt.Errorf("opt: cost model does not match policy: %w", err)
	}

	ds, err := loadAndAggregateDataset(exp, cat.SizeBytes)
	if err != nil {
		return fmt.Errorf("opt: failed to load dataset: %w", err)
	}

	windows, err := exp.Windows(ds.TraceMeta)
	if err != nil {
		return fmt.Errorf("opt: resolve windows: %w", err)
	}

	optData, err := executeOpt(ds, cm, basePol, windows, cat, *outPath)
	if err != nil {
		return fmt.Errorf("opt: %w", err)
	}
	fmt.Fprintf(os.Stderr, "opt: train_total=%.6g test_total=%.6g full_total=%.6g\n",
		optData.Train.Total, optData.Test.Total, optData.Full.Total)
	return nil
}

func executeOpt(
	ds *aggregate.Dataset,
	cm *cost.Model,
	basePol policy.Policy,
	windows config.Windows,
	cat config.SizeCategory,
	outPath string,
) (*artifact.OPTData, error) {
	i0 := 0
	initialStorageClass := basePol.Tiers[0].StorageClass

	tierOrder := make([]string, len(basePol.Tiers))
	for i, t := range basePol.Tiers {
		tierOrder[i] = t.StorageClass
	}

	optData, err := viterbi.ComputeSummary(ds, cm, tierOrder, i0, initialStorageClass, windows, "")
	if err != nil {
		return nil, err
	}
	optData.Schema = artifact.SchemaOptV3
	optData.Category = artifact.Category{
		Name:      cat.Name,
		SizeBytes: cat.SizeBytes,
	}

	if outPath != "" {
		if err := artifact.WriteJSON(outPath, optData); err != nil {
			return nil, fmt.Errorf("write opt summary: %w", err)
		}
	}
	return optData, nil
}

func handleSweep(args []string) error {
	fs := flag.NewFlagSet("sweep", flag.ContinueOnError)
	expPath := fs.String("experiment", "", "path to experiment.json")
	catName := fs.String("category", "", "size category name")
	optPath := fs.String("opt", "", "path to opt.json")
	traceOverride := fs.String("trace", "", "optional path to trace file override")
	outPath := fs.String("out", "", "output path for sweep.json")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *expPath == "" || *catName == "" || *optPath == "" || *outPath == "" {
		return fmt.Errorf("all of --experiment, --category, --opt, and --out must be specified")
	}

	exp, err := config.Load(*expPath)
	if err != nil {
		return fmt.Errorf("sweep: failed to load experiment: %w", err)
	}
	cat, err := findCategory(exp, *catName)
	if err != nil {
		return fmt.Errorf("sweep: %w", err)
	}
	if *traceOverride != "" {
		exp.ResolvedTrace = *traceOverride
	}

	var optData artifact.OPTData
	if err := artifact.ReadJSON(*optPath, &optData, artifact.SchemaOptV3); err != nil {
		return fmt.Errorf("sweep: failed to read opt.json: %w", err)
	}
	if optData.Category.Name != cat.Name || optData.Category.SizeBytes != cat.SizeBytes {
		return fmt.Errorf("sweep: opt.json category mismatch: got %s (%d), want %s (%d)",
			optData.Category.Name, optData.Category.SizeBytes, cat.Name, cat.SizeBytes)
	}

	cm, err := cost.Load(exp.ResolvedCost)
	if err != nil {
		return fmt.Errorf("sweep: failed to load cost model: %w", err)
	}

	basePol, err := loadPolicy(exp.ResolvedBasePol)
	if err != nil {
		return fmt.Errorf("sweep: failed to load base policy: %w", err)
	}

	if err := cost.ValidateAgainstPolicy(cm, basePol); err != nil {
		return fmt.Errorf("sweep: cost model does not match policy: %w", err)
	}

	ds, err := loadAndAggregateDataset(exp, cat.SizeBytes)
	if err != nil {
		return fmt.Errorf("sweep: failed to load dataset: %w", err)
	}

	windows, err := exp.Windows(ds.TraceMeta)
	if err != nil {
		return fmt.Errorf("sweep: resolve windows: %w", err)
	}

	thetaGrid, err := fast.BuildThetaGrid(exp.ThetaGrid, basePol)
	if err != nil {
		return fmt.Errorf("sweep: build theta grid: %w", err)
	}

	sweepData, err := executeSweep(exp, ds, cm, basePol, windows, thetaGrid, &optData, cat, *outPath)
	if err != nil {
		return fmt.Errorf("sweep: %w", err)
	}
	fmt.Fprintf(os.Stderr, "sweep: evaluated %d alphas, top_k candidates=%d\n",
		len(sweepData.Alphas), len(sweepData.TopK))
	return nil
}

func executeSweep(
	exp *config.Experiment,
	ds *aggregate.Dataset,
	cm *cost.Model,
	basePol policy.Policy,
	windows config.Windows,
	thetaGrid []float64,
	optData *artifact.OPTData,
	cat config.SizeCategory,
	outPath string,
) (*artifact.SweepData, error) {
	i0 := 0

	sweepData, err := fast.Sweep(ds, cm, basePol, i0, windows, thetaGrid, exp, optData)
	if err != nil {
		return nil, err
	}
	sweepData.Schema = artifact.SchemaSweepV3
	sweepData.Category = artifact.Category{
		Name:      cat.Name,
		SizeBytes: cat.SizeBytes,
	}

	if err := artifact.WriteJSON(outPath, sweepData); err != nil {
		return nil, fmt.Errorf("write %s: %w", outPath, err)
	}
	return sweepData, nil
}

func handleSimulate(args []string) error {
	fs := flag.NewFlagSet("simulate", flag.ContinueOnError)
	expPath := fs.String("experiment", "", "path to experiment.json")
	catName := fs.String("category", "", "size category name")
	traceOverride := fs.String("trace", "", "optional path to trace file override")
	sweepPath := fs.String("sweep", "", "path to sweep.json")
	optPath := fs.String("opt", "", "path to opt.json")
	outPath := fs.String("out", "", "output path for full.json")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *expPath == "" || *catName == "" || *sweepPath == "" || *optPath == "" || *outPath == "" {
		return fmt.Errorf("all of --experiment, --category, --sweep, --opt, and --out must be specified")
	}

	exp, err := config.Load(*expPath)
	if err != nil {
		return fmt.Errorf("simulate: failed to load experiment: %w", err)
	}
	cat, err := findCategory(exp, *catName)
	if err != nil {
		return fmt.Errorf("simulate: %w", err)
	}
	if *traceOverride != "" {
		exp.ResolvedTrace = *traceOverride
	}

	cm, err := cost.Load(exp.ResolvedCost)
	if err != nil {
		return fmt.Errorf("simulate: failed to load cost model: %w", err)
	}

	basePol, err := loadPolicy(exp.ResolvedBasePol)
	if err != nil {
		return fmt.Errorf("simulate: failed to load base policy: %w", err)
	}

	if err := cost.ValidateAgainstPolicy(cm, basePol); err != nil {
		return fmt.Errorf("simulate: cost model mismatch with base policy: %w", err)
	}

	ds, err := loadAndAggregateDataset(exp, cat.SizeBytes)
	if err != nil {
		return fmt.Errorf("simulate: failed to load dataset: %w", err)
	}

	windows, err := exp.Windows(ds.TraceMeta)
	if err != nil {
		return fmt.Errorf("simulate: windows error: %w", err)
	}

	var sweepData artifact.SweepData
	if err := artifact.ReadJSON(*sweepPath, &sweepData, artifact.SchemaSweepV3); err != nil {
		return fmt.Errorf("simulate: failed to read sweep.json: %w", err)
	}
	if sweepData.Category.Name != cat.Name || sweepData.Category.SizeBytes != cat.SizeBytes {
		return fmt.Errorf("simulate: sweep.json category mismatch: got %s (%d), want %s (%d)",
			sweepData.Category.Name, sweepData.Category.SizeBytes, cat.Name, cat.SizeBytes)
	}

	var optData artifact.OPTData
	if err := artifact.ReadJSON(*optPath, &optData, artifact.SchemaOptV3); err != nil {
		return fmt.Errorf("simulate: failed to read opt.json: %w", err)
	}
	if optData.Category.Name != cat.Name || optData.Category.SizeBytes != cat.SizeBytes {
		return fmt.Errorf("simulate: opt.json category mismatch: got %s (%d), want %s (%d)",
			optData.Category.Name, optData.Category.SizeBytes, cat.Name, cat.SizeBytes)
	}

	labels := make(map[string]string, len(ds.Objects))
	for _, obj := range ds.Objects {
		labels[obj.ID] = obj.Class
	}

	fullData, err := executeSimulate(exp, ds, cm, basePol, windows, &sweepData, &optData, labels, cat, *outPath)
	if err != nil {
		return fmt.Errorf("simulate: %w", err)
	}
	fmt.Fprintf(os.Stderr, "simulate: completed %d candidates\n", len(fullData.Candidates))
	return nil
}

func executeSimulate(
	exp *config.Experiment,
	ds *aggregate.Dataset,
	cm *cost.Model,
	basePol policy.Policy,
	windows config.Windows,
	sweepData *artifact.SweepData,
	optData *artifact.OPTData,
	labels map[string]string,
	cat config.SizeCategory,
	outPath string,
) (*artifact.FullData, error) {
	return fullsim.ExecuteSimulate(exp, ds, cm, basePol, windows, sweepData, optData, labels, cat, outPath)
}

func handlePropose(args []string) error {
	fs := flag.NewFlagSet("propose", flag.ContinueOnError)
	expPath := fs.String("experiment", "", "path to experiment.json")
	catName := fs.String("category", "", "size category name")
	fullPath := fs.String("full", "", "path to full.json")
	outDir := fs.String("out-dir", "", "output directory for proposal artifacts")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *expPath == "" || *catName == "" || *fullPath == "" || *outDir == "" {
		return fmt.Errorf("all of --experiment, --category, --full, and --out-dir must be specified")
	}

	exp, err := config.Load(*expPath)
	if err != nil {
		return fmt.Errorf("propose: load experiment: %w", err)
	}
	cat, err := findCategory(exp, *catName)
	if err != nil {
		return fmt.Errorf("propose: %w", err)
	}

	basePol, err := loadPolicy(exp.ResolvedBasePol)
	if err != nil {
		return fmt.Errorf("propose: load base policy: %w", err)
	}

	var fullData artifact.FullData
	if err := artifact.ReadJSON(*fullPath, &fullData, artifact.SchemaFullV3); err != nil {
		return fmt.Errorf("propose: read full.json: %w", err)
	}
	if fullData.Category.Name != cat.Name || fullData.Category.SizeBytes != cat.SizeBytes {
		return fmt.Errorf("propose: full.json category mismatch: got %s (%d), want %s (%d)",
			fullData.Category.Name, fullData.Category.SizeBytes, cat.Name, cat.SizeBytes)
	}

	propData, propPol, err := report.Propose(exp, &fullData, basePol)
	if err != nil {
		return fmt.Errorf("propose: %w", err)
	}

	if err := report.WriteProposal(*outDir, propData, propPol); err != nil {
		return fmt.Errorf("propose: write proposal: %w", err)
	}

	chosenStr := "none"
	if propData.ChosenID != nil {
		chosenStr = *propData.ChosenID
	}
	fmt.Fprintf(os.Stderr, "propose: status=%s chosen_id=%s pareto=%d\n",
		propData.Status, chosenStr, len(propData.Pareto))
	return nil
}

func handleReport(args []string) error {
	fs := flag.NewFlagSet("report", flag.ContinueOnError)
	runDir := fs.String("run-dir", "", "path to run output directory")
	outPath := fs.String("out", "", "output path for report.md")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *runDir == "" || *outPath == "" {
		return fmt.Errorf("both --run-dir and --out must be specified")
	}

	mdContent, err := report.GenerateMarkdownReport(*runDir)
	if err != nil {
		return fmt.Errorf("generate report: %w", err)
	}

	if err := writeAtomicFile(*outPath, []byte(mdContent)); err != nil {
		return fmt.Errorf("write report: %w", err)
	}

	fmt.Fprintf(os.Stderr, "report: wrote report to %s (%d bytes)\n", *outPath, len(mdContent))
	return nil
}

func parseIdleDays(s string) ([]int64, error) {
	if s == "" {
		return nil, fmt.Errorf("cannot be empty")
	}
	parts := strings.Split(s, ",")
	res := make([]int64, len(parts))
	for i, p := range parts {
		if strings.ContainsAny(p, " \t\r\n") {
			return nil, fmt.Errorf("contains whitespace: %q", p)
		}
		val, err := strconv.ParseInt(p, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid integer %q: %w", p, err)
		}
		res[i] = val
	}
	return res, nil
}

func buildRecencyData(
	exp *config.Experiment,
	cat config.SizeCategory,
	optData *artifact.OPTData,
	ds *aggregate.Dataset,
	cm *cost.Model,
	basePol policy.Policy,
	windows config.Windows,
	idleDays []int64,
	minSizeBytes int64,
) (*artifact.RecencyData, error) {
	tiers := make([]string, len(basePol.Tiers))
	for i, t := range basePol.Tiers {
		tiers[i] = t.StorageClass
	}
	initialTier := tiers[0]

	// Cross-check with optData: tiers, initial_tier, windows, category must match
	if optData.Category.Name != cat.Name || optData.Category.SizeBytes != cat.SizeBytes {
		return nil, fmt.Errorf("opt.json category mismatch: got %s (%d), want %s (%d)",
			optData.Category.Name, optData.Category.SizeBytes, cat.Name, cat.SizeBytes)
	}
	if len(tiers) != len(optData.Tiers) {
		return nil, fmt.Errorf("opt.json tiers count mismatch: got %d, want %d", len(optData.Tiers), len(tiers))
	}
	for i := range tiers {
		if tiers[i] != optData.Tiers[i] {
			return nil, fmt.Errorf("opt.json tier mismatch at %d: got %s, want %s", i, optData.Tiers[i], tiers[i])
		}
	}
	if initialTier != optData.InitialTier {
		return nil, fmt.Errorf("opt.json initial_tier mismatch: got %s, want %s", optData.InitialTier, initialTier)
	}
	if windows.TrainStart != optData.Windows.TrainStart || windows.Split != optData.Windows.Split || windows.End != optData.Windows.End {
		return nil, fmt.Errorf("opt.json windows mismatch: got [%d,%d,%d), want [%d,%d,%d)",
			optData.Windows.TrainStart, optData.Windows.Split, optData.Windows.End,
			windows.TrainStart, windows.Split, windows.End)
	}

	cfg := recency.Config{
		IdleDays:           idleDays,
		MinObjectSizeBytes: minSizeBytes,
	}

	res, err := recency.Run(ds, cm, tiers, 0, cfg, windows)
	if err != nil {
		return nil, fmt.Errorf("run recency replay: %w", err)
	}

	resolvedObj, err := config.ResolveObjective(exp, basePol)
	if err != nil {
		return nil, fmt.Errorf("resolve objective: %w", err)
	}

	train := res.Train
	test := res.Test

	feas, viol := fast.CheckFeasibility(resolvedObj, train)
	feasTest, _ := fast.CheckFeasibility(resolvedObj, test)

	if optData.Train.Total > 0 {
		r := train.Total / optData.Train.Total
		train.RatioToOpt = &r
	}
	if optData.Test.Total > 0 {
		r := test.Total / optData.Test.Total
		test.RatioToOpt = &r
	}

	recData := &artifact.RecencyData{
		Schema: artifact.SchemaRecencyV1,
		Category: artifact.Category{
			Name:      cat.Name,
			SizeBytes: cat.SizeBytes,
		},
		Tiers:              tiers,
		InitialTier:        initialTier,
		Windows:            optData.Windows,
		IdleDays:           idleDays,
		MinObjectSizeBytes: minSizeBytes,
		Feasible:           feas,
		Violation:          viol,
		FeasibleTest:       feasTest,
		Train:              train,
		Test:               test,
		Transitions:        res.Transitions,
		FinalTierFraction:  res.FinalTierFraction,
		ByClass:            res.ByClass,
	}

	if err := recData.Validate(); err != nil {
		return nil, fmt.Errorf("validate recency data: %w", err)
	}

	return recData, nil
}

func handleRecency(args []string) error {
	fs := flag.NewFlagSet("recency", flag.ContinueOnError)
	expPath := fs.String("experiment", "", "path to experiment.json")
	catName := fs.String("category", "", "size category name")
	optPath := fs.String("opt", "", "path to opt.json")
	traceOverride := fs.String("trace", "", "optional path to trace file override")
	outPath := fs.String("out", "", "output path for recency.json")
	idleDaysFlag := fs.String("idle-days", "30,90", "comma-separated idle days")
	minSizeFlag := fs.Int64("min-size-bytes", 131072, "min object size in bytes")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *expPath == "" || *catName == "" || *optPath == "" || *outPath == "" {
		return fmt.Errorf("all of --experiment, --category, --opt, and --out must be specified")
	}

	idleDays, err := parseIdleDays(*idleDaysFlag)
	if err != nil {
		return fmt.Errorf("recency: invalid --idle-days: %w", err)
	}

	exp, err := config.Load(*expPath)
	if err != nil {
		return fmt.Errorf("recency: load experiment: %w", err)
	}
	cat, err := findCategory(exp, *catName)
	if err != nil {
		return fmt.Errorf("recency: %w", err)
	}
	if *traceOverride != "" {
		exp.ResolvedTrace = *traceOverride
	}

	var optData artifact.OPTData
	if err := artifact.ReadJSON(*optPath, &optData, artifact.SchemaOptV3); err != nil {
		return fmt.Errorf("recency: read opt.json: %w", err)
	}

	cm, err := cost.Load(exp.ResolvedCost)
	if err != nil {
		return fmt.Errorf("recency: load cost model: %w", err)
	}

	basePol, err := loadPolicy(exp.ResolvedBasePol)
	if err != nil {
		return fmt.Errorf("recency: load base policy: %w", err)
	}

	if err := cost.ValidateAgainstPolicy(cm, basePol); err != nil {
		return fmt.Errorf("recency: cost model mismatch with policy: %w", err)
	}

	ds, err := loadAndAggregateDataset(exp, cat.SizeBytes)
	if err != nil {
		return fmt.Errorf("recency: %w", err)
	}

	windows, err := exp.Windows(ds.TraceMeta)
	if err != nil {
		return fmt.Errorf("recency: resolve windows: %w", err)
	}

	recData, err := buildRecencyData(exp, cat, &optData, ds, cm, basePol, windows, idleDays, *minSizeFlag)
	if err != nil {
		return fmt.Errorf("recency: %w", err)
	}

	if err := artifact.WriteJSON(*outPath, recData); err != nil {
		return fmt.Errorf("recency: write %s: %w", *outPath, err)
	}

	fmt.Fprintf(os.Stderr, "recency: category=%s train_total=%.6g test_total=%.6g\n",
		cat.Name, recData.Train.Total, recData.Test.Total)
	return nil
}

func handleRun(args []string) error {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	expPath := fs.String("experiment", "", "path to experiment.json")
	outDir := fs.String("out-dir", "", "output directory for run artifacts")
	runIDFlag := fs.String("run-id", "", "optional deterministic run ID")
	recencyIdleDaysFlag := fs.String("recency-idle-days", "30,90", "comma-separated idle days for recency baseline")
	recencyMinSizeFlag := fs.Int64("recency-min-size-bytes", 131072, "min object size in bytes for recency baseline")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *expPath == "" || *outDir == "" {
		return fmt.Errorf("both --experiment and --out-dir must be specified")
	}

	idleDays, err := parseIdleDays(*recencyIdleDaysFlag)
	if err != nil {
		return fmt.Errorf("run: invalid --recency-idle-days: %w", err)
	}
	if *recencyMinSizeFlag < 0 {
		return fmt.Errorf("run: --recency-min-size-bytes cannot be negative (%d)", *recencyMinSizeFlag)
	}

	exp, err := config.Load(*expPath)
	if err != nil {
		return fmt.Errorf("run: load experiment: %w", err)
	}

	basePol, err := loadPolicy(exp.ResolvedBasePol)
	if err != nil {
		return fmt.Errorf("run: load base policy: %w", err)
	}

	recCfg := recency.Config{
		IdleDays:           idleDays,
		MinObjectSizeBytes: *recencyMinSizeFlag,
	}
	if err := recCfg.Validate(len(basePol.Tiers)); err != nil {
		return fmt.Errorf("run: invalid recency config: %w", err)
	}

	if err := checkOutDirEmpty(*outDir); err != nil {
		return fmt.Errorf("run: %w", err)
	}

	runID := *runIDFlag
	if runID == "" {
		runID = time.Now().UTC().Format("20060102T150405Z")
	}
	if !runIDRegex.MatchString(runID) {
		return fmt.Errorf("run: invalid run-id %q: must match ^[0-9A-Za-z._-]{1,64}$", runID)
	}

	if err := os.MkdirAll(*outDir, 0755); err != nil {
		return fmt.Errorf("run: create out-dir: %w", err)
	}
	logsDir := filepath.Join(*outDir, "logs")
	if err := os.MkdirAll(logsDir, 0755); err != nil {
		return fmt.Errorf("run: create logs dir: %w", err)
	}

	// Step 1: Generate trace if synthetic
	if exp.GeneratorConfig != "" {
		traceDir := filepath.Join(*outDir, "trace")
		if err := os.MkdirAll(traceDir, 0755); err != nil {
			return fmt.Errorf("run: create trace dir: %w", err)
		}
		gCfg, gSha, err := gen.LoadConfig(exp.ResolvedGenConfig)
		if err != nil {
			return fmt.Errorf("run: load gen config: %w", err)
		}
		meta, err := gen.Generate(gCfg, gSha, traceDir)
		if err != nil {
			return fmt.Errorf("run: generate trace: %w", err)
		}
		exp.ResolvedTrace = filepath.Join(traceDir, "trace.csv.gz")

		genLog := fmt.Sprintf("step: gen\nconfig: %s\nseed: %d\nobjects: %d\ndays: %d\nsha256: %s\n",
			exp.ResolvedGenConfig, gCfg.Seed, gCfg.NObjects, meta.NDays, meta.TraceSHA256)
		if err := os.WriteFile(filepath.Join(logsDir, "gen.log"), []byte(genLog), 0644); err != nil {
			return fmt.Errorf("run: write gen.log: %w", err)
		}
	}

	cm, err := cost.Load(exp.ResolvedCost)
	if err != nil {
		return fmt.Errorf("run: load cost model: %w", err)
	}

	if err := cost.ValidateAgainstPolicy(cm, basePol); err != nil {
		return fmt.Errorf("run: cost model mismatch with policy: %w", err)
	}

	// Step 2: Write manifest.json
	traceMetaPath := filepath.Join(filepath.Dir(exp.ResolvedTrace), "trace.meta.json")
	manifestData, err := report.GenerateManifest(runID, *expPath, exp, cm, basePol, traceMetaPath)
	if err != nil {
		return fmt.Errorf("run: generate manifest: %w", err)
	}
	if err := artifact.WriteJSON(filepath.Join(*outDir, "manifest.json"), manifestData); err != nil {
		return fmt.Errorf("run: write manifest.json: %w", err)
	}

	// Step 3: Load count trace, write trace_summary.json and payback.json
	tr, err := trace.Load(exp.ResolvedTrace, exp.MaxObjects)
	if err != nil {
		return fmt.Errorf("run: load trace: %w", err)
	}

	windows, err := exp.Windows(tr.Meta)
	if err != nil {
		return fmt.Errorf("run: resolve windows: %w", err)
	}

	ds0, err := aggregate.Build(tr, exp.SizeCategories[0].SizeBytes)
	if err != nil {
		return fmt.Errorf("run: build dataset for summary: %w", err)
	}
	tsData, err := report.GenerateTraceSummary(ds0, windows)
	if err != nil {
		return fmt.Errorf("run: generate trace summary: %w", err)
	}
	if err := artifact.WriteJSON(filepath.Join(*outDir, "trace_summary.json"), tsData); err != nil {
		return fmt.Errorf("run: write trace_summary.json: %w", err)
	}

	tierNames := make([]string, len(basePol.Tiers))
	for i, t := range basePol.Tiers {
		tierNames[i] = t.StorageClass
	}
	pbData := report.GeneratePaybackData(cm, tierNames, exp.SizeCategories)
	if err := artifact.WriteJSON(filepath.Join(*outDir, "payback.json"), pbData); err != nil {
		return fmt.Errorf("run: write payback.json: %w", err)
	}

	thetaGrid, err := fast.BuildThetaGrid(exp.ThetaGrid, basePol)
	if err != nil {
		return fmt.Errorf("run: build theta grid: %w", err)
	}

	// Step 4..7: For each category
	for _, cat := range exp.SizeCategories {
		catDir := filepath.Join(*outDir, "categories", cat.Name)
		if err := os.MkdirAll(catDir, 0755); err != nil {
			return fmt.Errorf("run: create category dir %s: %w", cat.Name, err)
		}
		catLogsDir := filepath.Join(logsDir, cat.Name)
		if err := os.MkdirAll(catLogsDir, 0755); err != nil {
			return fmt.Errorf("run: create category logs dir %s: %w", cat.Name, err)
		}

		ds, err := aggregate.Build(tr, cat.SizeBytes)
		if err != nil {
			return fmt.Errorf("run [%s]: build dataset: %w", cat.Name, err)
		}

		catLabels := make(map[string]string, len(ds.Objects))
		for _, obj := range ds.Objects {
			catLabels[obj.ID] = obj.Class
		}

		// OPT
		optPath := filepath.Join(catDir, "opt.json")
		optData, err := executeOpt(ds, cm, basePol, windows, cat, optPath)
		if err != nil {
			return fmt.Errorf("run [%s]: opt: %w", cat.Name, err)
		}
		optLog := fmt.Sprintf("step: opt\ncategory: %s\nsize_bytes: %d\nobjects: %d\nwindows: train=[%d,%d) test=[%d,%d) full=[%d,%d)\ntrain_total: %.6g\ntest_total: %.6g\nfull_total: %.6g\n",
			cat.Name, cat.SizeBytes, len(ds.Objects), windows.TrainStart, windows.Split, windows.Split, windows.End, windows.TrainStart, windows.End,
			optData.Train.Total, optData.Test.Total, optData.Full.Total)
		if err := os.WriteFile(filepath.Join(catLogsDir, "opt.log"), []byte(optLog), 0644); err != nil {
			return fmt.Errorf("run [%s]: write opt.log: %w", cat.Name, err)
		}

		// Sweep
		sweepPath := filepath.Join(catDir, "sweep.json")
		sweepData, err := executeSweep(exp, ds, cm, basePol, windows, thetaGrid, optData, cat, sweepPath)
		if err != nil {
			return fmt.Errorf("run [%s]: sweep: %w", cat.Name, err)
		}
		var swLogSb strings.Builder
		swLogSb.WriteString(fmt.Sprintf("grid: min=%.6g max=%.6g rel_step=%.6g points=%d\n",
			sweepData.ThetaGrid.Min, sweepData.ThetaGrid.Max, sweepData.ThetaGrid.RelStep, len(sweepData.ThetaGrid.Values)))
		for _, a := range sweepData.Alphas {
			cdStr := "-"
			if a.CD != nil {
				cdStr = fmt.Sprintf("%d", a.CD.PairVisits)
			}
			swLogSb.WriteString(fmt.Sprintf("alpha=%.6g records_train=%d records_test=%d pairs_train=%d pairs_test=%d zero=%d below_min=%d above_max=%d cd_pair_visits=%s\n",
				a.Alpha, a.Counts.RecordsTrain, a.Counts.RecordsTest, a.Counts.PairsTrain, a.Counts.PairsTest,
				a.OutOfRange.Zero, a.OutOfRange.BelowMin, a.OutOfRange.AboveMax, cdStr))
			if a.OutOfRange.BelowMin+a.OutOfRange.AboveMax > 0 {
				swLogSb.WriteString(fmt.Sprintf("WARN out_of_range alpha=%.6g below_min=%d above_max=%d\n",
					a.Alpha, a.OutOfRange.BelowMin, a.OutOfRange.AboveMax))
			}
		}
		if err := os.WriteFile(filepath.Join(catLogsDir, "sweep.log"), []byte(swLogSb.String()), 0644); err != nil {
			return fmt.Errorf("run [%s]: write sweep.log: %w", cat.Name, err)
		}

		// Simulate
		fullPath := filepath.Join(catDir, "full.json")
		fullData, err := executeSimulate(exp, ds, cm, basePol, windows, sweepData, optData, catLabels, cat, fullPath)
		if err != nil {
			return fmt.Errorf("run [%s]: simulate: %w", cat.Name, err)
		}
		simLog := fmt.Sprintf("step: simulate\ncategory: %s\ncandidates_simulated: %d\ntiers: %d\n",
			cat.Name, len(fullData.Candidates), len(fullData.Tiers))
		if err := os.WriteFile(filepath.Join(catLogsDir, "simulate.log"), []byte(simLog), 0644); err != nil {
			return fmt.Errorf("run [%s]: write simulate.log: %w", cat.Name, err)
		}

		// Propose
		propData, propPol, err := report.Propose(exp, fullData, basePol)
		if err != nil {
			return fmt.Errorf("run [%s]: propose: %w", cat.Name, err)
		}
		if err := report.WriteProposal(catDir, propData, propPol); err != nil {
			return fmt.Errorf("run [%s]: write proposal: %w", cat.Name, err)
		}
		chosenIDStr := "none"
		if propData.ChosenID != nil {
			chosenIDStr = *propData.ChosenID
		}
		propLog := fmt.Sprintf("step: propose\ncategory: %s\nstatus: %s\nchosen_id: %s\npareto_count: %d\n",
			cat.Name, propData.Status, chosenIDStr, len(propData.Pareto))
		if err := os.WriteFile(filepath.Join(catLogsDir, "propose.log"), []byte(propLog), 0644); err != nil {
			return fmt.Errorf("run [%s]: write propose.log: %w", cat.Name, err)
		}

		// Recency
		recData, err := buildRecencyData(exp, cat, optData, ds, cm, basePol, windows, idleDays, *recencyMinSizeFlag)
		if err != nil {
			return fmt.Errorf("run [%s]: recency: %w", cat.Name, err)
		}
		recPath := filepath.Join(catDir, "recency.json")
		if err := artifact.WriteJSON(recPath, recData); err != nil {
			return fmt.Errorf("run [%s]: write recency.json: %w", cat.Name, err)
		}
		var idleStrs []string
		for _, d := range idleDays {
			idleStrs = append(idleStrs, strconv.FormatInt(d, 10))
		}
		recLog := fmt.Sprintf("step: recency\ncategory: %s\nidle_days: %s\nmin_object_size_bytes: %d\ntrain_total: %.6g\ntest_total: %.6g\n",
			cat.Name, strings.Join(idleStrs, ","), *recencyMinSizeFlag, recData.Train.Total, recData.Test.Total)
		if err := os.WriteFile(filepath.Join(catLogsDir, "recency.log"), []byte(recLog), 0644); err != nil {
			return fmt.Errorf("run [%s]: write recency.log: %w", cat.Name, err)
		}
	}

	// Step 8: Report
	reportPath := filepath.Join(*outDir, "report.md")
	mdContent, err := report.GenerateMarkdownReport(*outDir)
	if err != nil {
		return fmt.Errorf("run: report step: %w", err)
	}
	if err := writeAtomicFile(reportPath, []byte(mdContent)); err != nil {
		return fmt.Errorf("run: write report.md: %w", err)
	}
	reportLog := fmt.Sprintf("step: report\noutput: %s\nsize_bytes: %d\nstatus: complete\n",
		reportPath, len(mdContent))
	if err := os.WriteFile(filepath.Join(logsDir, "report.log"), []byte(reportLog), 0644); err != nil {
		return fmt.Errorf("run: write report.log: %w", err)
	}

	fmt.Fprintf(os.Stderr, "run: complete, run_id=%s out_dir=%s categories=%d\n",
		runID, *outDir, len(exp.SizeCategories))
	return nil
}

func loadPolicy(path string) (policy.Policy, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return policy.Policy{}, fmt.Errorf("read policy %s: %w", path, err)
	}
	var p policy.Policy
	if err := json.Unmarshal(data, &p); err != nil {
		return policy.Policy{}, fmt.Errorf("parse policy %s: %w", path, err)
	}
	if err := p.Validate(); err != nil {
		return policy.Policy{}, fmt.Errorf("validate policy %s: %w", path, err)
	}
	return p, nil
}

func loadAndAggregateDataset(exp *config.Experiment, sizeBytes int64) (*aggregate.Dataset, error) {
	tr, err := trace.Load(exp.ResolvedTrace, exp.MaxObjects)
	if err != nil {
		return nil, fmt.Errorf("failed to load trace %q: %w", exp.ResolvedTrace, err)
	}
	ds, err := aggregate.Build(tr, sizeBytes)
	if err != nil {
		return nil, fmt.Errorf("failed to aggregate dataset: %w", err)
	}
	return ds, nil
}
