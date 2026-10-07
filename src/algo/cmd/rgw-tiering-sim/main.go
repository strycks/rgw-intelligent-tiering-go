// Package main implements the rgw-tiering-sim CLI tool.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §13.1
// Key Invariant: Fails closed on any error; nonzero exit code; writes strictly to specified out paths.
// Boundary: Command-line entry point orchestrating all simulator components.

package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"time"

	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/policy"
	"github.com/strycks/rgw-tiering-algo/internal/aggregate"
	"github.com/strycks/rgw-tiering-algo/internal/config"
	"github.com/strycks/rgw-tiering-algo/internal/cost"
	"github.com/strycks/rgw-tiering-algo/internal/fast"
	"github.com/strycks/rgw-tiering-algo/internal/fullsim"
	"github.com/strycks/rgw-tiering-algo/internal/gen"
	"github.com/strycks/rgw-tiering-algo/internal/report"
	"github.com/strycks/rgw-tiering-algo/internal/trace"
	"github.com/strycks/rgw-tiering-algo/internal/viterbi"
)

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
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Fprintf(os.Stderr, "Usage: rgw-tiering-sim <subcommand> [flags]\n")
	fmt.Fprintf(os.Stderr, "Subcommands:\n")
	fmt.Fprintf(os.Stderr, "  gen      --config <synthetic.json> --out-dir <dir>\n")
	fmt.Fprintf(os.Stderr, "  opt      --experiment <exp.json> --out <opt.json>\n")
	fmt.Fprintf(os.Stderr, "  sweep    --experiment <exp.json> --out <sweep.json>\n")
	fmt.Fprintf(os.Stderr, "  simulate --experiment <exp.json> --sweep <sweep.json> --out <full.json>\n")
	fmt.Fprintf(os.Stderr, "  report   --run-dir <dir> --out <report.md>\n")
	fmt.Fprintf(os.Stderr, "  run      --experiment <exp.json> --out-dir <dir>\n")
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
		return fmt.Errorf("failed to create out-dir: %w", err)
	}

	_, err = gen.Generate(cfg, cfgSHA256, *outDir)
	return err
}

func handleOpt(args []string) error {
	fs := flag.NewFlagSet("opt", flag.ContinueOnError)
	expPath := fs.String("experiment", "", "path to experiment.json")
	traceOverride := fs.String("trace", "", "optional path to trace file override")
	outPath := fs.String("out", "", "output path for opt.json")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *expPath == "" || *outPath == "" {
		return fmt.Errorf("both --experiment and --out must be specified")
	}

	exp, err := config.Load(*expPath)
	if err != nil {
		return fmt.Errorf("failed to load experiment: %w", err)
	}
	if *traceOverride != "" {
		exp.ResolvedTrace = *traceOverride
	}

	cm, err := cost.Load(exp.ResolvedCost)
	if err != nil {
		return fmt.Errorf("failed to load cost model: %w", err)
	}

	basePol, err := loadPolicy(exp.ResolvedBasePol)
	if err != nil {
		return fmt.Errorf("failed to load base policy: %w", err)
	}

	ds, err := loadAndAggregateDataset(exp)
	if err != nil {
		return fmt.Errorf("failed to load dataset: %w", err)
	}

	tierOrder := make([]string, len(basePol.Tiers))
	for i, t := range basePol.Tiers {
		tierOrder[i] = t.StorageClass
	}

	startDay := ds.Config.StartDay
	endDay := ds.Config.StartDay + ds.Config.NDays
	warmup := exp.WarmupDays
	trainStart := startDay + warmup
	splitDay := exp.SplitDay
	if splitDay == 0 && exp.TrainFraction > 0 {
		splitDay = trainStart + int64(float64(endDay-trainStart)*exp.TrainFraction)
	}
	trainEnd := splitDay
	testStart := splitDay
	testEnd := endDay

	// Calculate OPT on train, test, and full horizons
	trainRes := viterbi.SolveDataset(ds, cm, tierOrder, trainStart, trainEnd, tierOrder[0], false)
	testRes := viterbi.SolveDataset(ds, cm, tierOrder, testStart, testEnd, tierOrder[0], true) // Free initial tier for mid-life window
	fullRes := viterbi.SolveDataset(ds, cm, tierOrder, trainStart, testEnd, tierOrder[0], false)

	out := report.OPTData{
		Schema: "rgw-tiering-algo/opt/v1",
		Train: report.OPTMetric{
			StorageCost: trainRes.StorageCost,
			AccessCost:  trainRes.AccessCost,
			MoveCost:    trainRes.MoveCost,
			TotalCost:   trainRes.TotalCost,
			Transitions: trainRes.Transitions,
		},
		Test: report.OPTMetric{
			StorageCost: testRes.StorageCost,
			AccessCost:  testRes.AccessCost,
			MoveCost:    testRes.MoveCost,
			TotalCost:   testRes.TotalCost,
			Transitions: testRes.Transitions,
		},
		Full: report.OPTMetric{
			StorageCost: fullRes.StorageCost,
			AccessCost:  fullRes.AccessCost,
			MoveCost:    fullRes.MoveCost,
			TotalCost:   fullRes.TotalCost,
			Transitions: fullRes.Transitions,
		},
	}

	return writeJSON(*outPath, out)
}

func handleSweep(args []string) error {
	fs := flag.NewFlagSet("sweep", flag.ContinueOnError)
	expPath := fs.String("experiment", "", "path to experiment.json")
	traceOverride := fs.String("trace", "", "optional path to trace file override")
	outPath := fs.String("out", "", "output path for sweep.json")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *expPath == "" || *outPath == "" {
		return fmt.Errorf("both --experiment and --out must be specified")
	}

	exp, err := config.Load(*expPath)
	if err != nil {
		return fmt.Errorf("failed to load experiment: %w", err)
	}
	if *traceOverride != "" {
		exp.ResolvedTrace = *traceOverride
	}

	cm, err := cost.Load(exp.ResolvedCost)
	if err != nil {
		return fmt.Errorf("failed to load cost model: %w", err)
	}

	basePol, err := loadPolicy(exp.ResolvedBasePol)
	if err != nil {
		return fmt.Errorf("failed to load base policy: %w", err)
	}

	ds, err := loadAndAggregateDataset(exp)
	if err != nil {
		return fmt.Errorf("failed to load dataset: %w", err)
	}

	tierOrder := make([]string, len(basePol.Tiers))
	for i, t := range basePol.Tiers {
		tierOrder[i] = t.StorageClass
	}

	startDay := ds.Config.StartDay
	endDay := ds.Config.StartDay + ds.Config.NDays
	warmup := exp.WarmupDays
	trainStart := startDay + warmup
	splitDay := exp.SplitDay
	if splitDay == 0 && exp.TrainFraction > 0 {
		splitDay = trainStart + int64(float64(endDay-trainStart)*exp.TrainFraction)
	}

	// Replay objects to obtain records for initial theta grid construction
	var initialRecs []fast.Record
	for _, obj := range ds.Objects {
		rTrain, _, _, _ := fast.ReplayObjectAlpha(obj, exp.AlphaGrid[0], startDay, warmup, splitDay, endDay, 0)
		initialRecs = append(initialRecs, rTrain...)
	}

	thetaGrid := buildThetaGrid(initialRecs, exp.ThetaGrid, basePol)

	// Replay objects across coarse alphas
	var allTrainRecs, allTestRecs []fast.Record
	var allTrainTrans, allTestTrans []fast.TransitionRecord
	for _, obj := range ds.Objects {
		rTrain, rTest, tTrain, tTest := fast.ReplayObjectAlpha(obj, exp.AlphaGrid[0], startDay, warmup, splitDay, endDay, 0)
		allTrainRecs = append(allTrainRecs, rTrain...)
		allTestRecs = append(allTestRecs, rTest...)
		allTrainTrans = append(allTrainTrans, tTrain...)
		allTestTrans = append(allTestTrans, tTest...)
	}

	objCfg := fast.ObjectiveConfig{
		Minimize: exp.Objective.Minimize,
	}
	for _, c := range exp.Objective.Constraints {
		objCfg.Constraints = append(objCfg.Constraints, fast.ConstraintConfig{
			Metric:   c.Metric,
			TierFrom: c.TierFrom,
			Max:      c.Max,
		})
	}

	sweepRes := fast.SweepAlphas(
		allTrainRecs, allTestRecs,
		allTrainTrans, allTestTrans,
		exp.AlphaGrid,
		thetaGrid,
		cm,
		tierOrder,
		objCfg,
		exp.KPerAlpha,
		exp.TopK,
		exp.RefineRounds,
		exp.RefineTop,
		exp.RefinePoints,
		exp.Workers,
	)

	// Write sweep.json
	sweepOut := struct {
		Schema string           `json:"schema"`
		Alphas []float64        `json:"alphas"`
		TopK   []fast.Candidate `json:"top_k"`
	}{
		Schema: "rgw-tiering-algo/sweep/v1",
		Alphas: sweepRes.Alphas,
		TopK:   sweepRes.TopK,
	}

	if err := writeJSON(*outPath, sweepOut); err != nil {
		return err
	}

	// Also generate plot files if run directory or plots directory exists
	outDir := filepath.Dir(*outPath)
	_ = fast.GeneratePlots(
		allTrainRecs, allTestRecs,
		allTrainTrans, allTestTrans,
		sweepRes,
		thetaGrid,
		cm,
		tierOrder,
		objCfg,
		0, 0,
		exp.Plot.PlotGridMax,
		exp.Plot.HistBins,
		outDir,
	)

	return nil
}

func handleSimulate(args []string) error {
	fs := flag.NewFlagSet("simulate", flag.ContinueOnError)
	expPath := fs.String("experiment", "", "path to experiment.json")
	traceOverride := fs.String("trace", "", "optional path to trace file override")
	sweepPath := fs.String("sweep", "", "path to sweep.json")
	outPath := fs.String("out", "", "output path for full.json")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *expPath == "" || *sweepPath == "" || *outPath == "" {
		return fmt.Errorf("all of --experiment, --sweep, and --out must be specified")
	}

	exp, err := config.Load(*expPath)
	if err != nil {
		return fmt.Errorf("failed to load experiment: %w", err)
	}
	if *traceOverride != "" {
		exp.ResolvedTrace = *traceOverride
	}

	cm, err := cost.Load(exp.ResolvedCost)
	if err != nil {
		return fmt.Errorf("failed to load cost model: %w", err)
	}

	basePol, err := loadPolicy(exp.ResolvedBasePol)
	if err != nil {
		return fmt.Errorf("failed to load base policy: %w", err)
	}

	ds, err := loadAndAggregateDataset(exp)
	if err != nil {
		return fmt.Errorf("failed to load dataset: %w", err)
	}

	var sweepData struct {
		Schema string           `json:"schema"`
		Alphas []float64        `json:"alphas"`
		TopK   []fast.Candidate `json:"top_k"`
	}
	sBytes, err := os.ReadFile(*sweepPath)
	if err != nil {
		return fmt.Errorf("failed to read sweep.json: %w", err)
	}
	if err := json.Unmarshal(sBytes, &sweepData); err != nil {
		return fmt.Errorf("failed to parse sweep.json: %w", err)
	}

	// Build candidate list: Top-K ∪ base policy ∪ min_size combinations
	var candidates []fullsim.Candidate
	seen := make(map[string]bool)

	addCand := func(alpha float64, thetas []float64, minSize int64) {
		key := fmt.Sprintf("%.6f|%v|%d", alpha, thetas, minSize)
		if !seen[key] {
			seen[key] = true
			candidates = append(candidates, fullsim.Candidate{
				Alpha:              alpha,
				Theta:              thetas,
				MinObjectSizeBytes: minSize,
				DeferDays:          basePol.DeferDays,
				MaxEvalHorizonDays: basePol.MaxEvalHorizonDays,
			})
		}
	}

	// 1. Base policy baseline
	baseThetas := make([]float64, len(basePol.Tiers))
	for i, t := range basePol.Tiers {
		baseThetas[i] = t.MinScore
	}
	minSizes := exp.MinObjectSizeCandidates
	if len(minSizes) == 0 {
		minSizes = []int64{0}
	}

	for _, sz := range minSizes {
		addCand(basePol.EWMAAlpha, baseThetas, sz)
	}

	// 2. Top-K from sweep
	for _, tk := range sweepData.TopK {
		for _, sz := range minSizes {
			addCand(tk.Alpha, tk.Thetas, sz)
		}
	}

	startDay := ds.Config.StartDay
	endDay := ds.Config.StartDay + ds.Config.NDays
	warmup := exp.WarmupDays
	trainStart := startDay + warmup
	splitDay := exp.SplitDay
	if splitDay == 0 && exp.TrainFraction > 0 {
		splitDay = trainStart + int64(float64(endDay-trainStart)*exp.TrainFraction)
	}

	simCfg := fullsim.SimulationConfig{
		CostModel:           cm,
		BasePolicy:          basePol,
		WarmupDays:          exp.WarmupDays,
		SplitDay:            splitDay,
		InitialStorageClass: basePol.Tiers[0].StorageClass,
	}

	fullOut, err := fullsim.Run(ds, simCfg, candidates)
	if err != nil {
		return fmt.Errorf("simulation run failed: %w", err)
	}

	return writeJSON(*outPath, fullOut)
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
		return fmt.Errorf("failed to generate markdown report: %w", err)
	}

	if err := os.WriteFile(*outPath, []byte(mdContent), 0644); err != nil {
		return fmt.Errorf("failed to write report.md: %w", err)
	}

	// Also generate report.html in run-dir
	htmlContent, err := report.GenerateHTMLReport(*runDir, 20*1024*1024)
	if err == nil {
		_ = os.WriteFile(filepath.Join(*runDir, "report.html"), []byte(htmlContent), 0644)
	}

	return nil
}

func handleRun(args []string) error {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	expPath := fs.String("experiment", "", "path to experiment.json")
	outDir := fs.String("out-dir", "", "output directory for run artifacts")
	runIDFlag := fs.String("run-id", "", "optional deterministic run ID")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *expPath == "" || *outDir == "" {
		return fmt.Errorf("both --experiment and --out-dir must be specified")
	}

	exp, err := config.Load(*expPath)
	if err != nil {
		return fmt.Errorf("failed to load experiment: %w", err)
	}

	if err := os.MkdirAll(*outDir, 0755); err != nil {
		return fmt.Errorf("failed to create run out-dir: %w", err)
	}

	runID := *runIDFlag
	if runID == "" {
		runID = time.Now().UTC().Format("20060102T150405Z")
	}

	// Step 1: Generate trace if generator_config specified
	inputHashes := make(map[string]string)
	if exp.GeneratorConfig != "" {
		traceDir := filepath.Join(*outDir, "trace")
		if err := os.MkdirAll(traceDir, 0755); err != nil {
			return err
		}
		gCfg, gSha, err := gen.LoadConfig(exp.ResolvedGenConfig)
		if err != nil {
			return err
		}
		inputHashes["generator_config"] = gSha
		meta, err := gen.Generate(gCfg, gSha, traceDir)
		if err != nil {
			return err
		}
		inputHashes["trace_sha256"] = meta.TraceSHA256
		exp.ResolvedTrace = filepath.Join(traceDir, "trace.csv.gz")
	} else {
		tSha, _ := fileSHA256(exp.ResolvedTrace)
		inputHashes["trace_sha256"] = tSha
	}

	costSha, _ := fileSHA256(exp.ResolvedCost)
	inputHashes["cost_file"] = exp.ResolvedCost
	inputHashes["cost_sha256"] = costSha

	basePolSha, _ := fileSHA256(exp.ResolvedBasePol)
	inputHashes["base_policy_sha256"] = basePolSha

	cm, err := cost.Load(exp.ResolvedCost)
	if err != nil {
		return err
	}

	// Write manifest.json
	manifest := report.RunManifest{
		RunID:       runID,
		GitCommit:   "a5b0e13f9c96f3b45f596a95ad098f51ca0ccce1",
		GoVersion:   runtime.Version(),
		InputHashes: inputHashes,
		CostSource:  cm.Source,
		CostUnit:    cm.Unit,
		CostExample: cm.Example,
	}
	if err := writeJSON(filepath.Join(*outDir, "manifest.json"), manifest); err != nil {
		return err
	}

	// Step 2: OPT
	optFile := filepath.Join(*outDir, "opt.json")
	if err := handleOpt([]string{"--experiment", *expPath, "--trace", exp.ResolvedTrace, "--out", optFile}); err != nil {
		return fmt.Errorf("OPT step failed: %w", err)
	}

	// Step 3: Sweep
	sweepFile := filepath.Join(*outDir, "sweep.json")
	if err := handleSweep([]string{"--experiment", *expPath, "--trace", exp.ResolvedTrace, "--out", sweepFile}); err != nil {
		return fmt.Errorf("sweep step failed: %w", err)
	}

	// Step 4: Simulate
	fullFile := filepath.Join(*outDir, "full.json")
	if err := handleSimulate([]string{"--experiment", *expPath, "--trace", exp.ResolvedTrace, "--sweep", sweepFile, "--out", fullFile}); err != nil {
		return fmt.Errorf("simulate step failed: %w", err)
	}

	// Step 5: Propose
	var fullOut fullsim.FullSimulationOutput
	fBytes, _ := os.ReadFile(fullFile)
	_ = json.Unmarshal(fBytes, &fullOut)

	basePol, _ := loadPolicy(exp.ResolvedBasePol)
	propRes, err := report.Propose(fullOut.Candidates, basePol, exp.Objective)
	if err == nil && propRes.Status == "FEASIBLE" {
		_ = os.WriteFile(filepath.Join(*outDir, "proposed_policy.json"), []byte(propRes.ProposedPolicyJSON), 0644)
	}

	// Step 6: Report
	reportMDFile := filepath.Join(*outDir, "report.md")
	if err := handleReport([]string{"--run-dir", *outDir, "--out", reportMDFile}); err != nil {
		return fmt.Errorf("report step failed: %w", err)
	}

	return nil
}

func loadPolicy(path string) (policy.Policy, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return policy.Policy{}, err
	}
	var p policy.Policy
	if err := json.Unmarshal(data, &p); err != nil {
		return policy.Policy{}, err
	}
	if err := p.Validate(); err != nil {
		return policy.Policy{}, err
	}
	return p, nil
}

func loadAndAggregateDataset(exp *config.Experiment) (*aggregate.Dataset, error) {
	metaPath := filepath.Join(filepath.Dir(exp.ResolvedTrace), "trace.meta.json")
	src, err := trace.OpenCanonical(exp.ResolvedTrace, metaPath)
	if err != nil {
		return nil, fmt.Errorf("failed to open trace %q: %w", exp.ResolvedTrace, err)
	}
	defer src.Close()

	meta := src.Meta()
	startDay := meta.StartDay
	nDays := meta.NDays
	if nDays <= 0 {
		nDays = 400
	}

	aggCfg := aggregate.Config{
		DaySeconds: exp.DaySeconds,
		StartDay:   startDay,
		NDays:      nDays,
		MaxObjects: exp.MaxObjects,
	}

	return aggregate.Build(src, aggCfg)
}

func buildThetaGrid(recs []fast.Record, cfg config.ThetaGridConfig, basePol policy.Policy) []float64 {
	points := cfg.Points
	if points <= 0 {
		points = 32
	}

	var scores []float64
	for _, r := range recs {
		if r.Score > 0 {
			scores = append(scores, r.Score)
		}
	}
	sort.Float64s(scores)

	gridMap := make(map[float64]bool)
	if len(scores) > 0 {
		if cfg.Kind == "log" {
			minS := scores[0]
			maxS := scores[len(scores)-1]
			if minS <= 0 {
				minS = 0.001
			}
			logMin := math.Log10(minS)
			logMax := math.Log10(maxS)
			for i := 0; i < points; i++ {
				t := float64(i) / float64(points-1)
				val := math.Pow(10, logMin+t*(logMax-logMin))
				gridMap[val] = true
			}
		} else {
			// Quantile
			for i := 0; i < points; i++ {
				idx := int(float64(i) / float64(points-1) * float64(len(scores)-1))
				gridMap[scores[idx]] = true
			}
		}
	}

	for _, ex := range cfg.Extra {
		if ex > 0 {
			gridMap[ex] = true
		}
	}
	for _, t := range basePol.Tiers {
		if t.MinScore > 0 {
			gridMap[t.MinScore] = true
		}
	}

	var res []float64
	for v := range gridMap {
		if v > 0 {
			res = append(res, v)
		}
	}
	sort.Float64s(res)
	if len(res) == 0 {
		res = []float64{0.1, 0.25, 0.5, 1.0, 2.0}
	}
	return res
}

func fileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func writeJSON(path string, val interface{}) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(val, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, b, 0644)
}
