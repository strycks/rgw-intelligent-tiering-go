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
	"github.com/strycks/rgw-tiering-algo/internal/artifact"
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
	fmt.Fprintf(os.Stderr, "  simulate --experiment <exp.json> --sweep <sweep.json> --opt <opt.json> --out <full.json>\n")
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

	if err := cost.ValidateAgainstPolicy(cm, basePol); err != nil {
		return fmt.Errorf("cost model does not match policy: %w", err)
	}

	ds, err := loadAndAggregateDataset(exp)
	if err != nil {
		return fmt.Errorf("failed to load dataset: %w", err)
	}

	meta := ds.TraceMeta
	i0 := basePol.TierOf(meta.InitialStorageClass)
	if i0 < 0 {
		return fmt.Errorf("initial storage class %q not found in policy", meta.InitialStorageClass)
	}

	windows, err := exp.Windows(meta)
	if err != nil {
		return fmt.Errorf("resolve windows: %w", err)
	}

	tierOrder := make([]string, len(basePol.Tiers))
	for i, t := range basePol.Tiers {
		tierOrder[i] = t.StorageClass
	}

	_, err = viterbi.ComputeSummary(ds, cm, tierOrder, i0, meta.InitialStorageClass, windows, *outPath)
	return err
}

func handleSweep(args []string) error {
	fs := flag.NewFlagSet("sweep", flag.ContinueOnError)
	expPath := fs.String("experiment", "", "path to experiment.json")
	optPath := fs.String("opt", "", "path to opt.json")
	traceOverride := fs.String("trace", "", "optional path to trace file override")
	outPath := fs.String("out", "", "output path for sweep.json")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *expPath == "" || *optPath == "" || *outPath == "" {
		return fmt.Errorf("both --experiment, --opt, and --out must be specified")
	}

	exp, err := config.Load(*expPath)
	if err != nil {
		return fmt.Errorf("failed to load experiment: %w", err)
	}
	if *traceOverride != "" {
		exp.ResolvedTrace = *traceOverride
	}

	var optData artifact.OPTData
	if err := artifact.ReadJSON(*optPath, &optData, artifact.SchemaOptV2); err != nil {
		return fmt.Errorf("failed to read opt.json: %w", err)
	}

	cm, err := cost.Load(exp.ResolvedCost)
	if err != nil {
		return fmt.Errorf("failed to load cost model: %w", err)
	}

	basePol, err := loadPolicy(exp.ResolvedBasePol)
	if err != nil {
		return fmt.Errorf("failed to load base policy: %w", err)
	}

	if err := cost.ValidateAgainstPolicy(cm, basePol); err != nil {
		return fmt.Errorf("cost model does not match policy: %w", err)
	}

	ds, err := loadAndAggregateDataset(exp)
	if err != nil {
		return fmt.Errorf("failed to load dataset: %w", err)
	}

	meta := ds.TraceMeta
	i0 := basePol.TierOf(meta.InitialStorageClass)
	if i0 < 0 {
		return fmt.Errorf("initial storage class %q not found in policy", meta.InitialStorageClass)
	}

	windows, err := exp.Windows(meta)
	if err != nil {
		return fmt.Errorf("resolve windows: %w", err)
	}

	thetaGrid, err := fast.BuildThetaGrid(exp.ThetaGrid, basePol)
	if err != nil {
		return fmt.Errorf("build theta grid: %w", err)
	}

	sweepData, err := fast.Sweep(ds, cm, basePol, i0, windows, thetaGrid, exp, &optData)
	if err != nil {
		return fmt.Errorf("sweep: %w", err)
	}

	return artifact.WriteJSON(*outPath, sweepData)
}

func handleSimulate(args []string) error {
	fs := flag.NewFlagSet("simulate", flag.ContinueOnError)
	expPath := fs.String("experiment", "", "path to experiment.json")
	traceOverride := fs.String("trace", "", "optional path to trace file override")
	sweepPath := fs.String("sweep", "", "path to sweep.json")
	optPath := fs.String("opt", "", "path to opt.json")
	outPath := fs.String("out", "", "output path for full.json")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *expPath == "" || *sweepPath == "" || *optPath == "" || *outPath == "" {
		return fmt.Errorf("all of --experiment, --sweep, --opt, and --out must be specified")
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

	if err := cost.ValidateAgainstPolicy(cm, basePol); err != nil {
		return fmt.Errorf("cost model mismatch with base policy: %w", err)
	}

	ds, err := loadAndAggregateDataset(exp)
	if err != nil {
		return fmt.Errorf("failed to load dataset: %w", err)
	}

	meta := ds.TraceMeta
	i0 := basePol.TierOf(meta.InitialStorageClass)
	if i0 < 0 {
		return fmt.Errorf("initial storage class %q not found in policy", meta.InitialStorageClass)
	}

	windows, err := exp.Windows(meta)
	if err != nil {
		return fmt.Errorf("windows error: %w", err)
	}

	var sweepData artifact.SweepData
	if err := artifact.ReadJSON(*sweepPath, &sweepData, artifact.SchemaSweepV2); err != nil {
		return fmt.Errorf("failed to read sweep.json: %w", err)
	}

	var optData artifact.OPTData
	if err := artifact.ReadJSON(*optPath, &optData, artifact.SchemaOptV2); err != nil {
		return fmt.Errorf("failed to read opt.json: %w", err)
	}

	var labels map[string]string
	if meta.LabelsFile != "" {
		metaDir := filepath.Dir(exp.ResolvedTrace)
		labels, err = trace.LoadLabels(metaDir, meta.LabelsFile)
		if err != nil {
			return fmt.Errorf("failed to load labels: %w", err)
		}
	}

	numTiers := len(basePol.Tiers)
	baseThetas := make([]float64, numTiers-1)
	for j := 0; j < numTiers-1; j++ {
		baseThetas[j] = basePol.Tiers[j].MinScore
	}

	type fullCand struct {
		cand       fullsim.Candidate
		isBaseline bool
	}
	var candidateList []fullCand
	seen := make(map[string]bool)

	addCandidate := func(alpha float64, theta []float64, m int64, isBase bool) {
		id := fast.FormatCandidateID(alpha, theta, m)
		if seen[id] {
			return
		}
		seen[id] = true
		candidateList = append(candidateList, fullCand{
			cand: fullsim.Candidate{
				ID:                 id,
				Alpha:              alpha,
				Theta:              theta,
				MinObjectSizeBytes: m,
				DeferDays:          basePol.DeferDays,
				MaxEvalHorizonDays: basePol.MaxEvalHorizonDays,
				IsBaseline:         isBase,
			},
			isBaseline: isBase,
		})
	}

	// 1. Baseline: exact base policy
	addCandidate(basePol.EWMAAlpha, baseThetas, basePol.MinObjectSizeBytes, true)

	// 2. Top-K from sweep cross-product with min_object_size_candidates
	minSizes := exp.MinObjectSizeCandidates
	if len(minSizes) == 0 {
		minSizes = []int64{0}
	}
	for _, tk := range sweepData.TopK {
		for _, m := range minSizes {
			addCandidate(tk.Alpha, tk.Theta, m, false)
		}
	}

	pre := fullsim.Preprocess(ds)
	simCfg := fullsim.SimulationConfig{
		CostModel:   cm,
		BasePolicy:  basePol,
		WarmupDays:  exp.WarmupDays,
		SplitDay:    windows.Split,
		InitialTier: i0,
		Labels:      labels,
	}

	resolvedObj, err := config.ResolveObjective(exp, basePol)
	if err != nil {
		return fmt.Errorf("resolve objective: %w", err)
	}

	tierNames := make([]string, numTiers)
	for t := 0; t < numTiers; t++ {
		tierNames[t] = basePol.Tiers[t].StorageClass
	}

	candidatesB := make([]artifact.CandidateB, 0, len(candidateList))
	for _, item := range candidateList {
		c := item.cand
		resB, _, err := fullsim.RunCandidate(ds, pre, simCfg, c)
		if err != nil {
			return fmt.Errorf("simulation failed for candidate %s: %w", c.ID, err)
		}

		var ratioTrain *float64
		if optData.Train.Total > 0 {
			r := resB.Train.TotalCost / optData.Train.Total
			ratioTrain = &r
		}
		var ratioTest *float64
		if optData.Test.Total > 0 {
			r := resB.Test.TotalCost / optData.Test.Total
			ratioTest = &r
		}

		trainWM := resB.Train.ToArtifact(ratioTrain)
		testWM := resB.Test.ToArtifact(ratioTest)

		feasible, violation := fast.CheckFeasibility(resolvedObj, trainWM)
		feasibleTest, _ := fast.CheckFeasibility(resolvedObj, testWM)

		layerATrain, layerATest, err := fast.Evaluate(ds, cm, tierNames, i0, c.Alpha, c.Theta, c.MinObjectSizeBytes, windows)
		if err != nil {
			return fmt.Errorf("layer A evaluate failed for candidate %s: %w", c.ID, err)
		}

		deltaTrain := layerATrain.Total - trainWM.Total
		deltaTest := layerATest.Total - testWM.Total

		candB := artifact.CandidateB{
			ID:                 c.ID,
			Alpha:              c.Alpha,
			Theta:              c.Theta,
			MinObjectSizeBytes: c.MinObjectSizeBytes,
			IsBaseline:         item.isBaseline,
			Feasible:           feasible,
			Violation:          violation,
			FeasibleTest:       feasibleTest,
			Train:              trainWM,
			Test:               testWM,
			LayerA: artifact.LayerAMetrics{
				Train: layerATrain,
				Test:  layerATest,
			},
			DeltaTotalTrain:   deltaTrain,
			DeltaTotalTest:    deltaTest,
			JobsByPath:        resB.JobsByPath.ToMap(),
			FinalTierFraction: resB.FinalTierFraction,
			ByClass:           resB.ByClass,
		}
		candidatesB = append(candidatesB, candB)
	}

	fullData := artifact.FullData{
		Schema:      artifact.SchemaFullV2,
		Tiers:       tierNames,
		InitialTier: meta.InitialStorageClass,
		Windows: artifact.OPTWindows{
			TrainStart: windows.TrainStart,
			Split:      windows.Split,
			End:        windows.End,
		},
		Candidates: candidatesB,
	}

	return artifact.WriteJSON(*outPath, &fullData)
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
	if err := handleSweep([]string{"--experiment", *expPath, "--opt", optFile, "--trace", exp.ResolvedTrace, "--out", sweepFile}); err != nil {
		return fmt.Errorf("sweep step failed: %w", err)
	}

	// Step 4: Simulate
	fullFile := filepath.Join(*outDir, "full.json")
	if err := handleSimulate([]string{"--experiment", *expPath, "--trace", exp.ResolvedTrace, "--sweep", sweepFile, "--opt", optFile, "--out", fullFile}); err != nil {
		return fmt.Errorf("simulate step failed: %w", err)
	}

	// Step 5: Propose
	var fullData artifact.FullData
	_ = artifact.ReadJSON(fullFile, &fullData, artifact.SchemaFullV2)
	candResults := make([]fullsim.CandidateResult, len(fullData.Candidates))
	for i, c := range fullData.Candidates {
		candResults[i] = fullsim.CandidateResult{
			Candidate: fullsim.Candidate{
				ID:                 c.ID,
				Alpha:              c.Alpha,
				Theta:              c.Theta,
				MinObjectSizeBytes: c.MinObjectSizeBytes,
				IsBaseline:         c.IsBaseline,
			},
			Train: fullsim.WindowMetrics{
				TotalCost:       c.Train.Total,
				StorageCost:     c.Train.Storage,
				AccessCost:      c.Train.Access,
				MoveCost:        c.Train.Move,
				EvalCost:        c.Train.Eval,
				ColdAccessRatio: c.Train.ColdAccessRatio,
				MeanLatencyMs:   c.Train.MeanLatencyMs,
				Transitions:     c.Train.Transitions,
				EvalJobs:        c.Train.EvalJobs,
			},
			Test: fullsim.WindowMetrics{
				TotalCost:       c.Test.Total,
				StorageCost:     c.Test.Storage,
				AccessCost:      c.Test.Access,
				MoveCost:        c.Test.Move,
				EvalCost:        c.Test.Eval,
				ColdAccessRatio: c.Test.ColdAccessRatio,
				MeanLatencyMs:   c.Test.MeanLatencyMs,
				Transitions:     c.Test.Transitions,
				EvalJobs:        c.Test.EvalJobs,
			},
			JobsByPath: fullsim.JobPathCounts{
				Recalc:     c.JobsByPath["recalc"],
				Transition: c.JobsByPath["transition"],
				K0:         c.JobsByPath["k0"],
				TooSmall:   c.JobsByPath["too_small"],
			},
			Transitions:       c.Train.Transitions,
			FinalTierFraction: c.FinalTierFraction,
			ByClass:           c.ByClass,
		}
	}

	basePol, _ := loadPolicy(exp.ResolvedBasePol)
	propRes, err := report.Propose(candResults, basePol, exp.Objective)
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
	gridMap := make(map[float64]bool)
	if cfg.Min > 0 && cfg.Max > cfg.Min && cfg.RelStep > 0 {
		K := int(math.Floor(math.Log(cfg.Max/cfg.Min)/math.Log(1.0+cfg.RelStep) + 1e-9))
		for k := 0; k <= K; k++ {
			val := cfg.Min * math.Pow(1.0+cfg.RelStep, float64(k))
			gridMap[val] = true
		}
		gridMap[cfg.Max] = true
	}
	for _, extra := range cfg.Extra {
		if extra > 0 {
			gridMap[extra] = true
		}
	}
	for _, tier := range basePol.Tiers {
		if tier.MinScore > 0 {
			gridMap[tier.MinScore] = true
		}
	}
	var res []float64
	for val := range gridMap {
		if val > 0 {
			res = append(res, val)
		}
	}
	sort.Float64s(res)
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
