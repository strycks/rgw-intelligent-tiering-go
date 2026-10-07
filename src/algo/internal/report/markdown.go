// Package report generates Markdown and interactive HTML simulation reports.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §13.4
// Key Invariant: A7: All numbers derived from JSON output; formatting strictly %.6g.
// Boundary: Markdown report generation from run directory artifacts.

package report

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/strycks/rgw-tiering-algo/internal/cost"
	"github.com/strycks/rgw-tiering-algo/internal/fullsim"
)

type OPTMetric struct {
	StorageCost float64 `json:"storage_cost"`
	AccessCost  float64 `json:"access_cost"`
	MoveCost    float64 `json:"move_cost"`
	TotalCost   float64 `json:"total_cost"`
	Transitions int64   `json:"transitions"`
}

type OPTData struct {
	Schema string    `json:"schema"`
	Train  OPTMetric `json:"train"`
	Test   OPTMetric `json:"test"`
	Full   OPTMetric `json:"full"`
}

type AlphaPointData struct {
	Alpha                  float64   `json:"alpha"`
	Source                 string    `json:"source"`
	BestTrainTotal         float64   `json:"best_train_total"`
	BestTrainFeasibleTotal float64   `json:"best_train_feasible_total"`
	BestThetas             []float64 `json:"best_thetas"`
	BestTestTotal          float64   `json:"best_test_total"`
}

type SweepData struct {
	Schema    string           `json:"schema"`
	AlphaGrid []AlphaPointData `json:"alpha_grid"`
	TopK      []struct {
		Alpha              float64   `json:"alpha"`
		Thetas             []float64 `json:"thetas"`
		MinObjectSizeBytes int64     `json:"min_object_size_bytes"`
		TrainTotal         float64   `json:"train_total"`
		TestTotal          float64   `json:"test_total"`
	} `json:"top_k"`
}

type RunManifest struct {
	RunID       string            `json:"run_id"`
	GitCommit   string            `json:"git_commit"`
	GoVersion   string            `json:"go_version"`
	InputHashes map[string]string `json:"input_hashes"`
	CostSource  string            `json:"cost_source"`
	CostUnit    string            `json:"cost_unit"`
	CostExample bool              `json:"cost_example"`
}

// GenerateMarkdownReport compiles report.md from artifacts in runDir.
func GenerateMarkdownReport(runDir string) (string, error) {
	// 1. Read manifest.json
	manifestPath := filepath.Join(runDir, "manifest.json")
	var manifest RunManifest
	mData, err := os.ReadFile(manifestPath)
	if err == nil {
		_ = json.Unmarshal(mData, &manifest)
	}

	// 2. Read opt.json
	optPath := filepath.Join(runDir, "opt.json")
	var opt OPTData
	oData, err := os.ReadFile(optPath)
	if err != nil {
		return "", fmt.Errorf("failed to read opt.json: %w", err)
	}
	if err := json.Unmarshal(oData, &opt); err != nil {
		return "", fmt.Errorf("failed to parse opt.json: %w", err)
	}

	// 3. Read sweep.json
	sweepPath := filepath.Join(runDir, "sweep.json")
	var sweep SweepData
	sData, err := os.ReadFile(sweepPath)
	if err != nil {
		return "", fmt.Errorf("failed to read sweep.json: %w", err)
	}
	if err := json.Unmarshal(sData, &sweep); err != nil {
		return "", fmt.Errorf("failed to parse sweep.json: %w", err)
	}

	// 4. Read full.json
	fullPath := filepath.Join(runDir, "full.json")
	var full fullsim.FullSimulationOutput
	fData, err := os.ReadFile(fullPath)
	if err != nil {
		return "", fmt.Errorf("failed to read full.json: %w", err)
	}
	if err := json.Unmarshal(fData, &full); err != nil {
		return "", fmt.Errorf("failed to parse full.json: %w", err)
	}

	var sb strings.Builder

	// 1. Banner if example cost model
	if manifest.CostExample {
		sb.WriteString("# COST MODEL IS AN EXAMPLE — RESULTS ARE NOT A RECOMMENDATION\n\n")
		sb.WriteString("> [!WARNING]\n")
		sb.WriteString("> The cost model used for this run is marked as an illustrative proxy (`example: true`).\n")
		sb.WriteString("> Numerical results, trade-off thresholds, and candidate recommendations MUST NOT be interpreted as operational recommendations.\n\n")
	}

	sb.WriteString("# Tiering Simulation Report\n\n")

	// Manifest summary
	sb.WriteString("## 1. Run Manifest\n\n")
	sb.WriteString(fmt.Sprintf("- **Run ID**: `%s`\n", manifest.RunID))
	sb.WriteString(fmt.Sprintf("- **Git Commit**: `%s`\n", manifest.GitCommit))
	sb.WriteString(fmt.Sprintf("- **Go Version**: `%s`\n", manifest.GoVersion))
	sb.WriteString(fmt.Sprintf("- **Cost Source**: %s\n", manifest.CostSource))
	sb.WriteString(fmt.Sprintf("- **Cost Unit**: `%s`\n", manifest.CostUnit))
	sb.WriteString("- **Input Hashes**:\n")
	var hashKeys []string
	for k := range manifest.InputHashes {
		hashKeys = append(hashKeys, k)
	}
	sort.Strings(hashKeys)
	for _, k := range hashKeys {
		sb.WriteString(fmt.Sprintf("  - `%s`: `%s`\n", k, manifest.InputHashes[k]))
	}
	sb.WriteString("\n")

	// Payback Table if cost model available
	if costPath, ok := manifest.InputHashes["cost_file"]; ok && costPath != "" {
		if cm, err := cost.Load(costPath); err == nil {
			sb.WriteString("### Reference Payback Table\n\n")
			sb.WriteString("| Object Size | STANDARD→COLD: Move / Payback | STANDARD→GLACIER: Move / Payback | COLD→GLACIER: Move / Payback |\n")
			sb.WriteString("|---|---|---|---|\n")
			rows := cm.PaybackTable()
			for _, r := range rows {
				pbStr := fmt.Sprintf("%.6g days", r.PaybackDays)
				if math.IsInf(r.PaybackDays, 0) || r.PaybackDays <= 0 {
					pbStr = "∞ (never)"
				}
				sb.WriteString(fmt.Sprintf("| %s | %.6g cu / %s | - | - |\n", r.SizeLabel, r.MoveCost, pbStr))
			}
			sb.WriteString("\n")
		}
	}

	// 2. OPT Horizon Summary
	sb.WriteString("## 2. OPT Lower Bound (Viterbi)\n\n")
	sb.WriteString("> OPT represents the optimal offline lower bound with full future knowledge. It is NOT a runnable policy.\n\n")
	sb.WriteString("| Window | Storage Cost | Access Cost | Move Cost | Total Cost |\n")
	sb.WriteString("|---|---|---|---|---|\n")
	sb.WriteString(fmt.Sprintf("| Train | %.6g | %.6g | %.6g | %.6g |\n", opt.Train.StorageCost, opt.Train.AccessCost, opt.Train.MoveCost, opt.Train.TotalCost))
	sb.WriteString(fmt.Sprintf("| Test | %.6g | %.6g | %.6g | %.6g |\n", opt.Test.StorageCost, opt.Test.AccessCost, opt.Test.MoveCost, opt.Test.TotalCost))
	sb.WriteString(fmt.Sprintf("| Full | %.6g | %.6g | %.6g | %.6g |\n", opt.Full.StorageCost, opt.Full.AccessCost, opt.Full.MoveCost, opt.Full.TotalCost))
	sb.WriteString("\n")

	// 3. Layer A Summary
	sb.WriteString("## 3. Layer A Fast Sweep\n\n")
	sb.WriteString("| Alpha | Source | Best Train Cost | Feasible Train Cost | Best Test Cost |\n")
	sb.WriteString("|---|---|---|---|---|\n")
	for _, a := range sweep.AlphaGrid {
		sb.WriteString(fmt.Sprintf("| %.6g | %s | %.6g | %.6g | %.6g |\n",
			a.Alpha, a.Source, a.BestTrainTotal, a.BestTrainFeasibleTotal, a.BestTestTotal))
	}
	sb.WriteString("\n")

	// 4. Layer B Evaluation
	sb.WriteString("## 4. Layer B Full Simulation Results\n\n")
	sb.WriteString("| Candidate (α, θ, min_size) | Train Cost | Test Cost | Ratio to OPT (Train) | Ratio to OPT (Test) | Transitions | Eval Jobs |\n")
	sb.WriteString("|---|---|---|---|---|---|---|\n")

	var bestCandRes *fullsim.CandidateResult
	minTrainCost := math.Inf(1)

	for i := range full.Candidates {
		cr := &full.Candidates[i]
		thetaStr := formatThetas(cr.Candidate.Theta)
		cName := fmt.Sprintf("α=%.6g, θ=%s, size=%d", cr.Candidate.Alpha, thetaStr, cr.Candidate.MinObjectSizeBytes)

		ratioTrain := 0.0
		if opt.Train.TotalCost > 0 {
			ratioTrain = cr.Train.TotalCost / opt.Train.TotalCost
		}
		ratioTest := 0.0
		if opt.Test.TotalCost > 0 {
			ratioTest = cr.Test.TotalCost / opt.Test.TotalCost
		}

		totTrans := int64(0)
		for _, count := range cr.Transitions {
			totTrans += count
		}

		sb.WriteString(fmt.Sprintf("| %s | %.6g | %.6g | %.6g | %.6g | %d | %d |\n",
			cName, cr.Train.TotalCost, cr.Test.TotalCost, ratioTrain, ratioTest, totTrans, cr.Train.EvalJobs+cr.Test.EvalJobs))

		if cr.Train.TotalCost < minTrainCost {
			minTrainCost = cr.Train.TotalCost
			bestCandRes = cr
		}
	}
	sb.WriteString("\n")

	// 5. Proposed Policy or Infeasible Notice
	sb.WriteString("## 5. Policy Recommendation\n\n")
	propPath := filepath.Join(runDir, "proposed_policy.json")
	propData, err := os.ReadFile(propPath)
	if err == nil && len(propData) > 0 {
		sb.WriteString("### Selected Candidate Policy\n\n")
		if bestCandRes != nil {
			sb.WriteString(fmt.Sprintf("- **Alpha**: `%.6g`\n", bestCandRes.Candidate.Alpha))
			sb.WriteString(fmt.Sprintf("- **Thresholds**: `%s`\n", formatThetas(bestCandRes.Candidate.Theta)))
			sb.WriteString(fmt.Sprintf("- **Min Object Size**: `%d bytes`\n", bestCandRes.Candidate.MinObjectSizeBytes))
		}
		sb.WriteString("\n```json\n")
		sb.WriteString(string(propData))
		sb.WriteString("\n```\n\n")
	} else {
		sb.WriteString("### Status: NO_FEASIBLE_CANDIDATE\n\n")
		sb.WriteString("No candidate configuration satisfied all specified objective constraints on the train window.\n\n")
	}

	// 6. Simulator Simplifications (§4.3 verbatim)
	sb.WriteString("## 6. Simulator Simplifications (PLAN_v1 §4.3)\n\n")
	sb.WriteString("1. Transition always succeeds immediately without STALE/BUSY errors; no lease/PENDING state.\n")
	sb.WriteString("2. No cross-day counter ingestion; counters read at the start of `today` only include events up to `today - 1`.\n")
	sb.WriteString("3. All objects are treated as unversioned, current, with real id_tags; no simulation of `no_id_tag`, `null_noncurrent`, or delete markers.\n")
	sb.WriteString("4. DELETE terminates the lifecycle of the object on that day; no tombstone or GC simulation. Re-PUT keys are treated as fresh objects.\n")
	sb.WriteString("5. No simulation of scheduler/queue latency, multi-worker competition, clock skew, or reconciler passes.\n")
	sb.WriteString("6. Initial tier of an object upon creation is `initial_storage_class` (default tier 0).\n")
	sb.WriteString("7. All counted events are priced as a whole-object GET read.\n\n")

	return sb.String(), nil
}

func formatThetas(thetas []float64) string {
	parts := make([]string, len(thetas))
	for i, th := range thetas {
		parts[i] = fmt.Sprintf("%.6g", th)
	}
	return "[" + strings.Join(parts, ", ") + "]"
}
