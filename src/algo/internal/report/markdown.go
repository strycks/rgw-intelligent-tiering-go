// Package report generates Markdown simulation reports from typed artifacts.
// Spec reference: docs/PLANS/algo/FIX_v1.md §9.3
// Key Invariant: A7: All numbers derived from JSON output; formatting strictly %.6g; reads strictly runDir JSONs.
// Boundary: Markdown report generation from run directory artifacts.

package report

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/policy"
	"github.com/strycks/rgw-tiering-algo/internal/artifact"
)

func fmtFloat(v float64) string {
	return fmt.Sprintf("%.6g", v)
}

func fmtFloatPtr(v *float64) string {
	if v == nil {
		return "-"
	}
	return fmt.Sprintf("%.6g", *v)
}

func fmtFloatSlice(vals []float64) string {
	if len(vals) == 0 {
		return "-"
	}
	strs := make([]string, len(vals))
	for i, v := range vals {
		strs[i] = fmt.Sprintf("%.6g", v)
	}
	return "[" + strings.Join(strs, ", ") + "]"
}

// GenerateMarkdownReport reads run artifacts from runDir and renders report.md per FIX_v1 §9.3.
func GenerateMarkdownReport(runDir string) (string, error) {
	var manifest artifact.ManifestData
	if err := artifact.ReadJSON(filepath.Join(runDir, "manifest.json"), &manifest, artifact.SchemaManifestV2); err != nil {
		return "", fmt.Errorf("read manifest.json: %w", err)
	}

	var traceSummary artifact.TraceSummaryData
	if err := artifact.ReadJSON(filepath.Join(runDir, "trace_summary.json"), &traceSummary, artifact.SchemaTraceSummaryV1); err != nil {
		return "", fmt.Errorf("read trace_summary.json: %w", err)
	}

	var payback artifact.PaybackData
	if err := artifact.ReadJSON(filepath.Join(runDir, "payback.json"), &payback, artifact.SchemaPaybackV1); err != nil {
		return "", fmt.Errorf("read payback.json: %w", err)
	}

	var opt artifact.OPTData
	if err := artifact.ReadJSON(filepath.Join(runDir, "opt.json"), &opt, artifact.SchemaOptV2); err != nil {
		return "", fmt.Errorf("read opt.json: %w", err)
	}

	var sweep artifact.SweepData
	if err := artifact.ReadJSON(filepath.Join(runDir, "sweep.json"), &sweep, artifact.SchemaSweepV2); err != nil {
		return "", fmt.Errorf("read sweep.json: %w", err)
	}

	var full artifact.FullData
	if err := artifact.ReadJSON(filepath.Join(runDir, "full.json"), &full, artifact.SchemaFullV2); err != nil {
		return "", fmt.Errorf("read full.json: %w", err)
	}

	var proposal artifact.ProposalData
	if err := artifact.ReadJSON(filepath.Join(runDir, "proposal.json"), &proposal, artifact.SchemaProposalV1); err != nil {
		return "", fmt.Errorf("read proposal.json: %w", err)
	}

	polPath := filepath.Join(runDir, "proposed_policy.json")
	polBytes, polErr := os.ReadFile(polPath)
	polExists := (polErr == nil)

	if proposal.Status == "FEASIBLE" {
		if !polExists {
			return "", fmt.Errorf("proposal mismatch: status is FEASIBLE but proposed_policy.json missing")
		}
		var propPol policy.Policy
		if err := json.Unmarshal(polBytes, &propPol); err != nil {
			return "", fmt.Errorf("parse proposed_policy.json: %w", err)
		}
		if err := propPol.Validate(); err != nil {
			return "", fmt.Errorf("proposed_policy.json invalid: %w", err)
		}
		if proposal.Chosen == nil {
			return "", fmt.Errorf("proposal mismatch: status is FEASIBLE but chosen is nil")
		}
		if propPol.EWMAAlpha != proposal.Chosen.Alpha {
			return "", fmt.Errorf("proposal mismatch: alpha %v != %v", propPol.EWMAAlpha, proposal.Chosen.Alpha)
		}
		if propPol.MinObjectSizeBytes != proposal.Chosen.MinObjectSizeBytes {
			return "", fmt.Errorf("proposal mismatch: min_size %d != %d", propPol.MinObjectSizeBytes, proposal.Chosen.MinObjectSizeBytes)
		}
		for i := 0; i < len(proposal.Chosen.Theta) && i < len(propPol.Tiers)-1; i++ {
			if propPol.Tiers[i].MinScore != proposal.Chosen.Theta[i] {
				return "", fmt.Errorf("proposal mismatch: theta[%d] %v != %v", i, propPol.Tiers[i].MinScore, proposal.Chosen.Theta[i])
			}
		}
	} else {
		if polExists {
			return "", fmt.Errorf("proposal mismatch: status is %s but proposed_policy.json exists", proposal.Status)
		}
	}

	var sb strings.Builder

	// 1. Banner & Manifest
	if manifest.CostExample {
		sb.WriteString("# COST MODEL IS AN EXAMPLE — RESULTS ARE NOT A RECOMMENDATION\n\n")
	}
	sb.WriteString("# Storage Tiering Simulation Report\n\n")

	sb.WriteString("## 1. Manifest\n\n")
	sb.WriteString(fmt.Sprintf("- **Run ID**: `%s`\n", manifest.RunID))
	sb.WriteString(fmt.Sprintf("- **Simulator Revision**: `%s`\n", manifest.SimulatorRevision))
	vcsModStr := "null"
	if manifest.VCSModified != nil {
		vcsModStr = fmt.Sprintf("%v", *manifest.VCSModified)
	}
	sb.WriteString(fmt.Sprintf("- **VCS Modified**: `%s`\n", vcsModStr))
	sb.WriteString(fmt.Sprintf("- **Go Version**: `%s`\n", manifest.GoVersion))
	sb.WriteString(fmt.Sprintf("- **Cost Source**: %s\n", manifest.CostSource))
	sb.WriteString(fmt.Sprintf("- **Cost Unit**: %s\n", manifest.CostUnit))
	sb.WriteString(fmt.Sprintf("- **Cost Unit Note**: %s\n", manifest.CostUnitNote))
	sb.WriteString(fmt.Sprintf("- **Cost Example**: %v\n\n", manifest.CostExample))

	sb.WriteString("### Input Provenance\n\n")
	sb.WriteString("| Input | SHA256 |\n|---|---|\n")
	inputKeys := make([]string, 0, len(manifest.Inputs))
	for k := range manifest.Inputs {
		inputKeys = append(inputKeys, k)
	}
	sort.Strings(inputKeys)
	for _, k := range inputKeys {
		inp := manifest.Inputs[k]
		sb.WriteString(fmt.Sprintf("| %s | `%s` |\n", k, inp.SHA256))
	}
	sb.WriteString("\n")

	// 2. Payback Table
	sb.WriteString("## 2. Payback Table\n\n")
	sb.WriteString("| Size | From→To | Move (cu) | Move per GiB | Saving per day | Payback days |\n")
	sb.WriteString("|---|---|---|---|---|---|\n")
	for _, r := range payback.Rows {
		pbStr := "∞"
		if r.PaybackDays != nil {
			pbStr = fmtFloat(*r.PaybackDays)
		}
		sb.WriteString(fmt.Sprintf("| %d | %s→%s | %s | %s | %s | %s |\n",
			r.SizeBytes, r.From, r.To, fmtFloat(r.MoveCost), fmtFloat(r.MoveCostPerGiB), fmtFloat(r.SavingPerDay), pbStr))
	}
	sb.WriteString("\n")

	// 3. Trace Summary
	sb.WriteString("## 3. Trace Summary\n\n")
	sb.WriteString("| Metric | Value |\n|---|---|\n")
	sb.WriteString(fmt.Sprintf("| Objects | %d |\n", traceSummary.NObjects))
	sb.WriteString(fmt.Sprintf("| Start Day | %d |\n", traceSummary.StartDay))
	sb.WriteString(fmt.Sprintf("| Days | %d |\n", traceSummary.NDays))
	sb.WriteString(fmt.Sprintf("| Counted Events | %d |\n", traceSummary.Counted))
	sb.WriteString(fmt.Sprintf("| Uncounted Events | %d |\n", traceSummary.Uncounted))
	sb.WriteString(fmt.Sprintf("| Reused After Delete | %d |\n", traceSummary.ReusedAfterDelete))
	sb.WriteString(fmt.Sprintf("| Deleted Objects | %d |\n", traceSummary.DeletedObjects))
	sb.WriteString(fmt.Sprintf("| Created (Warmup) | %d |\n", traceSummary.CreatedByWindow.Warmup))
	sb.WriteString(fmt.Sprintf("| Created (Train) | %d |\n", traceSummary.CreatedByWindow.Train))
	sb.WriteString(fmt.Sprintf("| Created (Test) | %d |\n", traceSummary.CreatedByWindow.Test))
	sb.WriteString(fmt.Sprintf("| Size P50 | %d |\n", traceSummary.SizeBytes.P50))
	sb.WriteString(fmt.Sprintf("| Size P90 | %d |\n", traceSummary.SizeBytes.P90))
	sb.WriteString(fmt.Sprintf("| Size P99 | %d |\n", traceSummary.SizeBytes.P99))
	sb.WriteString(fmt.Sprintf("| Size Max | %d |\n", traceSummary.SizeBytes.Max))
	sb.WriteString(fmt.Sprintf("| Objects < 128 KiB | %d |\n", traceSummary.SizeBuckets.Lt128KiB))
	sb.WriteString(fmt.Sprintf("| Objects [128 KiB, 1 MiB) | %d |\n", traceSummary.SizeBuckets.Between128KiBAnd1MiB))
	sb.WriteString(fmt.Sprintf("| Objects ≥ 1 MiB | %d |\n", traceSummary.SizeBuckets.Gte1MiB))
	sb.WriteString("\n")

	if len(traceSummary.EventsByOp) > 0 {
		sb.WriteString("### Events by Op\n\n| Op | Count |\n|---|---|\n")
		opKeys := make([]string, 0, len(traceSummary.EventsByOp))
		for k := range traceSummary.EventsByOp {
			opKeys = append(opKeys, k)
		}
		sort.Strings(opKeys)
		for _, k := range opKeys {
			sb.WriteString(fmt.Sprintf("| %s | %d |\n", k, traceSummary.EventsByOp[k]))
		}
		sb.WriteString("\n")
	}

	if len(traceSummary.ClassCounts) > 0 {
		sb.WriteString("### Object Class Distribution\n\n| Class | Objects |\n|---|---|\n")
		clsKeys := make([]string, 0, len(traceSummary.ClassCounts))
		for k := range traceSummary.ClassCounts {
			clsKeys = append(clsKeys, k)
		}
		sort.Strings(clsKeys)
		for _, k := range clsKeys {
			sb.WriteString(fmt.Sprintf("| %s | %d |\n", k, traceSummary.ClassCounts[k]))
		}
		sb.WriteString("\n")
	}

	// 4. OPT
	sb.WriteString("## 4. Offline Optimal (OPT)\n\n")
	sb.WriteString("| Window | Total | Storage | Access | Move | Transitions |\n")
	sb.WriteString("|---|---|---|---|---|---|\n")
	sb.WriteString(fmt.Sprintf("| Train | %s | %s | %s | %s | %v |\n",
		fmtFloat(opt.Train.Total), fmtFloat(opt.Train.Storage), fmtFloat(opt.Train.Access), fmtFloat(opt.Train.Move), opt.Train.Transitions))
	sb.WriteString(fmt.Sprintf("| Test | %s | %s | %s | %s | %v |\n",
		fmtFloat(opt.Test.Total), fmtFloat(opt.Test.Storage), fmtFloat(opt.Test.Access), fmtFloat(opt.Test.Move), opt.Test.Transitions))
	sb.WriteString(fmt.Sprintf("| Full | %s | %s | %s | %s | %v |\n\n",
		fmtFloat(opt.Full.Total), fmtFloat(opt.Full.Storage), fmtFloat(opt.Full.Access), fmtFloat(opt.Full.Move), opt.Full.Transitions))

	// 5. Layer A
	sb.WriteString("## 5. Layer A Sweep\n\n")
	sb.WriteString(fmt.Sprintf("- **Theta Grid**: min=%s, max=%s, rel_step=%s, max_points=%d, points=%d\n\n",
		fmtFloat(sweep.ThetaGrid.Min), fmtFloat(sweep.ThetaGrid.Max), fmtFloat(sweep.ThetaGrid.RelStep),
		sweep.ThetaGrid.MaxPoints, len(sweep.ThetaGrid.Values)))

	sb.WriteString("### Sweep per Alpha\n\n")
	sb.WriteString("| Alpha | Source | Round | Best Feasible Train Total | Ratio to OPT | Best Unconstrained Train Total | Theta* | Theta* Test Total | Ratio to OPT |\n")
	sb.WriteString("|---|---|---|---|---|---|---|---|---|\n")
	for _, a := range sweep.Alphas {
		bestFeas := "-"
		ratioFeas := "-"
		for _, k := range a.Kept {
			if k.Feasible {
				bestFeas = fmtFloat(k.Train.Total)
				ratioFeas = fmtFloatPtr(k.Train.RatioToOpt)
				break
			}
		}
		var thetaStarTestTotal string = "-"
		var thetaStarTestRatio string = "-"
		for _, k := range a.Kept {
			if k.ID == a.ThetaStarID {
				thetaStarTestTotal = fmtFloat(k.Test.Total)
				thetaStarTestRatio = fmtFloatPtr(k.Test.RatioToOpt)
				break
			}
		}

		sb.WriteString(fmt.Sprintf("| %s | %s | %d | %s | %s | %s | `%s` | %s | %s |\n",
			fmtFloat(a.Alpha), a.Source, a.Round, bestFeas, ratioFeas,
			fmtFloat(a.BestUnconstrained.Train.Total), a.ThetaStarID, thetaStarTestTotal, thetaStarTestRatio))
	}
	sb.WriteString("\n")

	sb.WriteString("### Top-K Layer A Candidates\n\n")
	sb.WriteString("| ID | Alpha | Theta | Min Size | Feasible Train | Train Total | Feasible Test | Test Total |\n")
	sb.WriteString("|---|---|---|---|---|---|---|---|\n")
	for _, tk := range sweep.TopK {
		sb.WriteString(fmt.Sprintf("| `%s` | %s | %s | %d | %v | %s | %v | %s |\n",
			tk.ID, fmtFloat(tk.Alpha), fmtFloatSlice(tk.Theta), tk.MinObjectSizeBytes,
			tk.Feasible, fmtFloat(tk.Train.Total), tk.FeasibleTest, fmtFloat(tk.Test.Total)))
	}
	sb.WriteString("\n")

	// 6. Layer B
	sb.WriteString("## 6. Layer B Simulation\n\n")
	sb.WriteString("| ID | Alpha | Theta | Min Size | Baseline | Chosen | Train Total | Ratio to OPT | Feasible Train | Feasible Test | Test Total | Ratio to OPT | Cold Ratio | Mean Latency (ms) | Transitions | Eval Jobs | Delta Train | Delta Test |\n")
	sb.WriteString("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|\n")
	for _, c := range full.Candidates {
		isChosen := (proposal.ChosenID != nil && *proposal.ChosenID == c.ID)
		sb.WriteString(fmt.Sprintf("| `%s` | %s | %s | %d | %v | %v | %s | %s | %v | %v | %s | %s | %s | %s | %v | %d | %s | %s |\n",
			c.ID, fmtFloat(c.Alpha), fmtFloatSlice(c.Theta), c.MinObjectSizeBytes,
			c.IsBaseline, isChosen,
			fmtFloat(c.Train.Total), fmtFloatPtr(c.Train.RatioToOpt),
			c.Feasible, c.FeasibleTest,
			fmtFloat(c.Test.Total), fmtFloatPtr(c.Test.RatioToOpt),
			fmtFloatSlice(c.Train.ColdAccessRatio), fmtFloat(c.Train.MeanLatencyMs),
			c.Train.Transitions, c.Train.EvalJobs,
			fmtFloat(c.DeltaTotalTrain), fmtFloat(c.DeltaTotalTest)))
	}
	sb.WriteString("\n")

	if len(proposal.Pareto) > 0 {
		sb.WriteString("### Pareto Candidates\n\n")
		for _, pid := range proposal.Pareto {
			sb.WriteString(fmt.Sprintf("- `%s`\n", pid))
		}
		sb.WriteString("\n")
	}

	// 7. Policy Proposal
	sb.WriteString("## 7. Policy Proposal\n\n")
	sb.WriteString(fmt.Sprintf("- **Status**: `%s`\n", proposal.Status))
	if proposal.Status == "FEASIBLE" && proposal.ChosenID != nil {
		sb.WriteString(fmt.Sprintf("- **Chosen Candidate ID**: `%s`\n", *proposal.ChosenID))
		if proposal.Stability != nil {
			sb.WriteString(fmt.Sprintf("- **Stability**: k=%d, Spearman=%s\n", proposal.Stability.K, fmtFloat(proposal.Stability.Spearman)))
		}
		if proposal.ChosenGap != nil {
			sb.WriteString(fmt.Sprintf("- **Chosen Gap**: Train Total=%s, Test Total=%s\n",
				fmtFloat(proposal.ChosenGap.TrainTotal), fmtFloat(proposal.ChosenGap.TestTotal)))
		}
		sb.WriteString("\n### Proposed Policy (`proposed_policy.json`)\n\n```json\n")
		sb.WriteString(strings.TrimRight(string(polBytes), "\r\n"))
		sb.WriteString("\n```\n\n")
	} else {
		sb.WriteString("\nNo candidate satisfied objective constraints on the train window.\n\n")
		if len(proposal.TopViolators) > 0 {
			sb.WriteString("### Top Violators\n\n| ID | Violation | Train Total | Mean Latency (ms) | Cold Ratio |\n|---|---|---|---|---|\n")
			for _, tv := range proposal.TopViolators {
				sb.WriteString(fmt.Sprintf("| `%s` | %s | %s | %s | %s |\n",
					tv.ID, fmtFloat(tv.Violation), fmtFloat(tv.Train.Total),
					fmtFloat(tv.Train.MeanLatencyMs), fmtFloatSlice(tv.Train.ColdAccessRatio)))
			}
			sb.WriteString("\n")
		}
	}

	// 8. Class Breakdown (when labels present)
	if len(full.Candidates) > 0 && len(full.Candidates[0].ByClass) > 0 {
		sb.WriteString("## 8. Class Breakdown\n\n")
		sb.WriteString("| Candidate | Class | Window | Total | Storage | Access | Move | Eval | Cold Ratio | Mean Latency (ms) |\n")
		sb.WriteString("|---|---|---|---|---|---|---|---|---|---|\n")

		renderCandClass := func(candLabel string, cand artifact.CandidateB) {
			clsKeys := make([]string, 0, len(cand.ByClass))
			for k := range cand.ByClass {
				clsKeys = append(clsKeys, k)
			}
			sort.Strings(clsKeys)
			for _, cls := range clsKeys {
				cm := cand.ByClass[cls]
				sb.WriteString(fmt.Sprintf("| %s | %s | Train | %s | %s | %s | %s | %s | %s | %s |\n",
					candLabel, cls, fmtFloat(cm.Train.Total), fmtFloat(cm.Train.Storage), fmtFloat(cm.Train.Access),
					fmtFloat(cm.Train.Move), fmtFloat(cm.Train.Eval), fmtFloatSlice(cm.Train.ColdAccessRatio), fmtFloat(cm.Train.MeanLatencyMs)))
				sb.WriteString(fmt.Sprintf("| %s | %s | Test | %s | %s | %s | %s | %s | %s | %s |\n",
					candLabel, cls, fmtFloat(cm.Test.Total), fmtFloat(cm.Test.Storage), fmtFloat(cm.Test.Access),
					fmtFloat(cm.Test.Move), fmtFloat(cm.Test.Eval), fmtFloatSlice(cm.Test.ColdAccessRatio), fmtFloat(cm.Test.MeanLatencyMs)))
			}
		}

		if proposal.Chosen != nil {
			renderCandClass("Chosen", *proposal.Chosen)
		}
		for _, c := range full.Candidates {
			if c.IsBaseline {
				renderCandClass("Baseline", c)
				break
			}
		}
		sb.WriteString("\n")
	}

	// 9. Simulator Simplifications and Lower Bound
	sb.WriteString("## 9. Simulator Simplifications and Limits\n\n")
	sb.WriteString("### Simulator Simplifications\n\n")
	sb.WriteString("1. Transitions always succeed immediately; no STALE/BUSY/errors, no lease/PENDING.\n")
	sb.WriteString("2. No cross-day counter ingestion: counters read at the start of `today` include only events up to `today − 1`.\n")
	sb.WriteString("3. Every object is unversioned, current and has a real `id_tag`; `no_id_tag`, `null_noncurrent` and delete markers are not simulated.\n")
	sb.WriteString("4. DELETE ends the object's life on that day (no storage cost from that day, no further evaluation). Tombstones/GC are not simulated. A key PUT again after DELETE is a new object (counted in `reused_after_delete`).\n")
	sb.WriteString("5. Scheduler/queue delay, multiple workers, clock skew and the reconciler are not simulated.\n")
	sb.WriteString("6. The initial tier of an object is `initial_storage_class` from the trace metadata.\n")
	sb.WriteString("7. Every counted event is priced as a GET that reads the whole object (no byte ranges; an overwriting PUT is not priced as a PUT).\n")
	sb.WriteString("8. Object size is fixed at creation. A counted PUT/COPY/complete-multipart on a live object is only an access: it changes neither the size nor the tier. (On real RGW an overwriting PUT writes the storage class of the request, usually STANDARD; this is not simulated.)\n\n")

	sb.WriteString("### Lower Bound is not a Policy\n\n")
	sb.WriteString("OPT computes the dynamic programming lower bound over known futures (Viterbi offline optimal). It serves as a benchmark bound, not an online causal tiering policy.\n")

	return sb.String(), nil
}
