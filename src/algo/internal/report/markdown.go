// SPDX-License-Identifier: LGPL-2.1-or-later

// Package report generates Markdown simulation reports from typed artifacts.
// Spec reference: docs/PLANS/algo/FIX_v1.md §9.3, docs/PLANS/algo/FIX_v2.md §7.4, §7.6, §12, docs/PLANS/algo/FIX_v3.md §4, §7.1, §7.3, §7.4
// Key Invariant: Fail-closed cross-checking of all category artifacts against manifest and summary.
// Boundary: Simulation report renderer and consistency validator.

package report

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"

	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/policy"
	"github.com/strycks/rgw-tiering-algo/internal/artifact"
	"github.com/strycks/rgw-tiering-algo/internal/config"
)

func fmtFloat(v *float64) string {
	if v == nil {
		return "-"
	}
	return fmt.Sprintf("%.6g", *v)
}

func fmtFloatVal(v float64) string {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return "-"
	}
	return fmt.Sprintf("%.6g", v)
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

func sumTransitions(m map[string]int64) string {
	if m == nil {
		return "-"
	}
	var sum int64
	for _, v := range m {
		sum += v
	}
	return fmt.Sprintf("%d", sum)
}

type categoryArtifacts struct {
	cat      config.SizeCategory
	opt      artifact.OPTData
	sweep    artifact.SweepData
	full     artifact.FullData
	proposal artifact.ProposalData
	recency  *artifact.RecencyData
	polBytes []byte
}

// GenerateMarkdownReport reads run artifacts from runDir, cross-checks them per FIX_v2 §7.4, and renders report.md per §7.6.
func GenerateMarkdownReport(runDir string) (string, error) {
	var manifest artifact.ManifestData
	if err := artifact.ReadJSON(filepath.Join(runDir, "manifest.json"), &manifest, artifact.SchemaManifestV3); err != nil {
		return "", fmt.Errorf("read manifest.json: %w", err)
	}

	var traceSummary artifact.TraceSummaryData
	if err := artifact.ReadJSON(filepath.Join(runDir, "trace_summary.json"), &traceSummary, artifact.SchemaTraceSummaryV2); err != nil {
		return "", fmt.Errorf("read trace_summary.json: %w", err)
	}

	var payback artifact.PaybackData
	if err := artifact.ReadJSON(filepath.Join(runDir, "payback.json"), &payback, artifact.SchemaPaybackV2); err != nil {
		return "", fmt.Errorf("read payback.json: %w", err)
	}

	// Extract size_categories from manifest.ExperimentResolved
	resExp, err := manifest.ResolvedExperiment()
	if err != nil {
		return "", fmt.Errorf("manifest.experiment_resolved: %w", err)
	}
	categories := resExp.SizeCategories
	if len(categories) == 0 {
		return "", fmt.Errorf("manifest has no size_categories")
	}

	// Cross-check subdirectories under categories/
	catDir := filepath.Join(runDir, "categories")
	dirEntries, err := os.ReadDir(catDir)
	if err != nil {
		return "", fmt.Errorf("read categories dir %s: %w", catDir, err)
	}
	actualDirs := make(map[string]bool)
	for _, de := range dirEntries {
		if de.IsDir() {
			actualDirs[de.Name()] = true
		}
	}
	expectedCats := make(map[string]bool)
	for _, c := range categories {
		expectedCats[c.Name] = true
	}
	if len(actualDirs) != len(expectedCats) {
		return "", fmt.Errorf("categories directory count mismatch: found %d, expected %d", len(actualDirs), len(expectedCats))
	}
	for name := range expectedCats {
		if !actualDirs[name] {
			return "", fmt.Errorf("missing category directory for %q", name)
		}
	}
	for name := range actualDirs {
		if !expectedCats[name] {
			return "", fmt.Errorf("unexpected category directory %q", name)
		}
	}

	var catArtifacts []categoryArtifacts

	// Validate each category per FIX_v2 §7.4
	T := len(manifest.Tiers)
	for _, cat := range categories {
		cDir := filepath.Join(catDir, cat.Name)

		var opt artifact.OPTData
		if err := artifact.ReadJSON(filepath.Join(cDir, "opt.json"), &opt, artifact.SchemaOptV3); err != nil {
			return "", fmt.Errorf("category %s read opt.json: %w", cat.Name, err)
		}

		var sweep artifact.SweepData
		if err := artifact.ReadJSON(filepath.Join(cDir, "sweep.json"), &sweep, artifact.SchemaSweepV3); err != nil {
			return "", fmt.Errorf("category %s read sweep.json: %w", cat.Name, err)
		}

		var full artifact.FullData
		if err := artifact.ReadJSON(filepath.Join(cDir, "full.json"), &full, artifact.SchemaFullV3); err != nil {
			return "", fmt.Errorf("category %s read full.json: %w", cat.Name, err)
		}

		var proposal artifact.ProposalData
		if err := artifact.ReadJSON(filepath.Join(cDir, "proposal.json"), &proposal, artifact.SchemaProposalV2); err != nil {
			return "", fmt.Errorf("category %s read proposal.json: %w", cat.Name, err)
		}

		// 1. Category name and size_bytes match
		for _, artCat := range []artifact.Category{opt.Category, sweep.Category, full.Category, proposal.Category} {
			if artCat.Name != cat.Name || artCat.SizeBytes != cat.SizeBytes {
				return "", fmt.Errorf("category %s mismatch in artifact: got %s (%d), want %s (%d)",
					cat.Name, artCat.Name, artCat.SizeBytes, cat.Name, cat.SizeBytes)
			}
		}

		// Tiers match manifest.tiers
		if !reflect.DeepEqual(opt.Tiers, manifest.Tiers) || !reflect.DeepEqual(sweep.Tiers, manifest.Tiers) || !reflect.DeepEqual(full.Tiers, manifest.Tiers) {
			return "", fmt.Errorf("category %s: tiers mismatch with manifest", cat.Name)
		}
		if opt.InitialTier != manifest.Tiers[0] || sweep.InitialTier != manifest.Tiers[0] || full.InitialTier != manifest.Tiers[0] {
			return "", fmt.Errorf("category %s: initial_tier mismatch with manifest tiers[0]", cat.Name)
		}

		// 2. Windows match trace_summary.windows
		sumWin := traceSummary.Windows
		for _, w := range []artifact.OPTWindows{opt.Windows, sweep.Windows, full.Windows} {
			if w.TrainStart != sumWin.TrainStart || w.Split != sumWin.Split || w.End != sumWin.End {
				return "", fmt.Errorf("category %s: windows mismatch with trace_summary.windows", cat.Name)
			}
		}

		// 3. full.candidates: unique IDs, exactly one is_baseline, all sweep.top_k in full with m = 0
		fullIDs := make(map[string]int)
		var baselineCand *artifact.CandidateB
		for idx, c := range full.Candidates {
			if _, exists := fullIDs[c.ID]; exists {
				return "", fmt.Errorf("category %s: duplicate candidate ID %q in full.candidates", cat.Name, c.ID)
			}
			fullIDs[c.ID] = idx
			if c.IsBaseline {
				if baselineCand != nil {
					return "", fmt.Errorf("category %s: multiple baseline candidates in full.candidates", cat.Name)
				}
				cCopy := c
				baselineCand = &cCopy
			}
		}
		if baselineCand == nil {
			return "", fmt.Errorf("category %s: no baseline candidate in full.candidates", cat.Name)
		}

		for _, a := range sweep.Alphas {
			found := false
			for _, k := range a.Kept {
				if k.ID == a.ThetaStarID {
					found = true
					break
				}
			}
			if !found {
				return "", fmt.Errorf("category %s: alpha %.6g: theta_star_id %q not in kept", cat.Name, a.Alpha, a.ThetaStarID)
			}
		}
		for _, tk := range sweep.TopK {
			if tk.MinObjectSizeBytes != 0 {
				return "", fmt.Errorf("category %s: sweep.top_k candidate %q has m = %d, want 0", cat.Name, tk.ID, tk.MinObjectSizeBytes)
			}
			idx, exists := fullIDs[tk.ID]
			if !exists {
				return "", fmt.Errorf("category %s: sweep.top_k candidate %q not found in full.candidates", cat.Name, tk.ID)
			}
			if full.Candidates[idx].MinObjectSizeBytes != 0 {
				return "", fmt.Errorf("category %s: sweep.top_k candidate %q in full has m = %d, want 0", cat.Name, tk.ID, full.Candidates[idx].MinObjectSizeBytes)
			}
		}

		// 4. proposal.baseline_id is candidate baseline; pareto and top_violators in full
		if proposal.BaselineID != baselineCand.ID {
			return "", fmt.Errorf("category %s: proposal.baseline_id %q != full baseline %q", cat.Name, proposal.BaselineID, baselineCand.ID)
		}
		for _, pid := range proposal.Pareto {
			if _, exists := fullIDs[pid]; !exists {
				return "", fmt.Errorf("category %s: pareto candidate %q not in full.candidates", cat.Name, pid)
			}
		}
		for i, tv := range proposal.TopViolators {
			if _, exists := fullIDs[tv.ID]; !exists {
				return "", fmt.Errorf("category %s: top_violator %q not in full.candidates", cat.Name, tv.ID)
			}
			if err := artifact.ValidateWindowMetrics(tv.Train, T, artifact.MetricsLayerB, fmt.Sprintf("proposal.top_violators[%d].train", i)); err != nil {
				return "", fmt.Errorf("category %s: %w", cat.Name, err)
			}
		}

		// 5 & 6. Status check
		polPath := filepath.Join(cDir, "proposed_policy.json")
		var polBytes []byte

		if proposal.Status == "FEASIBLE" {
			if proposal.ChosenID == nil || proposal.Chosen == nil {
				return "", fmt.Errorf("category %s: status FEASIBLE but chosen_id or chosen is nil", cat.Name)
			}
			chosenIdx, exists := fullIDs[*proposal.ChosenID]
			if !exists {
				return "", fmt.Errorf("category %s: chosen_id %q not in full.candidates", cat.Name, *proposal.ChosenID)
			}
			fullChosen := full.Candidates[chosenIdx]
			if !reflect.DeepEqual(fullChosen, *proposal.Chosen) {
				return "", fmt.Errorf("category %s: proposal.chosen mismatch with full candidate", cat.Name)
			}
			if !fullChosen.Feasible {
				return "", fmt.Errorf("category %s: chosen candidate %q is not feasible", cat.Name, fullChosen.ID)
			}

			// proposed_policy.json must exist and validate strictly
			var readErr error
			polBytes, readErr = os.ReadFile(polPath)
			if readErr != nil {
				return "", fmt.Errorf("category %s: read proposed_policy.json: %w", cat.Name, readErr)
			}

			dec := json.NewDecoder(bytes.NewReader(polBytes))
			dec.DisallowUnknownFields()
			var propPol policy.Policy
			if err := dec.Decode(&propPol); err != nil {
				return "", fmt.Errorf("category %s: decode proposed_policy.json: %w", cat.Name, err)
			}
			var trailing json.RawMessage
			if err := dec.Decode(&trailing); err != io.EOF {
				return "", fmt.Errorf("category %s: proposed_policy.json has trailing data", cat.Name)
			}
			if err := propPol.Validate(); err != nil {
				return "", fmt.Errorf("category %s: proposed_policy.json validation failed: %w", cat.Name, err)
			}

			if len(propPol.Tiers) != T {
				return "", fmt.Errorf("category %s: proposed_policy tier count %d != manifest %d", cat.Name, len(propPol.Tiers), T)
			}
			for j, t := range propPol.Tiers {
				if t.StorageClass != manifest.Tiers[j] {
					return "", fmt.Errorf("category %s: proposed_policy tier %d storage_class %q != manifest %q",
						cat.Name, j, t.StorageClass, manifest.Tiers[j])
				}
				if j < T-1 {
					if t.MinScore != fullChosen.Theta[j] {
						return "", fmt.Errorf("category %s: tier %d min_score %v != chosen %v",
							cat.Name, j, t.MinScore, fullChosen.Theta[j])
					}
				} else {
					if t.MinScore != 0.0 {
						return "", fmt.Errorf("category %s: final tier min_score %v != 0", cat.Name, t.MinScore)
					}
				}
			}
			if propPol.EWMAAlpha != fullChosen.Alpha {
				return "", fmt.Errorf("category %s: proposed_policy alpha %v != chosen %v", cat.Name, propPol.EWMAAlpha, fullChosen.Alpha)
			}
			if propPol.MinObjectSizeBytes != fullChosen.MinObjectSizeBytes {
				return "", fmt.Errorf("category %s: proposed_policy min_object_size_bytes %d != chosen %d",
					cat.Name, propPol.MinObjectSizeBytes, fullChosen.MinObjectSizeBytes)
			}
			if propPol.DeferDays != manifest.BaseDeferDays {
				return "", fmt.Errorf("category %s: defer_days %d != manifest base %d", cat.Name, propPol.DeferDays, manifest.BaseDeferDays)
			}
			if propPol.MaxEvalHorizonDays != manifest.BaseMaxEvalHorizonDays {
				return "", fmt.Errorf("category %s: max_eval_horizon_days %d != manifest base %d", cat.Name, propPol.MaxEvalHorizonDays, manifest.BaseMaxEvalHorizonDays)
			}
		} else if proposal.Status == "NO_FEASIBLE_CANDIDATE" {
			if proposal.ChosenID != nil || proposal.Chosen != nil || proposal.ChosenGap != nil {
				return "", fmt.Errorf("category %s: status NO_FEASIBLE_CANDIDATE but chosen fields are not null", cat.Name)
			}
			for _, c := range full.Candidates {
				if c.Feasible {
					return "", fmt.Errorf("category %s: status NO_FEASIBLE_CANDIDATE but found feasible candidate %s", cat.Name, c.ID)
				}
			}
			exists, statErr := statOptional(polPath)
			if statErr != nil {
				return "", fmt.Errorf("category %s: stat proposed_policy.json: %w", cat.Name, statErr)
			}
			if exists {
				return "", fmt.Errorf("category %s: proposed_policy.json exists when NO_FEASIBLE_CANDIDATE", cat.Name)
			}
		} else {
			return "", fmt.Errorf("category %s: invalid proposal status %q", cat.Name, proposal.Status)
		}

		var recData *artifact.RecencyData
		recPath := filepath.Join(cDir, "recency.json")
		existsRec, statErr := statOptional(recPath)
		if statErr != nil {
			return "", fmt.Errorf("category %s: stat recency.json: %w", cat.Name, statErr)
		}
		if existsRec {
			var rec artifact.RecencyData
			if err := artifact.ReadJSON(recPath, &rec, artifact.SchemaRecencyV1); err != nil {
				return "", fmt.Errorf("category %s: read recency.json: %w", cat.Name, err)
			}
			if rec.Category.Name != opt.Category.Name || rec.Category.SizeBytes != opt.Category.SizeBytes {
				return "", fmt.Errorf("category %s: recency category mismatch: got %s (%d), opt %s (%d)",
					cat.Name, rec.Category.Name, rec.Category.SizeBytes, opt.Category.Name, opt.Category.SizeBytes)
			}
			if len(rec.Tiers) != len(opt.Tiers) {
				return "", fmt.Errorf("category %s: recency tier count %d != opt %d", cat.Name, len(rec.Tiers), len(opt.Tiers))
			}
			for j := range rec.Tiers {
				if rec.Tiers[j] != opt.Tiers[j] {
					return "", fmt.Errorf("category %s: recency tier %d %q != opt %q", cat.Name, j, rec.Tiers[j], opt.Tiers[j])
				}
			}
			if rec.InitialTier != opt.InitialTier {
				return "", fmt.Errorf("category %s: recency initial_tier %q != opt %q", cat.Name, rec.InitialTier, opt.InitialTier)
			}
			if rec.Windows.TrainStart != opt.Windows.TrainStart || rec.Windows.Split != opt.Windows.Split || rec.Windows.End != opt.Windows.End {
				return "", fmt.Errorf("category %s: recency windows mismatch with opt", cat.Name)
			}
			recData = &rec
		}

		catArtifacts = append(catArtifacts, categoryArtifacts{
			cat:      cat,
			opt:      opt,
			sweep:    sweep,
			full:     full,
			proposal: proposal,
			recency:  recData,
			polBytes: polBytes,
		})
	}

	recCount := 0
	for _, ca := range catArtifacts {
		if ca.recency != nil {
			recCount++
		}
	}
	if recCount > 0 && recCount < len(catArtifacts) {
		return "", fmt.Errorf("partial recency artifacts: %d of %d categories have recency.json", recCount, len(catArtifacts))
	}
	if recCount == len(catArtifacts) {
		first := catArtifacts[0].recency
		for i := 1; i < len(catArtifacts); i++ {
			cur := catArtifacts[i].recency
			if !reflect.DeepEqual(cur.IdleDays, first.IdleDays) {
				return "", fmt.Errorf("idle_days mismatch between category %s (%v) and %s (%v)",
					first.Category.Name, first.IdleDays, cur.Category.Name, cur.IdleDays)
			}
			if cur.MinObjectSizeBytes != first.MinObjectSizeBytes {
				return "", fmt.Errorf("min_object_size_bytes mismatch between category %s (%d) and %s (%d)",
					first.Category.Name, first.MinObjectSizeBytes, cur.Category.Name, cur.MinObjectSizeBytes)
			}
		}
	}

	// Format report per FIX_v2 §7.6
	var sb strings.Builder

	// 1. Top Warning Banner and Run Metadata
	if manifest.CostExample {
		sb.WriteString("# COST MODEL IS AN EXAMPLE — RESULTS ARE NOT A RECOMMENDATION\n\n")
	}
	sb.WriteString("# Storage Tiering Simulation Report\n\n")

	sb.WriteString("## 1. Run Metadata\n\n")
	sb.WriteString(fmt.Sprintf("- **Run ID**: `%s`\n", manifest.RunID))
	sb.WriteString(fmt.Sprintf("- **Simulator Revision**: `%s`\n", manifest.SimulatorRevision))
	if manifest.VCSModified != nil {
		sb.WriteString(fmt.Sprintf("- **VCS Modified**: `%t`\n", *manifest.VCSModified))
	} else {
		sb.WriteString("- **VCS Modified**: -\n")
	}
	sb.WriteString(fmt.Sprintf("- **Go Version**: `%s`\n", manifest.GoVersion))
	sb.WriteString(fmt.Sprintf("- **Cost Source**: `%s` (Unit: `%s`, Note: `%s`)\n",
		manifest.CostSource, manifest.CostUnit, manifest.CostUnitNote))
	sb.WriteString("\n### Input Artifacts\n\n| Input | SHA256 |\n|---|---|\n")
	inputKeys := make([]string, 0, len(manifest.Inputs))
	for k := range manifest.Inputs {
		inputKeys = append(inputKeys, k)
	}
	sort.Strings(inputKeys)
	for _, k := range inputKeys {
		item := manifest.Inputs[k]
		sb.WriteString(fmt.Sprintf("| `%s` | `%s` |\n", k, item.SHA256))
	}
	sb.WriteString("\n")

	// 2. Payback Table
	sb.WriteString("## 2. Payback Horizon Analysis\n\n")
	sb.WriteString("| Category | Size | From→To | Move (cu) | Move per GiB | Saving per day | Payback days |\n")
	sb.WriteString("|---|---|---|---|---|---|---|\n")
	for _, row := range payback.Rows {
		pbStr := "∞"
		if row.PaybackDays != nil {
			pbStr = fmt.Sprintf("%.6g", *row.PaybackDays)
		}
		sb.WriteString(fmt.Sprintf("| %s | %d | %s→%s | %s | %s | %s | %s |\n",
			row.Category, row.SizeBytes, row.From, row.To,
			fmtFloatVal(row.MoveCost), fmtFloatVal(row.MoveCostPerGiB),
			fmtFloatVal(row.SavingPerDay), pbStr))
	}
	sb.WriteString("\n")

	// 3. Trace Summary
	sb.WriteString("## 3. Trace Summary\n\n")
	sb.WriteString("| Metric | Value |\n|---|---|\n")
	sb.WriteString(fmt.Sprintf("| Objects | %d |\n", traceSummary.NObjects))
	sb.WriteString(fmt.Sprintf("| Days | %d |\n", traceSummary.NDays))
	sb.WriteString(fmt.Sprintf("| Windows (Train/Test) | [%d, %d) / [%d, %d) |\n",
		traceSummary.Windows.TrainStart, traceSummary.Windows.Split,
		traceSummary.Windows.Split, traceSummary.Windows.End))
	sb.WriteString(fmt.Sprintf("| Total Accesses | %d |\n", traceSummary.TotalAccesses))
	sb.WriteString(fmt.Sprintf("| Accesses (Warmup) | %d |\n", traceSummary.AccessesByWindow.Warmup))
	sb.WriteString(fmt.Sprintf("| Accesses (Train) | %d |\n", traceSummary.AccessesByWindow.Train))
	sb.WriteString(fmt.Sprintf("| Accesses (Test) | %d |\n", traceSummary.AccessesByWindow.Test))
	sb.WriteString(fmt.Sprintf("| Put-Only Objects | %d |\n", traceSummary.PutOnlyObjects))
	sb.WriteString(fmt.Sprintf("| Max Daily Count | %d |\n", traceSummary.MaxDailyCount))
	sb.WriteString("\n")

	if len(traceSummary.ClassCounts) > 0 {
		sb.WriteString("### Class Breakdown\n\n| Class | Objects | Accesses |\n|---|---|---|\n")
		clsKeys := make([]string, 0, len(traceSummary.ClassCounts))
		for k := range traceSummary.ClassCounts {
			clsKeys = append(clsKeys, k)
		}
		sort.Strings(clsKeys)
		for _, k := range clsKeys {
			sb.WriteString(fmt.Sprintf("| %s | %d | %d |\n", k, traceSummary.ClassCounts[k], traceSummary.AccessesByClass[k]))
		}
		sb.WriteString("\n")
	}

	// 4. Category Overview Table
	sb.WriteString("## 4. Size Category Summary\n\n")
	sb.WriteString("| Category | Size | OPT train | OPT test | Baseline train | Baseline test | Status | Chosen id | Chosen train | Chosen test | Chosen ratio train | Chosen ratio test | Train ties |\n")
	sb.WriteString("|---|---|---|---|---|---|---|---|---|---|---|---|---|\n")

	for _, ca := range catArtifacts {
		var baseCand artifact.CandidateB
		for _, c := range ca.full.Candidates {
			if c.IsBaseline {
				baseCand = c
				break
			}
		}

		chosenID := "-"
		chosenTrain := "-"
		chosenTest := "-"
		chosenRatioTrain := "-"
		chosenRatioTest := "-"
		trainTies := "-"

		if ca.proposal.Chosen != nil {
			chosenID = *ca.proposal.ChosenID
			chosenTrain = fmtFloatVal(ca.proposal.Chosen.Train.Total)
			chosenTest = fmtFloatVal(ca.proposal.Chosen.Test.Total)
			if ca.opt.Train.Total > 0 {
				chosenRatioTrain = fmtFloatVal(ca.proposal.Chosen.Train.Total / ca.opt.Train.Total)
			}
			if ca.opt.Test.Total > 0 {
				chosenRatioTest = fmtFloatVal(ca.proposal.Chosen.Test.Total / ca.opt.Test.Total)
			}
			if ca.proposal.TrainTiesWithChosen != nil {
				trainTies = fmt.Sprintf("%d", *ca.proposal.TrainTiesWithChosen)
			}
		}

		sb.WriteString(fmt.Sprintf("| %s | %d | %s | %s | %s | %s | %s | `%s` | %s | %s | %s | %s | %s |\n",
			ca.cat.Name, ca.cat.SizeBytes,
			fmtFloatVal(ca.opt.Train.Total), fmtFloatVal(ca.opt.Test.Total),
			fmtFloatVal(baseCand.Train.Total), fmtFloatVal(baseCand.Test.Total),
			ca.proposal.Status, chosenID, chosenTrain, chosenTest,
			chosenRatioTrain, chosenRatioTest, trainTies))
	}
	sb.WriteString("\n")

	if recCount == len(catArtifacts) {
		firstRec := catArtifacts[0].recency
		sb.WriteString("## 4a. EWMA vs Recency Baseline (AWS Intelligent-Tiering)\n\n")
		sb.WriteString(fmt.Sprintf("Recency baseline: `idle_days` = %v, `min_object_size_bytes` = %d.\n\n",
			firstRec.IdleDays, firstRec.MinObjectSizeBytes))
		sb.WriteString("Recency moves an object to tier j once it has not been accessed for `idle_days[j-1]` consecutive days and returns it to the first tier the day after any access; objects smaller than `min_object_size_bytes` never move. Move costs come from the cost model; the Intelligent-Tiering monitoring fee and its free tier moves are not modelled. The Archive Access and Deep Archive Access tiers, which do not give instant access, are not simulated, and the simulator simplifications in README §7 apply to both policies. EWMA is the candidate chosen on the train window (`proposal.json`); its test numbers are out-of-sample, while recency has no fitted parameters.\n\n")

		// Test window
		sb.WriteString("#### Test window\n\n")
		sb.WriteString("| Category | OPT | EWMA | Recency | Recency / EWMA | EWMA ratio to OPT | Recency ratio to OPT | EWMA moves | Recency moves | EWMA feasible | Recency feasible | Recency cold ratio |\n")
		sb.WriteString("|---|---|---|---|---|---|---|---|---|---|---|---|\n")
		for _, ca := range catArtifacts {
			rec := ca.recency
			optTotal := ca.opt.Test.Total
			recTotal := rec.Test.Total

			ewmaStr := "-"
			recOverEwmaStr := "-"
			ewmaRatioStr := "-"
			ewmaMovesStr := "-"
			ewmaFeasStr := "-"

			if ca.proposal.Chosen != nil {
				ch := ca.proposal.Chosen
				ewmaTotal := ch.Test.Total
				ewmaStr = fmtFloatVal(ewmaTotal)
				if ewmaTotal > 0 {
					recOverEwmaStr = fmtFloatVal(recTotal / ewmaTotal)
				}
				if optTotal > 0 {
					ewmaRatioStr = fmtFloatVal(ewmaTotal / optTotal)
				}
				ewmaMovesStr = sumTransitions(ch.Test.Transitions)
				ewmaFeasStr = fmt.Sprintf("%t", ch.FeasibleTest)
			}

			recRatioStr := "-"
			if optTotal > 0 {
				recRatioStr = fmtFloatVal(recTotal / optTotal)
			}
			recMovesStr := sumTransitions(rec.Test.Transitions)
			recFeasStr := fmt.Sprintf("%t", rec.FeasibleTest)
			recColdRatioStr := fmtFloatSlice(rec.Test.ColdAccessRatio)

			sb.WriteString(fmt.Sprintf("| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |\n",
				ca.cat.Name, fmtFloatVal(optTotal), ewmaStr, fmtFloatVal(recTotal),
				recOverEwmaStr, ewmaRatioStr, recRatioStr,
				ewmaMovesStr, recMovesStr, ewmaFeasStr, recFeasStr, recColdRatioStr))
		}
		sb.WriteString("\n")

		// Train window
		sb.WriteString("#### Train window\n\n")
		sb.WriteString("| Category | OPT | EWMA | Recency | Recency / EWMA | EWMA ratio to OPT | Recency ratio to OPT | EWMA moves | Recency moves | EWMA feasible | Recency feasible | Recency cold ratio |\n")
		sb.WriteString("|---|---|---|---|---|---|---|---|---|---|---|---|\n")
		for _, ca := range catArtifacts {
			rec := ca.recency
			optTotal := ca.opt.Train.Total
			recTotal := rec.Train.Total

			ewmaStr := "-"
			recOverEwmaStr := "-"
			ewmaRatioStr := "-"
			ewmaMovesStr := "-"
			ewmaFeasStr := "-"

			if ca.proposal.Chosen != nil {
				ch := ca.proposal.Chosen
				ewmaTotal := ch.Train.Total
				ewmaStr = fmtFloatVal(ewmaTotal)
				if ewmaTotal > 0 {
					recOverEwmaStr = fmtFloatVal(recTotal / ewmaTotal)
				}
				if optTotal > 0 {
					ewmaRatioStr = fmtFloatVal(ewmaTotal / optTotal)
				}
				ewmaMovesStr = sumTransitions(ch.Train.Transitions)
				ewmaFeasStr = fmt.Sprintf("%t", ch.Feasible)
			}

			recRatioStr := "-"
			if optTotal > 0 {
				recRatioStr = fmtFloatVal(recTotal / optTotal)
			}
			recMovesStr := sumTransitions(rec.Train.Transitions)
			recFeasStr := fmt.Sprintf("%t", rec.Feasible)
			recColdRatioStr := fmtFloatSlice(rec.Train.ColdAccessRatio)

			sb.WriteString(fmt.Sprintf("| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |\n",
				ca.cat.Name, fmtFloatVal(optTotal), ewmaStr, fmtFloatVal(recTotal),
				recOverEwmaStr, ewmaRatioStr, recRatioStr,
				ewmaMovesStr, recMovesStr, ewmaFeasStr, recFeasStr, recColdRatioStr))
		}
		sb.WriteString("\n")
	}

	// 5. Detailed sections per category
	for _, ca := range catArtifacts {
		sb.WriteString(fmt.Sprintf("## Category %s (%d bytes)\n\n", ca.cat.Name, ca.cat.SizeBytes))

		// OPT
		sb.WriteString("### Offline Optimal (OPT)\n\n")
		sb.WriteString("| Window | Total | Storage | Access | Move | Transitions |\n")
		sb.WriteString("|---|---|---|---|---|---|\n")
		sb.WriteString(fmt.Sprintf("| Train | %s | %s | %s | %s | %v |\n",
			fmtFloatVal(ca.opt.Train.Total), fmtFloatVal(ca.opt.Train.Storage),
			fmtFloatVal(ca.opt.Train.Access), fmtFloatVal(ca.opt.Train.Move), ca.opt.Train.Transitions))
		sb.WriteString(fmt.Sprintf("| Test | %s | %s | %s | %s | %v |\n",
			fmtFloatVal(ca.opt.Test.Total), fmtFloatVal(ca.opt.Test.Storage),
			fmtFloatVal(ca.opt.Test.Access), fmtFloatVal(ca.opt.Test.Move), ca.opt.Test.Transitions))
		sb.WriteString(fmt.Sprintf("| Full | %s | %s | %s | %s | %v |\n\n",
			fmtFloatVal(ca.opt.Full.Total), fmtFloatVal(ca.opt.Full.Storage),
			fmtFloatVal(ca.opt.Full.Access), fmtFloatVal(ca.opt.Full.Move), ca.opt.Full.Transitions))

		// Layer A Sweep
		sb.WriteString("### Layer A Sweep\n\n")
		sb.WriteString(fmt.Sprintf("- **Theta Grid**: min=%s, max=%s, rel_step=%s, max_points=%d, points=%d\n\n",
			fmtFloatVal(ca.sweep.ThetaGrid.Min), fmtFloatVal(ca.sweep.ThetaGrid.Max),
			fmtFloatVal(ca.sweep.ThetaGrid.RelStep), ca.sweep.ThetaGrid.MaxPoints, len(ca.sweep.ThetaGrid.Values)))

		sb.WriteString("#### Alpha Summary\n\n")
		sb.WriteString("| Alpha | Source | Round | Candidates | Records train | Records test | Pairs train | Pairs test | Best feasible train | Best feasible ratio train | Best unconstrained train | Theta* id | Theta* test | Theta* ratio test |\n")
		sb.WriteString("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|\n")
		for _, a := range ca.sweep.Alphas {
			bestFeasTrain := "-"
			bestFeasRatioTrain := "-"
			for _, c := range a.Kept {
				if c.Feasible {
					bestFeasTrain = fmtFloatVal(c.Train.Total)
					bestFeasRatioTrain = fmtFloat(c.Train.RatioToOpt)
					break
				}
			}
			bestUnconstrainedTrain := fmtFloatVal(a.BestUnconstrained.Train.Total)

			var thetaStarCand *artifact.CandidateA
			for i := range a.Kept {
				if a.Kept[i].ID == a.ThetaStarID {
					thetaStarCand = &a.Kept[i]
					break
				}
			}
			if thetaStarCand == nil {
				return "", fmt.Errorf("category %s: alpha %.6g: theta_star_id %q not in kept", ca.cat.Name, a.Alpha, a.ThetaStarID)
			}
			thetaStarIDStr := fmt.Sprintf("`%s`", thetaStarCand.ID)
			thetaStarTestStr := fmtFloatVal(thetaStarCand.Test.Total)
			thetaStarRatioTestStr := fmtFloat(thetaStarCand.Test.RatioToOpt)

			sb.WriteString(fmt.Sprintf("| %s | %s | %d | %d | %d | %d | %d | %d | %s | %s | %s | %s | %s | %s |\n",
				fmtFloatVal(a.Alpha), a.Source, a.Round, a.NCandidates,
				a.Counts.RecordsTrain, a.Counts.RecordsTest, a.Counts.PairsTrain, a.Counts.PairsTest,
				bestFeasTrain, bestFeasRatioTrain, bestUnconstrainedTrain,
				thetaStarIDStr, thetaStarTestStr, thetaStarRatioTestStr))
		}
		sb.WriteString("\n")

		sb.WriteString("#### Out-of-Range Statistics by Alpha\n\n")
		sb.WriteString("| Alpha | Records | Zero % | Below Min % | Above Max % |\n")
		sb.WriteString("|---|---|---|---|---|\n")
		for _, a := range ca.sweep.Alphas {
			rec := a.OutOfRange.Records
			if rec == 0 {
				sb.WriteString(fmt.Sprintf("| %s | 0 | - | - | - |\n", fmtFloatVal(a.Alpha)))
			} else {
				zPct := float64(a.OutOfRange.Zero) / float64(rec) * 100
				bmPct := float64(a.OutOfRange.BelowMin) / float64(rec) * 100
				amPct := float64(a.OutOfRange.AboveMax) / float64(rec) * 100
				sb.WriteString(fmt.Sprintf("| %s | %d | %.6g%% | %.6g%% | %.6g%% |\n",
					fmtFloatVal(a.Alpha), rec, zPct, bmPct, amPct))
			}
		}
		sb.WriteString("\n")

		sb.WriteString("#### Top-K Layer A Candidates\n\n")
		sb.WriteString("| ID | Alpha | Theta | Feasible Train | Train Total | Feasible Test | Test Total |\n")
		sb.WriteString("|---|---|---|---|---|---|---|\n")
		for _, c := range ca.sweep.TopK {
			sb.WriteString(fmt.Sprintf("| `%s` | %s | %s | %v | %s | %v | %s |\n",
				c.ID, fmtFloatVal(c.Alpha), fmtFloatSlice(c.Theta),
				c.Feasible, fmtFloatVal(c.Train.Total), c.FeasibleTest, fmtFloatVal(c.Test.Total)))
		}
		sb.WriteString("\n")

		// Layer B Simulation
		sb.WriteString("### Layer B Simulation\n\n")
		sb.WriteString("| ID | Alpha | Theta | Baseline | Chosen | Train Total | Train Ratio to OPT | Feasible Train | Feasible Test | Test Total | Test Ratio to OPT | Cold Ratio | Mean Latency (ms) |\n")
		sb.WriteString("|---|---|---|---|---|---|---|---|---|---|---|---|---|\n")

		for _, c := range ca.full.Candidates {
			isChosen := (ca.proposal.ChosenID != nil && *ca.proposal.ChosenID == c.ID)
			ratioTrain := fmtFloat(c.Train.RatioToOpt)
			ratioTest := fmtFloat(c.Test.RatioToOpt)
			sb.WriteString(fmt.Sprintf("| `%s` | %s | %s | %v | %v | %s | %s | %v | %v | %s | %s | %s | %s |\n",
				c.ID, fmtFloatVal(c.Alpha), fmtFloatSlice(c.Theta),
				c.IsBaseline, isChosen,
				fmtFloatVal(c.Train.Total), ratioTrain, c.Feasible,
				c.FeasibleTest, fmtFloatVal(c.Test.Total), ratioTest,
				fmtFloatSlice(c.Train.ColdAccessRatio), fmtFloatVal(c.Train.MeanLatencyMs)))
		}
		sb.WriteString("\n")

		sb.WriteString("#### Layer B vs Layer A\n\n")
		sb.WriteString("| ID | m | Transitions train | Transitions test | Eval jobs train | Eval jobs test | Delta total train | Delta total test | Layer A ratio train | Layer A ratio test |\n")
		sb.WriteString("|---|---|---|---|---|---|---|---|---|---|\n")
		for _, c := range ca.full.Candidates {
			trTrain := sumTransitions(c.Train.Transitions)
			trTest := sumTransitions(c.Test.Transitions)
			sb.WriteString(fmt.Sprintf("| `%s` | %d | %s | %s | %d | %d | %s | %s | %s | %s |\n",
				c.ID, c.MinObjectSizeBytes, trTrain, trTest,
				c.Train.EvalJobs, c.Test.EvalJobs,
				fmtFloatVal(c.DeltaTotalTrain), fmtFloatVal(c.DeltaTotalTest),
				fmtFloat(c.LayerA.Train.RatioToOpt), fmtFloat(c.LayerA.Test.RatioToOpt)))
		}
		sb.WriteString("\n")

		if len(ca.proposal.Pareto) == 0 {
			sb.WriteString("- **Pareto**: -\n\n")
		} else {
			paretoIDs := make([]string, len(ca.proposal.Pareto))
			for i, pid := range ca.proposal.Pareto {
				paretoIDs[i] = fmt.Sprintf("`%s`", pid)
			}
			sb.WriteString(fmt.Sprintf("- **Pareto**: %s\n\n", strings.Join(paretoIDs, ", ")))
		}

		// Proposal
		sb.WriteString("### Policy Proposal\n\n")
		sb.WriteString(fmt.Sprintf("- **Status**: `%s`\n", ca.proposal.Status))
		if ca.proposal.Status == "FEASIBLE" && ca.proposal.ChosenID != nil {
			sb.WriteString(fmt.Sprintf("- **Chosen Candidate ID**: `%s`\n", *ca.proposal.ChosenID))
		}
		if ca.proposal.Stability != nil {
			spStr := "-"
			if ca.proposal.Stability.Spearman != nil {
				spStr = fmtFloatVal(*ca.proposal.Stability.Spearman)
			}
			sb.WriteString(fmt.Sprintf("- **Stability**: k=%d, Spearman=%s\n", ca.proposal.Stability.K, spStr))
		} else {
			sb.WriteString("- **Stability**: -\n")
		}
		if ca.proposal.TrainTiesWithChosen != nil {
			sb.WriteString(fmt.Sprintf("- **Train Ties With Chosen**: %d\n", *ca.proposal.TrainTiesWithChosen))
		} else {
			sb.WriteString("- **Train Ties With Chosen**: -\n")
		}
		if ca.proposal.ChosenGap != nil {
			sb.WriteString(fmt.Sprintf("- **Chosen Gap**: Train Total=%s, Test Total=%s\n",
				fmtFloatVal(ca.proposal.ChosenGap.TrainTotal), fmtFloatVal(ca.proposal.ChosenGap.TestTotal)))
		} else {
			sb.WriteString("- **Chosen Gap**: -\n")
		}

		if ca.proposal.Status == "FEASIBLE" && ca.proposal.ChosenID != nil {
			sb.WriteString("\n#### Proposed Policy (`proposed_policy.json`)\n\n```json\n")
			sb.WriteString(strings.TrimRight(string(ca.polBytes), "\r\n"))
			sb.WriteString("\n```\n\n")
		} else {
			sb.WriteString("\nNo candidate satisfied objective constraints on the train window.\n\n")
			if len(ca.proposal.TopViolators) > 0 {
				sb.WriteString("#### Top Violators\n\n| ID | Violation | Train Total | Mean Latency (ms) | Cold Ratio |\n|---|---|---|---|---|\n")
				for _, tv := range ca.proposal.TopViolators {
					sb.WriteString(fmt.Sprintf("| `%s` | %s | %s | %s | %s |\n",
						tv.ID, fmtFloatVal(tv.Violation), fmtFloatVal(tv.Train.Total),
						fmtFloatVal(tv.Train.MeanLatencyMs), fmtFloatSlice(tv.Train.ColdAccessRatio)))
				}
				sb.WriteString("\n")
			}
		}

		// Class breakdown
		if len(ca.full.Candidates) > 0 && len(ca.full.Candidates[0].ByClass) > 0 {
			sb.WriteString("#### Class Breakdown\n\n")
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
						candLabel, cls, fmtFloatVal(cm.Train.Total), fmtFloatVal(cm.Train.Storage), fmtFloatVal(cm.Train.Access),
						fmtFloatVal(cm.Train.Move), fmtFloatVal(cm.Train.Eval), fmtFloatSlice(cm.Train.ColdAccessRatio), fmtFloatVal(cm.Train.MeanLatencyMs)))
					sb.WriteString(fmt.Sprintf("| %s | %s | Test | %s | %s | %s | %s | %s | %s | %s |\n",
						candLabel, cls, fmtFloatVal(cm.Test.Total), fmtFloatVal(cm.Test.Storage), fmtFloatVal(cm.Test.Access),
						fmtFloatVal(cm.Test.Move), fmtFloatVal(cm.Test.Eval), fmtFloatSlice(cm.Test.ColdAccessRatio), fmtFloatVal(cm.Test.MeanLatencyMs)))
				}
			}

			if ca.proposal.Chosen != nil {
				renderCandClass("Chosen", *ca.proposal.Chosen)
			}
			for _, c := range ca.full.Candidates {
				if c.IsBaseline {
					renderCandClass("Baseline", c)
					break
				}
			}
			sb.WriteString("\n")
		}
	}

	// 6. Simulator Simplifications and Lower Bound per FIX_v2 §12
	sb.WriteString("## 6. Simulator Simplifications and Limits\n\n")
	sb.WriteString("### Simulator Simplifications\n\n")
	sb.WriteString("1. Transitions always succeed immediately; no STALE/BUSY/errors, no lease/PENDING.\n")
	sb.WriteString("2. No cross-day counter ingestion: counters read at the start of `today` include only accesses up to `today − 1`.\n")
	sb.WriteString("3. Every object is unversioned, current and has a real `id_tag`; `no_id_tag`, `null_noncurrent` and delete markers are not simulated.\n")
	sb.WriteString("4. The trace is a matrix of daily access counts. Every object is created by a PUT on day 0 (counted in `y_0`), starts in the first tier of the policy and lives until the end of the trace; DELETE and re-creation are not simulated.\n")
	sb.WriteString("5. Scheduler/queue delay, multiple workers, clock skew and the reconciler are not simulated.\n")
	sb.WriteString("6. Request filtering (HEAD, LIST, failed requests) happens before the trace is built; every count is a successful data access.\n")
	sb.WriteString("7. Every counted access is priced as a GET that reads the whole object (no byte ranges).\n")
	sb.WriteString("8. All objects of a size category have the same size; each category is simulated independently on the same trace.\n\n")

	sb.WriteString("### Lower Bound is not a Policy\n\n")
	sb.WriteString("OPT computes the dynamic programming lower bound over known futures (Viterbi offline optimal). It serves as a benchmark bound, not an online causal tiering policy.\n")

	return sb.String(), nil
}
