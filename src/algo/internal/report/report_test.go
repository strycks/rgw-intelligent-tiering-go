// SPDX-License-Identifier: LGPL-2.1-or-later

// Package report tests report generation, typed artifacts, and policy proposal.
// Spec reference: docs/PLANS/algo/FIX_v1.md §9, §10, §11.2, docs/PLANS/algo/FIX_v2.md §7.3, §7.4, §7.6, §10.2, §10.3
// Key Invariant: A7: Report numbers match JSON outputs; A8: proposed_policy passes policy.Validate; cross-checking fail-closed.
// Boundary: Unit tests for proposal selection, typed artifact validation, and report rendering.

package report_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/strycks/rgw-tiering-algo/internal/agentsnap"
	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/policy"
	"github.com/strycks/rgw-tiering-algo/internal/aggregate"
	"github.com/strycks/rgw-tiering-algo/internal/artifact"
	"github.com/strycks/rgw-tiering-algo/internal/config"
	"github.com/strycks/rgw-tiering-algo/internal/cost"
	"github.com/strycks/rgw-tiering-algo/internal/report"
)

func defaultTestPolicy() policy.Policy {
	return policy.Policy{
		EWMAAlpha: 0.5,
		Tiers: []policy.Tier{
			{StorageClass: "STANDARD", MinScore: 1.0},
			{StorageClass: "COLD", MinScore: 0.25},
			{StorageClass: "GLACIER", MinScore: 0.0},
		},
		MinObjectSizeBytes: 0,
		DeferDays:          3,
		MaxEvalHorizonDays: 180,
	}
}

func writeJSONFile(t *testing.T, path string, v any) {
	t.Helper()
	if err := artifact.WriteJSON(path, v); err != nil {
		t.Fatalf("WriteJSON failed: %v", err)
	}
}

// TestU_CFG_02 tests proposed_policy.json generation and validation.
// Spec: §11.2 U-CFG-02, Invariant A8.
func TestU_CFG_02(t *testing.T) {
	basePol := defaultTestPolicy()

	candB := artifact.CandidateB{
		ID:                 "a=0.2;t=0.8,0.15;m=1048576",
		Alpha:              0.2,
		Theta:              []float64{0.8, 0.15},
		MinObjectSizeBytes: 1048576,
		IsBaseline:         false,
		Feasible:           true,
		Violation:          0,
		FeasibleTest:       true,
		Train: artifact.WindowMetrics{
			Total:           500.0,
			ColdAccessRatio: []float64{0.02, 0.01},
			MeanLatencyMs:   30.0,
		},
		Test: artifact.WindowMetrics{
			Total:           250.0,
			ColdAccessRatio: []float64{0.02, 0.01},
			MeanLatencyMs:   30.0,
		},
		LayerA: artifact.LayerAMetrics{
			Train: artifact.WindowMetrics{
				Total:           500.0,
				ColdAccessRatio: []float64{0.02, 0.01},
				TierFraction:    []float64{0.7, 0.2, 0.1},
			},
			Test: artifact.WindowMetrics{
				Total:           250.0,
				ColdAccessRatio: []float64{0.02, 0.01},
				TierFraction:    []float64{0.7, 0.2, 0.1},
			},
		},
		JobsByPath: map[string]int64{"recalc": 1},
		ByClass:    map[string]artifact.ClassWindowMetrics{},
	}

	fullData := artifact.FullData{
		Schema:      artifact.SchemaFullV3,
		Category:    artifact.Category{Name: "4KiB", SizeBytes: 4096},
		Tiers:       []string{"STANDARD", "COLD", "GLACIER"},
		InitialTier: "STANDARD",
		Candidates:  []artifact.CandidateB{candB},
	}

	prop, propPol, err := report.Propose(nil, &fullData, basePol)
	if err != nil {
		t.Fatalf("Propose failed: %v", err)
	}

	if prop.Status != "FEASIBLE" {
		t.Fatalf("expected FEASIBLE status, got %q", prop.Status)
	}
	if propPol == nil {
		t.Fatal("expected non-nil ProposedPolicy")
	}

	// Invariant A8: proposed policy passes policy.Validate
	if err := propPol.Validate(); err != nil {
		t.Fatalf("proposed policy failed policy.Validate: %v", err)
	}

	// Verify fields match agent expectations and base policy inheritance
	if propPol.DeferDays != 3 {
		t.Errorf("defer_days: got %d, want 3", propPol.DeferDays)
	}
	if propPol.MaxEvalHorizonDays != 180 {
		t.Errorf("max_eval_horizon_days: got %d, want 180", propPol.MaxEvalHorizonDays)
	}
	if propPol.MinObjectSizeBytes != 1048576 {
		t.Errorf("min_object_size_bytes: got %d, want 1048576", propPol.MinObjectSizeBytes)
	}
	if propPol.EWMAAlpha != 0.2 {
		t.Errorf("ewma_alpha: got %v, want 0.2", propPol.EWMAAlpha)
	}
	if propPol.Tiers[0].MinScore != 0.8 || propPol.Tiers[1].MinScore != 0.15 || propPol.Tiers[2].MinScore != 0.0 {
		t.Errorf("tier thresholds mismatch: got %v", propPol.Tiers)
	}

	outDir := t.TempDir()
	if err := report.WriteProposal(outDir, prop, propPol); err != nil {
		t.Fatalf("WriteProposal failed: %v", err)
	}

	var readProp artifact.ProposalData
	if err := artifact.ReadJSON(filepath.Join(outDir, "proposal.json"), &readProp, artifact.SchemaProposalV2); err != nil {
		t.Fatalf("read proposal.json: %v", err)
	}
	if readProp.Status != "FEASIBLE" || readProp.ChosenID == nil || *readProp.ChosenID != candB.ID {
		t.Errorf("proposal.json content mismatch: %+v", readProp)
	}

	polBytes, err := os.ReadFile(filepath.Join(outDir, "proposed_policy.json"))
	if err != nil {
		t.Fatalf("read proposed_policy.json: %v", err)
	}
	var readPol policy.Policy
	if err := json.Unmarshal(polBytes, &readPol); err != nil {
		t.Fatalf("unmarshal proposed_policy.json: %v", err)
	}
	if err := readPol.Validate(); err != nil {
		t.Errorf("readPol Validate: %v", err)
	}
}

// TestU_SW_09 verifies that when no candidate is feasible, propose outputs NO_FEASIBLE_CANDIDATE.
// Spec: §11.2 U-SW-09.
func TestU_SW_09(t *testing.T) {
	basePol := defaultTestPolicy()

	cand1 := artifact.CandidateB{
		ID:           "c1",
		Alpha:        0.5,
		Theta:        []float64{0.8, 0.2},
		Feasible:     false,
		Violation:    15.0,
		FeasibleTest: false,
		Train: artifact.WindowMetrics{
			Total:           100.0,
			ColdAccessRatio: []float64{0.02, 0.01},
			MeanLatencyMs:   65.0,
		},
		Test: artifact.WindowMetrics{
			Total:           50.0,
			ColdAccessRatio: []float64{0.02, 0.01},
			MeanLatencyMs:   65.0,
		},
		LayerA: artifact.LayerAMetrics{
			Train: artifact.WindowMetrics{Total: 100.0, ColdAccessRatio: []float64{0.02, 0.01}, TierFraction: []float64{0.7, 0.2, 0.1}},
			Test:  artifact.WindowMetrics{Total: 50.0, ColdAccessRatio: []float64{0.02, 0.01}, TierFraction: []float64{0.7, 0.2, 0.1}},
		},
		JobsByPath: map[string]int64{"recalc": 1},
		ByClass:    map[string]artifact.ClassWindowMetrics{},
	}
	cand2 := artifact.CandidateB{
		ID:           "c2",
		Alpha:        0.3,
		Theta:        []float64{0.7, 0.1},
		Feasible:     false,
		Violation:    5.0,
		FeasibleTest: false,
		Train: artifact.WindowMetrics{
			Total:           120.0,
			ColdAccessRatio: []float64{0.02, 0.01},
			MeanLatencyMs:   55.0,
		},
		Test: artifact.WindowMetrics{
			Total:           60.0,
			ColdAccessRatio: []float64{0.02, 0.01},
			MeanLatencyMs:   55.0,
		},
		LayerA: artifact.LayerAMetrics{
			Train: artifact.WindowMetrics{Total: 120.0, ColdAccessRatio: []float64{0.02, 0.01}, TierFraction: []float64{0.7, 0.2, 0.1}},
			Test:  artifact.WindowMetrics{Total: 60.0, ColdAccessRatio: []float64{0.02, 0.01}, TierFraction: []float64{0.7, 0.2, 0.1}},
		},
		JobsByPath: map[string]int64{"recalc": 1},
		ByClass:    map[string]artifact.ClassWindowMetrics{},
	}

	fullData := artifact.FullData{
		Schema:      artifact.SchemaFullV3,
		Category:    artifact.Category{Name: "4KiB", SizeBytes: 4096},
		Tiers:       []string{"STANDARD", "COLD", "GLACIER"},
		InitialTier: "STANDARD",
		Candidates:  []artifact.CandidateB{cand1, cand2},
	}

	prop, propPol, err := report.Propose(nil, &fullData, basePol)
	if err != nil {
		t.Fatalf("Propose: %v", err)
	}

	if prop.Status != "NO_FEASIBLE_CANDIDATE" {
		t.Fatalf("expected status NO_FEASIBLE_CANDIDATE, got %s", prop.Status)
	}
	if prop.ChosenID != nil {
		t.Errorf("expected ChosenID == nil, got %v", prop.ChosenID)
	}
	if prop.Chosen != nil {
		t.Errorf("expected Chosen == nil, got %+v", prop.Chosen)
	}
	if propPol != nil {
		t.Errorf("expected propPol == nil on infeasible, got %+v", propPol)
	}
	if len(prop.TopViolators) != 2 {
		t.Fatalf("expected 2 top violators, got %d", len(prop.TopViolators))
	}
	// Violators sorted by violation ascending: c2 (violation 5) before c1 (violation 15)
	if prop.TopViolators[0].ID != "c2" || prop.TopViolators[1].ID != "c1" {
		t.Errorf("violators ordering mismatch: got %v, %v", prop.TopViolators[0].ID, prop.TopViolators[1].ID)
	}
}

// TestU_PROP_01 tests candidate selection under multi-tier constraints and Pareto stability.
// Spec: §11.2 U-PROP-01, §9.1.
func TestU_PROP_01(t *testing.T) {
	basePol := defaultTestPolicy()

	cInfeasible1 := artifact.CandidateB{
		ID:        "infeas_1",
		Alpha:     0.5,
		Theta:     []float64{0.8, 0.2},
		Feasible:  false,
		Violation: 10.0,
		Train:     artifact.WindowMetrics{Total: 50.0, ColdAccessRatio: []float64{0.1}},
		Test:      artifact.WindowMetrics{Total: 60.0},
		LayerA: artifact.LayerAMetrics{
			Train: artifact.WindowMetrics{Total: 50.0, ColdAccessRatio: []float64{0.1}, TierFraction: []float64{0.7, 0.2, 0.1}},
			Test:  artifact.WindowMetrics{Total: 60.0, ColdAccessRatio: []float64{0.1}, TierFraction: []float64{0.7, 0.2, 0.1}},
		},
		JobsByPath: map[string]int64{"recalc": 1},
		ByClass:    map[string]artifact.ClassWindowMetrics{},
	}
	cInfeasible2 := artifact.CandidateB{
		ID:        "infeas_2",
		Alpha:     0.5,
		Theta:     []float64{0.8, 0.2},
		Feasible:  false,
		Violation: 2.0,
		Train:     artifact.WindowMetrics{Total: 80.0, ColdAccessRatio: []float64{0.05}},
		Test:      artifact.WindowMetrics{Total: 90.0},
		LayerA: artifact.LayerAMetrics{
			Train: artifact.WindowMetrics{Total: 80.0, ColdAccessRatio: []float64{0.05}, TierFraction: []float64{0.7, 0.2, 0.1}},
			Test:  artifact.WindowMetrics{Total: 90.0, ColdAccessRatio: []float64{0.05}, TierFraction: []float64{0.7, 0.2, 0.1}},
		},
		JobsByPath: map[string]int64{"recalc": 1},
		ByClass:    map[string]artifact.ClassWindowMetrics{},
	}
	cFeasible1 := artifact.CandidateB{
		ID:        "feas_1",
		Alpha:     0.2,
		Theta:     []float64{0.8, 0.2},
		Feasible:  true,
		Violation: 0.0,
		Train:     artifact.WindowMetrics{Total: 100.0, ColdAccessRatio: []float64{0.03}},
		Test:      artifact.WindowMetrics{Total: 110.0},
		LayerA: artifact.LayerAMetrics{
			Train: artifact.WindowMetrics{Total: 100.0, ColdAccessRatio: []float64{0.03}, TierFraction: []float64{0.7, 0.2, 0.1}},
			Test:  artifact.WindowMetrics{Total: 110.0, ColdAccessRatio: []float64{0.03}, TierFraction: []float64{0.7, 0.2, 0.1}},
		},
		JobsByPath: map[string]int64{"recalc": 1},
		ByClass:    map[string]artifact.ClassWindowMetrics{},
	}
	cFeasible2 := artifact.CandidateB{
		ID:        "feas_2",
		Alpha:     0.5, // loses the tie: larger alpha
		Theta:     []float64{0.8, 0.2},
		Feasible:  true,
		Violation: 0.0,
		Train:     artifact.WindowMetrics{Total: 100.0, ColdAccessRatio: []float64{0.02}},
		Test:      artifact.WindowMetrics{Total: 105.0},
		LayerA: artifact.LayerAMetrics{
			Train: artifact.WindowMetrics{Total: 100.0, ColdAccessRatio: []float64{0.02}, TierFraction: []float64{0.7, 0.2, 0.1}},
			Test:  artifact.WindowMetrics{Total: 105.0, ColdAccessRatio: []float64{0.02}, TierFraction: []float64{0.7, 0.2, 0.1}},
		},
		JobsByPath: map[string]int64{"recalc": 1},
		ByClass:    map[string]artifact.ClassWindowMetrics{},
	}

	fullData := artifact.FullData{
		Schema:      artifact.SchemaFullV3,
		Category:    artifact.Category{Name: "4KiB", SizeBytes: 4096},
		Tiers:       []string{"STANDARD", "COLD", "GLACIER"},
		InitialTier: "STANDARD",
		Candidates:  []artifact.CandidateB{cInfeasible1, cInfeasible2, cFeasible1, cFeasible2},
	}

	prop, propPol, err := report.Propose(nil, &fullData, basePol)
	if err != nil {
		t.Fatalf("Propose: %v", err)
	}

	// 1. Feasible candidate chosen over infeasible; tie-break prefers smaller alpha cFeasible1
	if prop.Status != "FEASIBLE" {
		t.Fatalf("expected status FEASIBLE, got %s", prop.Status)
	}
	if prop.ChosenID == nil || *prop.ChosenID != "feas_1" {
		t.Fatalf("expected chosen_id feas_1, got %v", prop.ChosenID)
	}
	if propPol == nil {
		t.Fatal("expected non-nil propPol")
	}

	// 2. Chosen gap
	if prop.ChosenGap == nil || prop.ChosenGap.TrainTotal != 100.0 || prop.ChosenGap.TestTotal != 110.0 {
		t.Errorf("chosen_gap mismatch: %+v", prop.ChosenGap)
	}

	// 3. Pareto front
	expectedPareto := map[string]bool{"infeas_1": true, "infeas_2": true, "feas_2": true}
	for _, pID := range prop.Pareto {
		if !expectedPareto[pID] {
			t.Errorf("unexpected candidate %s in pareto front", pID)
		}
	}
	if len(prop.Pareto) != 3 {
		t.Errorf("expected 3 pareto candidates, got %d: %v", len(prop.Pareto), prop.Pareto)
	}

	// 4. Stability
	if prop.Stability == nil {
		t.Fatal("expected non-nil Stability")
	}
	if prop.Stability.K != 4 {
		t.Errorf("stability K: got %d, want 4", prop.Stability.K)
	}
}

func fileSHA256(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	h := sha256.Sum256(data)
	return hex.EncodeToString(h[:]), nil
}

// createRunDirFixture builds a full valid run directory with 2 size categories for report tests per FIX_v3 §9.3.
func createRunDirFixture(t *testing.T, costExample bool) string {
	dir := t.TempDir()
	inputsDir := filepath.Join(dir, "inputs")
	if err := os.MkdirAll(inputsDir, 0755); err != nil {
		t.Fatal(err)
	}

	costPath := filepath.Join(inputsDir, "cost.json")
	costData := `{"schema":"rgw-tiering-algo/cost/v1","source":"AWS S3 pricing","unit":"cu","unit_note":"cents per month","example":` + fmt.Sprintf("%t", costExample) + `,"storage_per_gib_month":{"STANDARD":0.023,"COLD":0.0125},"transitions":{"STANDARD":{"COLD":{"request":0.01,"byte_per_gib":0.005}}},"requests":{"STANDARD":{"get":0.0004,"put":0.005},"COLD":{"get":0.001,"put":0.01}}}`
	if err := os.WriteFile(costPath, []byte(costData), 0644); err != nil {
		t.Fatal(err)
	}

	polPath := filepath.Join(inputsDir, "policy.json")
	polData := `{"schema":"rgw-tiering-algo/policy/v1","ewma_alpha":0.5,"tiers":[{"storage_class":"STANDARD","min_score":1.0},{"storage_class":"COLD","min_score":0.0}],"min_object_size_bytes":0,"defer_days":3,"max_eval_horizon_days":180}`
	if err := os.WriteFile(polPath, []byte(polData), 0644); err != nil {
		t.Fatal(err)
	}

	tracePath := filepath.Join(inputsDir, "trace.csv.gz")
	if err := os.WriteFile(tracePath, []byte("dummy_trace_data"), 0644); err != nil {
		t.Fatal(err)
	}

	traceMetaPath := filepath.Join(inputsDir, "trace.meta.json")
	if err := os.WriteFile(traceMetaPath, []byte(`{"n_days":20}`), 0644); err != nil {
		t.Fatal(err)
	}

	expPath := filepath.Join(inputsDir, "exp.json")
	expJSON := fmt.Sprintf(`{
		"schema": "rgw-tiering-algo/experiment/v3",
		"trace": "%s",
		"cost": "%s",
		"base_policy": "%s",
		"size_categories": [
			{"name": "4KiB", "size_bytes": 4096},
			{"name": "1GiB", "size_bytes": 1073741824}
		],
		"warmup_days": 2,
		"train_fraction": 0.6,
		"objective": {
			"minimize": "total_cost",
			"constraints": []
		},
		"alpha_grid": [0.1, 0.5],
		"refine_rounds": 0,
		"refine_top": 2,
		"refine_points": 5,
		"theta_grid": {
			"min": 0.01,
			"max": 10.0,
			"rel_step": 0.1,
			"max_points": 50
		},
		"k_per_alpha": 2,
		"top_k": 5,
		"cd": {
			"restarts": 1,
			"max_rounds": 1,
			"seed": 42
		},
		"workers": 1,
		"max_objects": 1000,
		"max_records": 10000
	}`, tracePath, costPath, polPath)
	if err := os.WriteFile(expPath, []byte(expJSON), 0644); err != nil {
		t.Fatal(err)
	}

	expParsed, err := config.Parse([]byte(expJSON), expPath)
	if err != nil {
		t.Fatalf("Parse fixture exp: %v", err)
	}
	expResolvedBytes, err := json.Marshal(expParsed)
	if err != nil {
		t.Fatal(err)
	}

	var snap artifact.AgentSnapshot
	if err := json.Unmarshal(agentsnap.SnapshotJSON, &snap); err != nil {
		t.Fatal(err)
	}

	inputsMap := make(map[string]artifact.ManifestInputItem)
	for name, p := range map[string]string{
		"experiment":  expPath,
		"cost":        costPath,
		"base_policy": polPath,
		"trace":       tracePath,
		"trace_meta":  traceMetaPath,
	} {
		h, err := fileSHA256(p)
		if err != nil {
			t.Fatal(err)
		}
		inputsMap[name] = artifact.ManifestInputItem{Path: p, SHA256: h}
	}

	vcsVal := true
	manifest := artifact.ManifestData{
		Schema:                 artifact.SchemaManifestV3,
		RunID:                  "20261008T120000Z",
		SimulatorRevision:      "unknown",
		VCSModified:            &vcsVal,
		GoVersion:              "go1.24.0",
		Tiers:                  []string{"STANDARD", "COLD"},
		BaseDeferDays:          3,
		BaseMaxEvalHorizonDays: 180,
		CostSource:             "AWS S3 pricing",
		CostUnit:               "cu",
		CostUnitNote:           "cents per month",
		CostExample:            costExample,
		ExperimentResolved:     json.RawMessage(expResolvedBytes),
		Inputs:                 inputsMap,
		AgentsnapSnapshot:      snap,
	}
	writeJSONFile(t, filepath.Join(dir, "manifest.json"), &manifest)

	optWin := artifact.OPTWindows{
		TrainStart: 2,
		Split:      14,
		End:        20,
	}

	traceSummary := artifact.TraceSummaryData{
		Schema:           artifact.SchemaTraceSummaryV2,
		NObjects:         100,
		NDays:            20,
		Windows:          optWin,
		TotalAccesses:    600,
		AccessesByWindow: artifact.AccessesByWindow{Warmup: 50, Train: 350, Test: 200},
		ClassCounts:      map[string]int64{"decay": 60, "steady": 40},
		AccessesByClass:  map[string]int64{"decay": 400, "steady": 200},
		PutOnlyObjects:   10,
		MaxDailyCount:    15,
	}
	writeJSONFile(t, filepath.Join(dir, "trace_summary.json"), &traceSummary)

	days := 10.0
	days1G := 45.71
	payback := artifact.PaybackData{
		Schema: artifact.SchemaPaybackV2,
		Rows: []artifact.PaybackRow{
			{
				Category:       "4KiB",
				SizeBytes:      4096,
				From:           "STANDARD",
				To:             "COLD",
				MoveCost:       0.001,
				MoveCostPerGiB: 0.262144,
				SavingPerDay:   0.0001,
				PaybackDays:    &days,
			},
			{
				Category:       "1GiB",
				SizeBytes:      1073741824,
				From:           "STANDARD",
				To:             "COLD",
				MoveCost:       1.6,
				MoveCostPerGiB: 1.6,
				SavingPerDay:   0.035,
				PaybackDays:    &days1G,
			},
		},
	}
	writeJSONFile(t, filepath.Join(dir, "payback.json"), &payback)

	propPol := policy.Policy{
		EWMAAlpha: 0.5,
		Tiers: []policy.Tier{
			{StorageClass: "STANDARD", MinScore: 1.0},
			{StorageClass: "COLD", MinScore: 0.0},
		},
		MinObjectSizeBytes: 0,
		DeferDays:          3,
		MaxEvalHorizonDays: 180,
	}

	// 1. Setup category 4KiB
	cDir4K := filepath.Join(dir, "categories", "4KiB")
	if err := os.MkdirAll(cDir4K, 0755); err != nil {
		t.Fatal(err)
	}
	artCat4K := artifact.Category{Name: "4KiB", SizeBytes: 4096}
	opt4K := artifact.OPTData{
		Schema:      artifact.SchemaOptV3,
		Category:    artCat4K,
		Tiers:       []string{"STANDARD", "COLD"},
		InitialTier: "STANDARD",
		Windows:     optWin,
		Train:       artifact.OPTMetric{Total: 125.75, Storage: 100.5, Access: 20.25, Move: 5.0},
		Test:        artifact.OPTMetric{Total: 62.875, Storage: 50.25, Access: 10.125, Move: 2.5},
		Full:        artifact.OPTMetric{Total: 188.625, Storage: 150.75, Access: 30.375, Move: 7.5},
	}
	writeJSONFile(t, filepath.Join(cDir4K, "opt.json"), &opt4K)

	candA := artifact.CandidateA{
		ID:                 artifact.FormatCandidateID(0.5, []float64{1.0}, 0),
		Alpha:              0.5,
		Theta:              []float64{1.0},
		MinObjectSizeBytes: 0,
		Feasible:           true,
		Train:              artifact.WindowMetrics{Total: 130.0, ColdAccessRatio: []float64{0.1}, TierFraction: []float64{0.8, 0.2}},
		Test:               artifact.WindowMetrics{Total: 65.0, ColdAccessRatio: []float64{0.1}, TierFraction: []float64{0.8, 0.2}},
	}
	sweep4K := artifact.SweepData{
		Schema:      artifact.SchemaSweepV3,
		Category:    artCat4K,
		Tiers:       []string{"STANDARD", "COLD"},
		InitialTier: "STANDARD",
		Windows:     optWin,
		ThetaGrid: artifact.ThetaGridArtifact{
			Min:       0.01,
			Max:       10.0,
			RelStep:   0.1,
			MaxPoints: 50,
			Values:    []float64{0.01, 0.1, 1.0, 10.0},
		},
		Alphas: []artifact.AlphaArtifact{
			{
				Alpha:             0.5,
				Source:            "coarse",
				Round:             0,
				NCandidates:       4,
				ThetaStarID:       candA.ID,
				BestUnconstrained: candA,
				Kept:              []artifact.CandidateA{candA},
			},
		},
		TopK: []artifact.CandidateA{candA},
	}
	writeJSONFile(t, filepath.Join(cDir4K, "sweep.json"), &sweep4K)

	chosenCand4K := artifact.CandidateB{
		ID:                 candA.ID,
		Alpha:              0.5,
		Theta:              []float64{1.0},
		MinObjectSizeBytes: 0,
		IsBaseline:         false,
		Feasible:           true,
		Train:              artifact.WindowMetrics{Total: 132.5, Storage: 100.0, Access: 30.0, Move: 2.5, ColdAccessRatio: []float64{0.1}},
		Test:               artifact.WindowMetrics{Total: 66.25, Storage: 50.0, Access: 15.0, Move: 1.25, ColdAccessRatio: []float64{0.1}},
		LayerA:             artifact.LayerAMetrics{Train: candA.Train, Test: candA.Test},
		JobsByPath:         map[string]int64{"recalc": 1},
		ByClass:            map[string]artifact.ClassWindowMetrics{},
	}
	baseCand4K := artifact.CandidateB{
		ID:                 artifact.FormatCandidateID(0.5, []float64{0.25}, 0),
		Alpha:              0.5,
		Theta:              []float64{0.25},
		MinObjectSizeBytes: 0,
		IsBaseline:         true,
		Feasible:           true,
		Train:              artifact.WindowMetrics{Total: 150.0, ColdAccessRatio: []float64{0.1}},
		Test:               artifact.WindowMetrics{Total: 75.0, ColdAccessRatio: []float64{0.1}},
		LayerA:             artifact.LayerAMetrics{Train: candA.Train, Test: candA.Test},
		JobsByPath:         map[string]int64{"recalc": 1},
		ByClass:            map[string]artifact.ClassWindowMetrics{},
	}
	full4K := artifact.FullData{
		Schema:      artifact.SchemaFullV3,
		Category:    artCat4K,
		Tiers:       []string{"STANDARD", "COLD"},
		InitialTier: "STANDARD",
		Windows:     optWin,
		Candidates:  []artifact.CandidateB{chosenCand4K, baseCand4K},
	}
	writeJSONFile(t, filepath.Join(cDir4K, "full.json"), &full4K)

	chosenID4K := chosenCand4K.ID
	spVal := 1.0
	proposal4K := artifact.ProposalData{
		Schema:       artifact.SchemaProposalV2,
		Category:     artCat4K,
		Status:       "FEASIBLE",
		ChosenID:     &chosenID4K,
		Chosen:       &chosenCand4K,
		BaselineID:   baseCand4K.ID,
		TopViolators: []artifact.ViolatorItem{},
		Pareto:       []string{chosenCand4K.ID},
		Stability:    &artifact.StabilityStats{K: 2, Spearman: &spVal},
		ChosenGap:    &artifact.ChosenGap{TrainTotal: chosenCand4K.Train.Total, TestTotal: chosenCand4K.Test.Total},
	}
	writeJSONFile(t, filepath.Join(cDir4K, "proposal.json"), &proposal4K)
	writeJSONFile(t, filepath.Join(cDir4K, "proposed_policy.json"), &propPol)

	// 2. Setup category 1GiB
	cDir1G := filepath.Join(dir, "categories", "1GiB")
	if err := os.MkdirAll(cDir1G, 0755); err != nil {
		t.Fatal(err)
	}
	artCat1G := artifact.Category{Name: "1GiB", SizeBytes: 1073741824}
	opt1G := artifact.OPTData{
		Schema:      artifact.SchemaOptV3,
		Category:    artCat1G,
		Tiers:       []string{"STANDARD", "COLD"},
		InitialTier: "STANDARD",
		Windows:     optWin,
		Train:       artifact.OPTMetric{Total: 1257.5, Storage: 1005.0, Access: 202.5, Move: 50.0},
		Test:        artifact.OPTMetric{Total: 628.75, Storage: 502.5, Access: 101.25, Move: 25.0},
		Full:        artifact.OPTMetric{Total: 1886.25, Storage: 1507.5, Access: 303.75, Move: 75.0},
	}
	writeJSONFile(t, filepath.Join(cDir1G, "opt.json"), &opt1G)

	sweep1G := sweep4K
	sweep1G.Category = artCat1G
	writeJSONFile(t, filepath.Join(cDir1G, "sweep.json"), &sweep1G)

	chosenCand1G := chosenCand4K
	chosenCand1G.Train.Total = 1325.0
	chosenCand1G.Test.Total = 662.5
	baseCand1G := baseCand4K
	baseCand1G.Train.Total = 1500.0
	baseCand1G.Test.Total = 750.0
	full1G := artifact.FullData{
		Schema:      artifact.SchemaFullV3,
		Category:    artCat1G,
		Tiers:       []string{"STANDARD", "COLD"},
		InitialTier: "STANDARD",
		Windows:     optWin,
		Candidates:  []artifact.CandidateB{chosenCand1G, baseCand1G},
	}
	writeJSONFile(t, filepath.Join(cDir1G, "full.json"), &full1G)

	chosenID1G := chosenCand1G.ID
	proposal1G := artifact.ProposalData{
		Schema:       artifact.SchemaProposalV2,
		Category:     artCat1G,
		Status:       "FEASIBLE",
		ChosenID:     &chosenID1G,
		Chosen:       &chosenCand1G,
		BaselineID:   baseCand1G.ID,
		TopViolators: []artifact.ViolatorItem{},
		Pareto:       []string{chosenCand1G.ID},
		Stability:    &artifact.StabilityStats{K: 2, Spearman: &spVal},
		ChosenGap:    &artifact.ChosenGap{TrainTotal: chosenCand1G.Train.Total, TestTotal: chosenCand1G.Test.Total},
	}
	writeJSONFile(t, filepath.Join(cDir1G, "proposal.json"), &proposal1G)
	writeJSONFile(t, filepath.Join(cDir1G, "proposed_policy.json"), &propPol)

	// Verify unmodified fixture renders report successfully before returning per FIX_v3 §9.3
	if _, err := report.GenerateMarkdownReport(dir); err != nil {
		t.Fatalf("unmodified fixture failed report generation: %v", err)
	}

	return dir
}

// TestU_RPT_01 tests report.md generation from fixture and error on missing JSON, corrupted JSON, schema mismatch per FIX_v2 §10.2.
func TestU_RPT_01(t *testing.T) {
	fixtureDir := createRunDirFixture(t, false)

	md, err := report.GenerateMarkdownReport(fixtureDir)
	if err != nil {
		t.Fatalf("GenerateMarkdownReport failed: %v", err)
	}

	// Verify exact formatted numbers appear in markdown for both categories
	for _, numStr := range []string{"125.75", "62.875", "132.5", "1257.5", "628.75", "1325"} {
		if !strings.Contains(md, numStr) {
			t.Errorf("expected markdown to contain %s", numStr)
		}
	}

	reqFiles := []string{
		"manifest.json",
		"trace_summary.json",
		"payback.json",
		filepath.Join("categories", "4KiB", "opt.json"),
		filepath.Join("categories", "4KiB", "sweep.json"),
		filepath.Join("categories", "4KiB", "full.json"),
		filepath.Join("categories", "4KiB", "proposal.json"),
		filepath.Join("categories", "4KiB", "proposed_policy.json"),
		filepath.Join("categories", "1GiB", "opt.json"),
		filepath.Join("categories", "1GiB", "sweep.json"),
		filepath.Join("categories", "1GiB", "full.json"),
		filepath.Join("categories", "1GiB", "proposal.json"),
		filepath.Join("categories", "1GiB", "proposed_policy.json"),
	}

	for _, rf := range reqFiles {
		// 1. Missing file -> error
		fdir := createRunDirFixture(t, false)
		if err := os.Remove(filepath.Join(fdir, rf)); err != nil {
			t.Fatal(err)
		}
		if _, err := report.GenerateMarkdownReport(fdir); err == nil {
			t.Errorf("expected error when %s is missing, got nil", rf)
		}

		// 2. Corrupted JSON -> error
		fdirCorrupt := createRunDirFixture(t, false)
		if err := os.WriteFile(filepath.Join(fdirCorrupt, rf), []byte("NOT_VALID_JSON{{{"), 0644); err != nil {
			t.Fatal(err)
		}
		if _, err := report.GenerateMarkdownReport(fdirCorrupt); err == nil {
			t.Errorf("expected error when %s is corrupted JSON, got nil", rf)
		}

		// 3. Schema mismatch (for JSON files that have schema)
		if rf != filepath.Join("categories", "4KiB", "proposed_policy.json") && rf != filepath.Join("categories", "1GiB", "proposed_policy.json") {
			fdirSchema := createRunDirFixture(t, false)
			b, err := os.ReadFile(filepath.Join(fdirSchema, rf))
			if err != nil {
				t.Fatal(err)
			}
			bMut := strings.Replace(string(b), `"rgw-tiering-algo/`, `"wrong-schema/`, 1)
			if err := os.WriteFile(filepath.Join(fdirSchema, rf), []byte(bMut), 0644); err != nil {
				t.Fatal(err)
			}
			if _, err := report.GenerateMarkdownReport(fdirSchema); err == nil {
				t.Errorf("expected error when %s has wrong schema, got nil", rf)
			}
		}
	}
}

// TestU_RPT_02 tests that CostExample: true produces top warning banner.
// Spec: §11.2 U-RPT-02.
func TestU_RPT_02(t *testing.T) {
	fixtureDir := createRunDirFixture(t, true)

	md, err := report.GenerateMarkdownReport(fixtureDir)
	if err != nil {
		t.Fatalf("GenerateMarkdownReport failed: %v", err)
	}

	expectedBanner := "# COST MODEL IS AN EXAMPLE — RESULTS ARE NOT A RECOMMENDATION"
	if !strings.HasPrefix(strings.TrimSpace(md), expectedBanner) {
		t.Fatalf("expected banner at the top of report.md, got:\n%s", md[:minInt(len(md), 200)])
	}

	fixtureNoBanner := createRunDirFixture(t, false)
	mdNoBanner, err := report.GenerateMarkdownReport(fixtureNoBanner)
	if err != nil {
		t.Fatalf("GenerateMarkdownReport: %v", err)
	}
	if strings.HasPrefix(strings.TrimSpace(mdNoBanner), expectedBanner) {
		t.Fatalf("expected NO banner when CostExample: false")
	}
}

// TestU_RPT_05 verifies that report generation reads strictly runDir and produces byte-identical report per FIX_v2 §10.2, FIX_v3 §9.2.
func TestU_RPT_05(t *testing.T) {
	fixtureDir := createRunDirFixture(t, false)

	// Delete real input files to prove standalone report reads strictly runDir
	inputsDir := filepath.Join(fixtureDir, "inputs")
	if err := os.RemoveAll(inputsDir); err != nil {
		t.Fatal(err)
	}

	md1, err := report.GenerateMarkdownReport(fixtureDir)
	if err != nil {
		t.Fatalf("first report generation failed: %v", err)
	}

	md2, err := report.GenerateMarkdownReport(fixtureDir)
	if err != nil {
		t.Fatalf("second report generation failed: %v", err)
	}

	if md1 != md2 {
		t.Errorf("report is not byte-identical on repeated generation")
	}

	// Verify payback table headers and content
	if !strings.Contains(md1, "| Category | Size | From→To | Move (cu) | Move per GiB | Saving per day | Payback days |") {
		t.Errorf("payback table headers missing from report.md")
	}
	if !strings.Contains(md1, "STANDARD→COLD") {
		t.Errorf("payback transition row STANDARD->COLD missing")
	}
	if !strings.Contains(md1, "4KiB") || !strings.Contains(md1, "1GiB") {
		t.Errorf("payback categories missing")
	}
}

// TestU_RPT_06 verifies that manifest has all required fields, no hardcoded Reef SHA, and embeds agentsnap per FIX_v3 §9.2.
// Spec: §11.2 U-RPT-06, §9.4, FIX_v3 §9.2.
func TestU_RPT_06(t *testing.T) {
	tmpDir := t.TempDir()

	costPath := filepath.Join(tmpDir, "cost.json")
	costData, err := os.ReadFile(filepath.Join("..", "..", "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(costPath, costData, 0644); err != nil {
		t.Fatal(err)
	}
	cm, err := cost.Load(costPath)
	if err != nil {
		t.Fatal(err)
	}

	polJSON := `{"schema":"rgw-tiering-algo/policy/v1","ewma_alpha":0.5,"tiers":[{"storage_class":"STANDARD","min_score":1},{"storage_class":"COLD","min_score":0}],"min_object_size_bytes":0,"defer_days":1,"max_eval_horizon_days":30}`
	polPath := filepath.Join(tmpDir, "policy.json")
	if err := os.WriteFile(polPath, []byte(polJSON), 0644); err != nil {
		t.Fatal(err)
	}

	tracePath := filepath.Join(tmpDir, "trace.csv.gz")
	if err := os.WriteFile(tracePath, []byte("fake_trace_data"), 0644); err != nil {
		t.Fatal(err)
	}
	metaPath := filepath.Join(tmpDir, "trace.meta.json")
	if err := os.WriteFile(metaPath, []byte("{}"), 0644); err != nil {
		t.Fatal(err)
	}

	expPath := filepath.Join(tmpDir, "exp.json")
	if err := os.WriteFile(expPath, []byte("{}"), 0644); err != nil {
		t.Fatal(err)
	}
	exp := &config.Experiment{
		Schema:          "rgw-tiering-algo/experiment/v3",
		Trace:           tracePath,
		Cost:            costPath,
		BasePolicy:      polPath,
		ResolvedTrace:   tracePath,
		ResolvedCost:    costPath,
		ResolvedBasePol: polPath,
	}

	var pol policy.Policy
	if err := json.Unmarshal([]byte(polJSON), &pol); err != nil {
		t.Fatal(err)
	}

	manifest, err := report.GenerateManifest("RUN_TEST", expPath, exp, cm, pol, metaPath)
	if err != nil {
		t.Fatalf("GenerateManifest failed: %v", err)
	}

	if manifest.Schema != artifact.SchemaManifestV3 {
		t.Errorf("schema: got %s, want %s", manifest.Schema, artifact.SchemaManifestV3)
	}
	if manifest.RunID != "RUN_TEST" {
		t.Errorf("run_id: got %s, want RUN_TEST", manifest.RunID)
	}
	if manifest.CostSource != cm.Source {
		t.Errorf("cost_source: got %s, want cm.Source", manifest.CostSource)
	}

	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	manifestStr := string(manifestBytes)

	// Must NOT contain hardcoded Ceph Reef git commit SHA
	reefSHA := "a5b0e13f9c96f3b45f596a95ad098f51ca0ccce1"
	if strings.Contains(manifestStr, reefSHA) {
		t.Errorf("manifest contains hardcoded Ceph Reef git SHA %s", reefSHA)
	}

	// agentsnap_snapshot must deep-equal AgentSnapshot decoded from agentsnap.SnapshotJSON per FIX_v3 §9.2
	var expectedSnap artifact.AgentSnapshot
	if err := json.Unmarshal(agentsnap.SnapshotJSON, &expectedSnap); err != nil {
		t.Fatalf("failed to unmarshal expected agentsnap.SnapshotJSON: %v", err)
	}
	if !reflect.DeepEqual(manifest.AgentsnapSnapshot, expectedSnap) {
		t.Errorf("agentsnap_snapshot does not deep-equal expected SnapshotJSON")
	}
	// Verify comparison sensitivity: mutated copy with one sha256 changed returns false
	mutatedSnap := expectedSnap
	mutatedFiles := make([]artifact.AgentSnapshotFile, len(expectedSnap.Files))
	copy(mutatedFiles, expectedSnap.Files)
	if len(mutatedFiles) > 0 {
		mutatedFiles[0].SHA256 = "0000000000000000000000000000000000000000000000000000000000000000"
		mutatedSnap.Files = mutatedFiles
		if reflect.DeepEqual(manifest.AgentsnapSnapshot, mutatedSnap) {
			t.Errorf("expected reflect.DeepEqual to return false for mutated snapshot")
		}
	}
}

// TestU_RPT_07 verifies fail-closed cross-checking of category artifacts in report per FIX_v2 §7.4, §10.3.
func TestU_RPT_07(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(dir string)
	}{
		{
			name: "delete_chosen_from_full",
			mutate: func(dir string) {
				fullPath := filepath.Join(dir, "categories", "4KiB", "full.json")
				var full artifact.FullData
				if err := artifact.ReadJSON(fullPath, &full, artifact.SchemaFullV3); err != nil {
					t.Fatal(err)
				}
				full.Candidates = []artifact.CandidateB{full.Candidates[1]} // only baseline
				writeJSONFile(t, fullPath, &full)
			},
		},
		{
			name: "duplicate_chosen_in_full",
			mutate: func(dir string) {
				fullPath := filepath.Join(dir, "categories", "4KiB", "full.json")
				var full artifact.FullData
				if err := artifact.ReadJSON(fullPath, &full, artifact.SchemaFullV3); err != nil {
					t.Fatal(err)
				}
				full.Candidates = append(full.Candidates, full.Candidates[0])
				writeJSONFile(t, fullPath, &full)
			},
		},
		{
			name: "modify_proposal_chosen_metric",
			mutate: func(dir string) {
				propPath := filepath.Join(dir, "categories", "4KiB", "proposal.json")
				var prop artifact.ProposalData
				if err := artifact.ReadJSON(propPath, &prop, artifact.SchemaProposalV2); err != nil {
					t.Fatal(err)
				}
				prop.Chosen.Train.Total += 999.0
				writeJSONFile(t, propPath, &prop)
			},
		},
		{
			name: "truncate_theta_in_proposed_policy",
			mutate: func(dir string) {
				polPath := filepath.Join(dir, "categories", "4KiB", "proposed_policy.json")
				b, err := os.ReadFile(polPath)
				if err != nil {
					t.Fatal(err)
				}
				var pol policy.Policy
				if err := json.Unmarshal(b, &pol); err != nil {
					t.Fatal(err)
				}
				pol.Tiers = pol.Tiers[:1] // cut to 1 tier
				data, err := json.Marshal(pol)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(polPath, data, 0644); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "add_tier_in_proposed_policy",
			mutate: func(dir string) {
				polPath := filepath.Join(dir, "categories", "4KiB", "proposed_policy.json")
				b, err := os.ReadFile(polPath)
				if err != nil {
					t.Fatal(err)
				}
				var pol policy.Policy
				if err := json.Unmarshal(b, &pol); err != nil {
					t.Fatal(err)
				}
				pol.Tiers = append(pol.Tiers, policy.Tier{StorageClass: "EXTRA_TIER", MinScore: 0.0})
				data, err := json.Marshal(pol)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(polPath, data, 0644); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "add_unknown_key_to_proposed_policy",
			mutate: func(dir string) {
				polPath := filepath.Join(dir, "categories", "4KiB", "proposed_policy.json")
				b, err := os.ReadFile(polPath)
				if err != nil {
					t.Fatal(err)
				}
				var raw map[string]any
				if err := json.Unmarshal(b, &raw); err != nil {
					t.Fatal(err)
				}
				raw["extra_unknown_key"] = "bad"
				data, err := json.Marshal(raw)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(polPath, data, 0644); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "copy_sweep_from_other_category",
			mutate: func(dir string) {
				src := filepath.Join(dir, "categories", "1GiB", "sweep.json")
				dst := filepath.Join(dir, "categories", "4KiB", "sweep.json")
				b, err := os.ReadFile(src)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(dst, b, 0644); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "copy_opt_with_different_windows",
			mutate: func(dir string) {
				optPath := filepath.Join(dir, "categories", "4KiB", "opt.json")
				var opt artifact.OPTData
				if err := artifact.ReadJSON(optPath, &opt, artifact.SchemaOptV3); err != nil {
					t.Fatal(err)
				}
				opt.Windows.TrainStart = 999
				opt.Windows.Split = 1999
				opt.Windows.End = 2999
				writeJSONFile(t, optPath, &opt)
			},
		},
		{
			name: "status_maybe",
			mutate: func(dir string) {
				propPath := filepath.Join(dir, "categories", "4KiB", "proposal.json")
				b, err := os.ReadFile(propPath)
				if err != nil {
					t.Fatal(err)
				}
				bMut := strings.Replace(string(b), `"FEASIBLE"`, `"MAYBE"`, 1)
				if err := os.WriteFile(propPath, []byte(bMut), 0644); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "no_feasible_but_full_has_feasible",
			mutate: func(dir string) {
				propPath := filepath.Join(dir, "categories", "4KiB", "proposal.json")
				var prop artifact.ProposalData
				if err := artifact.ReadJSON(propPath, &prop, artifact.SchemaProposalV2); err != nil {
					t.Fatal(err)
				}
				prop.Status = "NO_FEASIBLE_CANDIDATE"
				prop.ChosenID = nil
				prop.Chosen = nil
				prop.ChosenGap = nil
				writeJSONFile(t, propPath, &prop)
				if err := os.Remove(filepath.Join(dir, "categories", "4KiB", "proposed_policy.json")); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "proposed_policy_is_directory",
			mutate: func(dir string) {
				polPath := filepath.Join(dir, "categories", "4KiB", "proposed_policy.json")
				if err := os.Remove(polPath); err != nil {
					t.Fatal(err)
				}
				if err := os.Mkdir(polPath, 0755); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "extra_category_directory",
			mutate: func(dir string) {
				extraDir := filepath.Join(dir, "categories", "extra_category")
				if err := os.MkdirAll(extraDir, 0755); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "pareto_id_not_in_full",
			mutate: func(dir string) {
				propPath := filepath.Join(dir, "categories", "4KiB", "proposal.json")
				var prop artifact.ProposalData
				if err := artifact.ReadJSON(propPath, &prop, artifact.SchemaProposalV2); err != nil {
					t.Fatal(err)
				}
				prop.Pareto = []string{"nonexistent_candidate_id"}
				writeJSONFile(t, propPath, &prop)
			},
		},
		{
			name: "sweep_top_k_not_in_full",
			mutate: func(dir string) {
				sweepPath := filepath.Join(dir, "categories", "4KiB", "sweep.json")
				var sw artifact.SweepData
				if err := artifact.ReadJSON(sweepPath, &sw, artifact.SchemaSweepV3); err != nil {
					t.Fatal(err)
				}
				sw.TopK[0].Alpha = 0.999
				sw.TopK[0].ID = artifact.FormatCandidateID(0.999, sw.TopK[0].Theta, sw.TopK[0].MinObjectSizeBytes)
				writeJSONFile(t, sweepPath, &sw)
			},
		},
		{
			name: "top_violator_cold_ratio_wrong_length",
			mutate: func(dir string) {
				fullPath := filepath.Join(dir, "categories", "4KiB", "full.json")
				var full artifact.FullData
				if err := artifact.ReadJSON(fullPath, &full, artifact.SchemaFullV3); err != nil {
					t.Fatal(err)
				}
				for i := range full.Candidates {
					full.Candidates[i].Feasible = false
				}
				writeJSONFile(t, fullPath, &full)

				propPath := filepath.Join(dir, "categories", "4KiB", "proposal.json")
				var prop artifact.ProposalData
				if err := artifact.ReadJSON(propPath, &prop, artifact.SchemaProposalV2); err != nil {
					t.Fatal(err)
				}
				prop.Status = "NO_FEASIBLE_CANDIDATE"
				prop.ChosenID = nil
				prop.Chosen = nil
				prop.ChosenGap = nil
				prop.TopViolators = []artifact.ViolatorItem{
					{
						ID:    full.Candidates[0].ID,
						Train: artifact.WindowMetrics{ColdAccessRatio: []float64{0.1, 0.2}}, // len 2 != T-1 (1)
					},
				}
				writeJSONFile(t, propPath, &prop)
				_ = os.Remove(filepath.Join(dir, "categories", "4KiB", "proposed_policy.json"))
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := createRunDirFixture(t, false)
			tc.mutate(dir)

			outReport := filepath.Join(dir, "report.md")
			_, err := report.GenerateMarkdownReport(dir)
			if err == nil {
				t.Fatalf("case %s: expected error, got nil", tc.name)
			}
			if _, statErr := os.Stat(outReport); statErr == nil {
				t.Fatalf("case %s: report.md should not be created on error", tc.name)
			}
		})
	}
}

// TestU_RPT_08 verifies report renders out-of-range percentages, spearman as "-", k, and ties per FIX_v2 §7.6, §10.3.
func TestU_RPT_08(t *testing.T) {
	dir := createRunDirFixture(t, false)

	// In categories/4KiB/sweep.json, set out_of_range
	swPath := filepath.Join(dir, "categories", "4KiB", "sweep.json")
	var sw artifact.SweepData
	if err := artifact.ReadJSON(swPath, &sw, artifact.SchemaSweepV3); err != nil {
		t.Fatal(err)
	}
	sw.Alphas[0].OutOfRange = artifact.OutOfRangeStats{
		Records:  100,
		Zero:     10,
		BelowMin: 5,
		AboveMax: 15,
	}
	writeJSONFile(t, swPath, &sw)

	// In categories/4KiB/proposal.json, set spearman=null, train_ties_with_chosen=3
	propPath := filepath.Join(dir, "categories", "4KiB", "proposal.json")
	var prop artifact.ProposalData
	if err := artifact.ReadJSON(propPath, &prop, artifact.SchemaProposalV2); err != nil {
		t.Fatal(err)
	}
	ties := 3
	prop.Stability = &artifact.StabilityStats{K: 5, Spearman: nil}
	prop.TrainTiesWithChosen = &ties
	writeJSONFile(t, propPath, &prop)

	md, err := report.GenerateMarkdownReport(dir)
	if err != nil {
		t.Fatalf("GenerateMarkdownReport failed: %v", err)
	}

	// Verify out-of-range table has 10%, 5%, 15%
	if !strings.Contains(md, "10%") || !strings.Contains(md, "5%") || !strings.Contains(md, "15%") {
		t.Errorf("expected out-of-range table to contain 10%%, 5%%, 15%%, got:\n%s", md)
	}
	// Verify spearman is "-"
	if !strings.Contains(md, "Spearman=-") {
		t.Errorf("expected Stability Spearman=-, got:\n%s", md)
	}
	// Verify k=5
	if !strings.Contains(md, "k=5") {
		t.Errorf("expected Stability k=5, got:\n%s", md)
	}
	// Verify Train Ties With Chosen: 3
	if !strings.Contains(md, "Train Ties With Chosen**: 3") {
		t.Errorf("expected Train Ties With Chosen: 3, got:\n%s", md)
	}

	// Mutate categories/1GiB to NO_FEASIBLE_CANDIDATE with null ties, null chosen gap
	full1GPath := filepath.Join(dir, "categories", "1GiB", "full.json")
	var full1G artifact.FullData
	if err := artifact.ReadJSON(full1GPath, &full1G, artifact.SchemaFullV3); err != nil {
		t.Fatal(err)
	}
	for i := range full1G.Candidates {
		full1G.Candidates[i].Feasible = false
	}
	writeJSONFile(t, full1GPath, &full1G)

	prop1GPath := filepath.Join(dir, "categories", "1GiB", "proposal.json")
	var prop1G artifact.ProposalData
	if err := artifact.ReadJSON(prop1GPath, &prop1G, artifact.SchemaProposalV2); err != nil {
		t.Fatal(err)
	}
	prop1G.Status = "NO_FEASIBLE_CANDIDATE"
	prop1G.ChosenID = nil
	prop1G.Chosen = nil
	prop1G.ChosenGap = nil
	prop1G.TrainTiesWithChosen = nil
	prop1G.Stability = &artifact.StabilityStats{K: 2, Spearman: nil}
	writeJSONFile(t, prop1GPath, &prop1G)
	_ = os.Remove(filepath.Join(dir, "categories", "1GiB", "proposed_policy.json"))

	md, err = report.GenerateMarkdownReport(dir)
	if err != nil {
		t.Fatalf("GenerateMarkdownReport with NO_FEASIBLE_CANDIDATE: %v", err)
	}
	cat1GIdx := strings.Index(md, "## Category 1GiB")
	if cat1GIdx == -1 {
		t.Fatalf("Category 1GiB not found in report")
	}
	md1G := md[cat1GIdx:]
	if !strings.Contains(md1G, "- **Stability**: k=2, Spearman=-") {
		t.Errorf("expected NO_FEASIBLE Category 1GiB to have Stability: k=2, Spearman=-")
	}
	if !strings.Contains(md1G, "- **Train Ties With Chosen**: -") {
		t.Errorf("expected NO_FEASIBLE Category 1GiB to have Train Ties: -")
	}
	if !strings.Contains(md1G, "- **Chosen Gap**: -") {
		t.Errorf("expected NO_FEASIBLE Category 1GiB to have Chosen Gap: -")
	}
}

// TestU_RPT_09 verifies report renders alpha summary, layer B versus layer A, Pareto and proposal fields per FIX_v3 §9.1.
// Spec: §9.1 U-RPT-09.
func TestU_RPT_09(t *testing.T) {
	dir := createRunDirFixture(t, false)

	// In categories/4KiB:
	// 1. In sweep.json, create 2 alphas:
	//    alpha 0.5: kept has feasible candidate
	//    alpha 0.8: kept has NO feasible candidate
	swPath := filepath.Join(dir, "categories", "4KiB", "sweep.json")
	var sw artifact.SweepData
	if err := artifact.ReadJSON(swPath, &sw, artifact.SchemaSweepV3); err != nil {
		t.Fatal(err)
	}
	rA1 := 0.91
	rA2 := 0.92
	candA1 := sw.Alphas[0].Kept[0]
	candA1.Train.RatioToOpt = &rA1
	candA1.Test.RatioToOpt = &rA2
	sw.Alphas[0].Kept[0] = candA1
	sw.Alphas[0].BestUnconstrained = candA1
	sw.Alphas[0].Counts = artifact.SweepCounts{
		RecordsTrain: 11, RecordsTest: 12, PairsTrain: 13, PairsTest: 14,
	}

	candA2 := candA1
	candA2.Alpha = 0.8
	candA2.ID = artifact.FormatCandidateID(0.8, candA2.Theta, 0)
	candA2.Feasible = false
	candA2.Train.Total = 145.0
	rA3 := 1.15
	candA2.Train.RatioToOpt = &rA3
	alpha2 := artifact.AlphaArtifact{
		Alpha:             0.8,
		Source:            "coarse",
		Round:             0,
		NCandidates:       4,
		ThetaStarID:       candA2.ID,
		BestUnconstrained: candA2,
		Kept:              []artifact.CandidateA{candA2},
		Counts: artifact.SweepCounts{
			RecordsTrain: 21, RecordsTest: 22, PairsTrain: 23, PairsTest: 24,
		},
	}
	sw.Alphas = append(sw.Alphas, alpha2)
	writeJSONFile(t, swPath, &sw)

	// 2. In full.json:
	//    candidate 0 (chosen): transitions null, distinct layer_a ratio
	//    candidate 1 (baseline): transitions non-null
	fullPath := filepath.Join(dir, "categories", "4KiB", "full.json")
	var full artifact.FullData
	if err := artifact.ReadJSON(fullPath, &full, artifact.SchemaFullV3); err != nil {
		t.Fatal(err)
	}
	full.Candidates[0].Train.Transitions = nil
	full.Candidates[0].Test.Transitions = nil
	full.Candidates[0].Train.EvalJobs = 5
	full.Candidates[0].Test.EvalJobs = 6
	full.Candidates[0].DeltaTotalTrain = 2.5
	full.Candidates[0].DeltaTotalTest = 1.25
	rLayerTrain := 0.888
	rLayerTest := 0.889
	full.Candidates[0].LayerA.Train.RatioToOpt = &rLayerTrain
	full.Candidates[0].LayerA.Test.RatioToOpt = &rLayerTest

	full.Candidates[1].Train.Transitions = map[string]int64{"COLD": 7}
	full.Candidates[1].Test.Transitions = map[string]int64{"COLD": 8}
	full.Candidates[1].Train.EvalJobs = 9
	full.Candidates[1].Test.EvalJobs = 10
	full.Candidates[1].DeltaTotalTrain = 4.0
	full.Candidates[1].DeltaTotalTest = 2.0
	rLayerTrainBase := 0.991
	rLayerTestBase := 0.992
	full.Candidates[1].LayerA.Train.RatioToOpt = &rLayerTrainBase
	full.Candidates[1].LayerA.Test.RatioToOpt = &rLayerTestBase
	writeJSONFile(t, fullPath, &full)

	// 3. In proposal.json:
	propPath := filepath.Join(dir, "categories", "4KiB", "proposal.json")
	var prop artifact.ProposalData
	if err := artifact.ReadJSON(propPath, &prop, artifact.SchemaProposalV2); err != nil {
		t.Fatal(err)
	}
	prop.Chosen = &full.Candidates[0]
	prop.Pareto = []string{full.Candidates[0].ID, full.Candidates[1].ID}
	writeJSONFile(t, propPath, &prop)

	// 4. Mutate category 1GiB to NO_FEASIBLE_CANDIDATE:
	full1GPath := filepath.Join(dir, "categories", "1GiB", "full.json")
	var full1G artifact.FullData
	if err := artifact.ReadJSON(full1GPath, &full1G, artifact.SchemaFullV3); err != nil {
		t.Fatal(err)
	}
	for i := range full1G.Candidates {
		full1G.Candidates[i].Feasible = false
	}
	writeJSONFile(t, full1GPath, &full1G)

	prop1GPath := filepath.Join(dir, "categories", "1GiB", "proposal.json")
	var prop1G artifact.ProposalData
	if err := artifact.ReadJSON(prop1GPath, &prop1G, artifact.SchemaProposalV2); err != nil {
		t.Fatal(err)
	}
	prop1G.Status = "NO_FEASIBLE_CANDIDATE"
	prop1G.ChosenID = nil
	prop1G.Chosen = nil
	prop1G.ChosenGap = nil
	prop1G.TrainTiesWithChosen = nil
	prop1G.Stability = &artifact.StabilityStats{K: 2, Spearman: nil}
	writeJSONFile(t, prop1GPath, &prop1G)
	_ = os.Remove(filepath.Join(dir, "categories", "1GiB", "proposed_policy.json"))

	md, err := report.GenerateMarkdownReport(dir)
	if err != nil {
		t.Fatalf("GenerateMarkdownReport: %v", err)
	}

	// Assert VCS Modified line
	if !strings.Contains(md, "- **VCS Modified**: `true`") {
		t.Errorf("expected '- **VCS Modified**: `true`', got:\n%s", md)
	}

	// Expected Alpha Summary row 1 (feasible candidate exists)
	expectedAlphaRow1 := fmt.Sprintf("| 0.5 | coarse | 0 | 4 | 11 | 12 | 13 | 14 | 130 | 0.91 | 130 | `%s` | 65 | 0.92 |", candA1.ID)
	if !strings.Contains(md, expectedAlphaRow1) {
		t.Errorf("expected Alpha Summary row 1:\n%s\nnot found in report", expectedAlphaRow1)
	}

	// Expected Alpha Summary row 2 (NO feasible candidate in kept -> '-' for best feasible)
	expectedAlphaRow2 := fmt.Sprintf("| 0.8 | coarse | 0 | 4 | 21 | 22 | 23 | 24 | - | - | 145 | `%s` | 65 | 0.92 |", candA2.ID)
	if !strings.Contains(md, expectedAlphaRow2) {
		t.Errorf("expected Alpha Summary row 2:\n%s\nnot found in report", expectedAlphaRow2)
	}

	// Expected Layer B vs Layer A row for candidate 0 (transitions null, Layer A ratio train/test)
	expectedLayerBRow := fmt.Sprintf("| `%s` | 0 | - | - | 5 | 6 | 2.5 | 1.25 | 0.888 | 0.889 |", full.Candidates[0].ID)
	if !strings.Contains(md, expectedLayerBRow) {
		t.Errorf("expected Layer B vs Layer A row:\n%s\nnot found in report", expectedLayerBRow)
	}

	// Expected Pareto line
	expectedPareto := fmt.Sprintf("- **Pareto**: `%s`, `%s`", full.Candidates[0].ID, full.Candidates[1].ID)
	if !strings.Contains(md, expectedPareto) {
		t.Errorf("expected Pareto line:\n%s\nnot found in report", expectedPareto)
	}

	// Under Category 1GiB: Stability, Train Ties: -, Chosen Gap: -
	cat1GIdx := strings.Index(md, "## Category 1GiB")
	if cat1GIdx == -1 {
		t.Fatalf("Category 1GiB not found in report")
	}
	md1G := md[cat1GIdx:]
	if !strings.Contains(md1G, "- **Stability**: k=2, Spearman=-") {
		t.Errorf("expected NO_FEASIBLE Category 1GiB to contain '- **Stability**: k=2, Spearman=-'")
	}
	if !strings.Contains(md1G, "- **Train Ties With Chosen**: -") {
		t.Errorf("expected NO_FEASIBLE Category 1GiB to contain '- **Train Ties With Chosen**: -'")
	}
	if !strings.Contains(md1G, "- **Chosen Gap**: -") {
		t.Errorf("expected NO_FEASIBLE Category 1GiB to contain '- **Chosen Gap**: -'")
	}

	// Test error when theta_star_id is not in kept
	sw.Alphas[0].ThetaStarID = "not_in_kept_id"
	writeJSONFile(t, swPath, &sw)
	outReport := filepath.Join(dir, "report.md")
	_, badErr := report.GenerateMarkdownReport(dir)
	if badErr == nil || !strings.Contains(badErr.Error(), `theta_star_id "not_in_kept_id" not in kept`) {
		t.Fatalf("expected error containing 'theta_star_id \"not_in_kept_id\" not in kept', got: %v", badErr)
	}
	if _, statErr := os.Stat(outReport); statErr == nil {
		t.Fatalf("report.md should not be created on error")
	}
}

// TestU_PROP_03 verifies stability calculation with tied rankings and small candidate sets per FIX_v2 §7.6, §10.3.
func TestU_PROP_03(t *testing.T) {
	basePol := defaultTestPolicy()

	// 10 candidates with identical train.total = 100.0
	candidates := make([]artifact.CandidateB, 10)
	for i := 0; i < 10; i++ {
		candID := fmt.Sprintf("cand_%d", i)
		candidates[i] = artifact.CandidateB{
			ID:                 candID,
			Alpha:              0.5,
			Theta:              []float64{0.5},
			MinObjectSizeBytes: 0,
			IsBaseline:         (i == 0),
			Feasible:           true,
			Train: artifact.WindowMetrics{
				Total:           100.0, // identical train.total
				ColdAccessRatio: []float64{0.01},
			},
			Test: artifact.WindowMetrics{
				Total:           50.0 + float64(i),
				ColdAccessRatio: []float64{0.01},
			},
			LayerA: artifact.LayerAMetrics{
				Train: artifact.WindowMetrics{Total: 100.0, ColdAccessRatio: []float64{0.01}, TierFraction: []float64{0.5, 0.5}},
				Test:  artifact.WindowMetrics{Total: 50.0 + float64(i), ColdAccessRatio: []float64{0.01}, TierFraction: []float64{0.5, 0.5}},
			},
			JobsByPath: map[string]int64{"recalc": 1},
			ByClass:    map[string]artifact.ClassWindowMetrics{},
		}
	}

	fullData := artifact.FullData{
		Schema:      artifact.SchemaFullV3,
		Category:    artifact.Category{Name: "4KiB", SizeBytes: 4096},
		Tiers:       []string{"STANDARD", "COLD"},
		InitialTier: "STANDARD",
		Candidates:  candidates,
	}

	prop, _, err := report.Propose(nil, &fullData, basePol)
	if err != nil {
		t.Fatalf("Propose: %v", err)
	}

	if prop.Stability == nil {
		t.Fatal("expected non-nil Stability")
	}
	if prop.Stability.K != 10 {
		t.Errorf("expected Stability.K = 10, got %d", prop.Stability.K)
	}
	if prop.Stability.Spearman != nil {
		t.Errorf("expected Stability.Spearman = nil, got %v", *prop.Stability.Spearman)
	}
	if prop.TrainTiesWithChosen == nil || *prop.TrainTiesWithChosen != 9 {
		t.Errorf("expected TrainTiesWithChosen = 9, got %v", prop.TrainTiesWithChosen)
	}

	// k < 2 (1 candidate)
	fullData1 := artifact.FullData{
		Schema:      artifact.SchemaFullV3,
		Category:    artifact.Category{Name: "4KiB", SizeBytes: 4096},
		Tiers:       []string{"STANDARD", "COLD"},
		InitialTier: "STANDARD",
		Candidates:  candidates[:1],
	}

	prop1, _, err := report.Propose(nil, &fullData1, basePol)
	if err != nil {
		t.Fatalf("Propose: %v", err)
	}
	if prop1.Stability == nil || prop1.Stability.K != 1 {
		t.Errorf("expected Stability.K = 1, got %+v", prop1.Stability)
	}
	if prop1.Stability.Spearman != nil {
		t.Errorf("expected Stability.Spearman = nil when k < 2, got %v", *prop1.Stability.Spearman)
	}
}

// TestU_SUM_01 verifies trace summary manual metrics calculation and invariant verification per FIX_v2 §7.3, §10.3.
func TestU_SUM_01(t *testing.T) {
	// 5 objects, 2 classes, warmup 1, split 2, end 4
	windows := config.Windows{Start: 0, TrainStart: 1, Split: 2, End: 4}

	objs := []*aggregate.Object{
		{
			ID: "obj0", Class: "decay", CreateDay: 0, EndDay: 4, Size: 4096,
			Accesses: []aggregate.DayCount{{Day: 0, Count: 2}, {Day: 1, Count: 1}},
		},
		{
			ID: "obj1", Class: "decay", CreateDay: 0, EndDay: 4, Size: 4096,
			Accesses: []aggregate.DayCount{{Day: 0, Count: 1}}, // put-only
		},
		{
			ID: "obj2", Class: "decay", CreateDay: 0, EndDay: 4, Size: 4096,
			Accesses: []aggregate.DayCount{{Day: 0, Count: 3}, {Day: 1, Count: 2}, {Day: 2, Count: 1}},
		},
		{
			ID: "obj3", Class: "steady", CreateDay: 0, EndDay: 4, Size: 4096,
			Accesses: []aggregate.DayCount{{Day: 0, Count: 1}, {Day: 1, Count: 1}, {Day: 2, Count: 1}, {Day: 3, Count: 1}},
		},
		{
			ID: "obj4", Class: "steady", CreateDay: 0, EndDay: 4, Size: 4096,
			Accesses: []aggregate.DayCount{{Day: 0, Count: 2}, {Day: 3, Count: 3}},
		},
	}

	ds := &aggregate.Dataset{
		Objects: objs,
		Config:  aggregate.Config{StartDay: 0, NDays: 4},
	}

	ts, err := report.GenerateTraceSummary(ds, windows)
	if err != nil {
		t.Fatalf("GenerateTraceSummary: %v", err)
	}

	if ts.NObjects != 5 {
		t.Errorf("n_objects: got %d, want 5", ts.NObjects)
	}
	if ts.NDays != 4 {
		t.Errorf("n_days: got %d, want 4", ts.NDays)
	}
	if ts.TotalAccesses != 19 {
		t.Errorf("total_accesses: got %d, want 19", ts.TotalAccesses)
	}
	if ts.AccessesByWindow.Warmup != 9 || ts.AccessesByWindow.Train != 4 || ts.AccessesByWindow.Test != 6 {
		t.Errorf("accesses_by_window: got %+v, want {9, 4, 6}", ts.AccessesByWindow)
	}
	if ts.ClassCounts["decay"] != 3 || ts.ClassCounts["steady"] != 2 {
		t.Errorf("class_counts: got %+v, want {decay: 3, steady: 2}", ts.ClassCounts)
	}
	if ts.AccessesByClass["decay"] != 10 || ts.AccessesByClass["steady"] != 9 {
		t.Errorf("accesses_by_class: got %+v, want {decay: 10, steady: 9}", ts.AccessesByClass)
	}
	if ts.PutOnlyObjects != 1 {
		t.Errorf("put_only_objects: got %d, want 1", ts.PutOnlyObjects)
	}
	if ts.MaxDailyCount != 3 {
		t.Errorf("max_daily_count: got %d, want 3", ts.MaxDailyCount)
	}

	if err := ts.Validate(); err != nil {
		t.Fatalf("ts.Validate: %v", err)
	}

	// Invariant violation: modify class_counts
	tsBad := *ts
	tsBad.ClassCounts = map[string]int64{"decay": 4, "steady": 2}
	if err := tsBad.Validate(); err == nil {
		t.Fatal("expected error on class_counts invariant violation, got nil")
	}
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// TestU_PROP_04 verifies proposal and report treat non-ENOENT stat errors as failures per FIX_v3 §9.1.
// Spec: §9.1 U-PROP-04.
func TestU_PROP_04(t *testing.T) {
	tmpDir := t.TempDir()
	probeLink := filepath.Join(tmpDir, "probe_symlink")
	if err := os.Symlink(probeLink, probeLink); err != nil {
		t.Skipf("skipping TestU_PROP_04: filesystem cannot create self-referential symlink: %v", err)
	}
	_ = os.Remove(probeLink)

	// (a) full valid, all candidates feasible = false; in out dir create proposed_policy.json self-referential symlink
	outDir := filepath.Join(tmpDir, "out_a")
	if err := os.MkdirAll(outDir, 0755); err != nil {
		t.Fatal(err)
	}
	polLink := filepath.Join(outDir, "proposed_policy.json")
	if err := os.Symlink(polLink, polLink); err != nil {
		t.Fatal(err)
	}

	cand := artifact.CandidateB{
		ID:                 artifact.FormatCandidateID(0.5, []float64{1.0}, 0),
		Alpha:              0.5,
		Theta:              []float64{1.0},
		MinObjectSizeBytes: 0,
		IsBaseline:         true,
		Feasible:           false,
		Violation:          5.0,
		Train:              artifact.WindowMetrics{Total: 100.0, ColdAccessRatio: []float64{0.1}},
		Test:               artifact.WindowMetrics{Total: 50.0, ColdAccessRatio: []float64{0.1}},
		LayerA: artifact.LayerAMetrics{
			Train: artifact.WindowMetrics{Total: 100.0, ColdAccessRatio: []float64{0.1}, TierFraction: []float64{0.8, 0.2}},
			Test:  artifact.WindowMetrics{Total: 50.0, ColdAccessRatio: []float64{0.1}, TierFraction: []float64{0.8, 0.2}},
		},
		JobsByPath: map[string]int64{"recalc": 1},
		ByClass:    map[string]artifact.ClassWindowMetrics{},
	}
	full := artifact.FullData{
		Schema:      artifact.SchemaFullV3,
		Category:    artifact.Category{Name: "4KiB", SizeBytes: 4096},
		Tiers:       []string{"STANDARD", "COLD"},
		InitialTier: "STANDARD",
		Candidates:  []artifact.CandidateB{cand},
	}
	basePol := policy.Policy{
		EWMAAlpha: 0.5,
		Tiers: []policy.Tier{
			{StorageClass: "STANDARD", MinScore: 1.0},
			{StorageClass: "COLD", MinScore: 0.0},
		},
		MinObjectSizeBytes: 0,
		DeferDays:          1,
		MaxEvalHorizonDays: 30,
	}
	prop, propPol, err := report.Propose(nil, &full, basePol)
	if err != nil {
		t.Fatalf("Propose failed: %v", err)
	}
	if prop.Status != "NO_FEASIBLE_CANDIDATE" {
		t.Fatalf("expected NO_FEASIBLE_CANDIDATE, got %s", prop.Status)
	}
	err = report.WriteProposal(outDir, prop, propPol)
	if err == nil || !strings.Contains(err.Error(), "stat proposed_policy.json") {
		t.Fatalf("expected error containing 'stat proposed_policy.json', got: %v", err)
	}
	if _, statErr := os.Lstat(filepath.Join(outDir, "proposal.json")); statErr == nil {
		t.Fatalf("proposal.json should not exist in outDir on stat failure")
	}

	// (b) Fixture run dir has category NO_FEASIBLE_CANDIDATE and proposed_policy.json is self-referential symlink; call report
	fixtureDir := createRunDirFixture(t, false)
	cDir4K := filepath.Join(fixtureDir, "categories", "4KiB")
	propPath := filepath.Join(cDir4K, "proposal.json")
	var propData artifact.ProposalData
	if err := artifact.ReadJSON(propPath, &propData, artifact.SchemaProposalV2); err != nil {
		t.Fatal(err)
	}
	propData.Status = "NO_FEASIBLE_CANDIDATE"
	propData.ChosenID = nil
	propData.Chosen = nil
	propData.ChosenGap = nil
	writeJSONFile(t, propPath, &propData)

	fullPath := filepath.Join(cDir4K, "full.json")
	var fullData artifact.FullData
	if err := artifact.ReadJSON(fullPath, &fullData, artifact.SchemaFullV3); err != nil {
		t.Fatal(err)
	}
	for i := range fullData.Candidates {
		fullData.Candidates[i].Feasible = false
	}
	writeJSONFile(t, fullPath, &fullData)

	polPath4K := filepath.Join(cDir4K, "proposed_policy.json")
	if err := os.Remove(polPath4K); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(polPath4K, polPath4K); err != nil {
		t.Fatal(err)
	}

	outReport := filepath.Join(fixtureDir, "report.md")
	_, repErr := report.GenerateMarkdownReport(fixtureDir)
	if repErr == nil {
		t.Fatalf("expected report error for self-referential proposed_policy.json symlink, got nil")
	}
	if _, statErr := os.Stat(outReport); statErr == nil {
		t.Fatalf("report.md should not be created on error")
	}
}

// TestU_PROP_05 verifies that propose breaks train-cost ties toward smaller alpha and theta.
func TestU_PROP_05(t *testing.T) {
	basePol := defaultTestPolicy()

	makeCand := func(alpha float64, theta []float64, trainCost float64, isBaseline bool) artifact.CandidateB {
		id := artifact.FormatCandidateID(alpha, theta, 0)
		return artifact.CandidateB{
			ID:                 id,
			Alpha:              alpha,
			Theta:              theta,
			MinObjectSizeBytes: 0,
			Feasible:           true,
			Violation:          0.0,
			IsBaseline:         isBaseline,
			Train: artifact.WindowMetrics{
				Total:           trainCost,
				ColdAccessRatio: []float64{0.01, 0.01},
			},
			Test: artifact.WindowMetrics{
				Total:           trainCost + 10.0,
				ColdAccessRatio: []float64{0.01, 0.01},
			},
			LayerA: artifact.LayerAMetrics{
				Train: artifact.WindowMetrics{
					Total:           trainCost,
					ColdAccessRatio: []float64{0.01, 0.01},
					TierFraction:    []float64{0.6, 0.3, 0.1},
				},
				Test: artifact.WindowMetrics{
					Total:           trainCost + 10.0,
					ColdAccessRatio: []float64{0.01, 0.01},
					TierFraction:    []float64{0.6, 0.3, 0.1},
				},
			},
			JobsByPath: map[string]int64{"recalc": 1},
			ByClass:    map[string]artifact.ClassWindowMetrics{},
		}
	}

	c1 := makeCand(0.2, []float64{0.3, 0.1}, 50.0, false)
	c2 := makeCand(0.2, []float64{0.3, 0.05}, 50.0, false)
	c3 := makeCand(0.4, []float64{0.1, 0.01}, 50.0, false)
	baseCand := makeCand(basePol.EWMAAlpha, []float64{basePol.Tiers[0].MinScore, basePol.Tiers[1].MinScore}, 60.0, true)

	fullData := artifact.FullData{
		Schema:      artifact.SchemaFullV3,
		Category:    artifact.Category{Name: "4KiB", SizeBytes: 4096},
		Tiers:       []string{"STANDARD", "COLD", "GLACIER"},
		InitialTier: "STANDARD",
		Windows: artifact.OPTWindows{
			TrainStart: 0,
			Split:      50,
			End:        100,
		},
		Candidates: []artifact.CandidateB{c1, c2, c3, baseCand},
	}

	if err := fullData.Validate(); err != nil {
		t.Fatalf("fullData.Validate: %v", err)
	}

	prop, _, err := report.Propose(nil, &fullData, basePol)
	if err != nil {
		t.Fatalf("Propose: %v", err)
	}

	if prop.Status != "FEASIBLE" {
		t.Fatalf("expected status FEASIBLE, got %s", prop.Status)
	}
	if prop.ChosenID == nil || *prop.ChosenID != c2.ID {
		t.Fatalf("expected chosen_id %s, got %v", c2.ID, prop.ChosenID)
	}
	if prop.TrainTiesWithChosen == nil || *prop.TrainTiesWithChosen != 2 {
		t.Fatalf("expected train_ties_with_chosen 2, got %v", prop.TrainTiesWithChosen)
	}
}

// TestU_RPT_10 tests recency baseline rendering in report per PLAN_v1 §3.4, §3.5 and FIX_v1 §2.3:
// (a) no recency.json -> report does not contain "## 4a."
// (b) valid recency.json for all categories -> verifies section 4a heading, intro, baseline and row-by-row table values
// (c) missing recency.json in one category -> error
// (d) idle_days mismatch between categories -> error
func TestU_RPT_10(t *testing.T) {
	// (a) unmodified fixture has no recency.json -> no "## 4a."
	dir := createRunDirFixture(t, false)
	md, err := report.GenerateMarkdownReport(dir)
	if err != nil {
		t.Fatalf("GenerateMarkdownReport failed: %v", err)
	}
	if strings.Contains(md, "## 4a.") {
		t.Fatalf("expected report not to contain '## 4a.' when recency.json absent")
	}

	var opt4K, opt1G artifact.OPTData
	if err := artifact.ReadJSON(filepath.Join(dir, "categories", "4KiB", "opt.json"), &opt4K, artifact.SchemaOptV3); err != nil {
		t.Fatalf("read opt4K: %v", err)
	}
	if err := artifact.ReadJSON(filepath.Join(dir, "categories", "1GiB", "opt.json"), &opt1G, artifact.SchemaOptV3); err != nil {
		t.Fatalf("read opt1G: %v", err)
	}
	optWin := opt4K.Windows
	r4kTrain := 100.0 / 125.75
	r4kTest := 50.0 / 62.875
	rec4K := artifact.RecencyData{
		Schema: artifact.SchemaRecencyV1,
		Category: artifact.Category{
			Name:      "4KiB",
			SizeBytes: 4096,
		},
		Tiers:              []string{"STANDARD", "COLD"},
		InitialTier:        "STANDARD",
		Windows:            optWin,
		IdleDays:           []int64{30},
		MinObjectSizeBytes: 131072,
		Feasible:           true,
		Violation:          0,
		FeasibleTest:       true,
		Train: artifact.WindowMetrics{
			Total:           100.0,
			RatioToOpt:      &r4kTrain,
			ColdAccessRatio: []float64{0.05},
			Transitions:     map[string]int64{"STANDARD->COLD": 3},
		},
		Test: artifact.WindowMetrics{
			Total:           50.0,
			RatioToOpt:      &r4kTest,
			ColdAccessRatio: []float64{0.02},
			Transitions:     map[string]int64{"STANDARD->COLD": 1},
		},
		Transitions:       map[string]int64{"STANDARD->COLD": 4},
		FinalTierFraction: []float64{0.8, 0.2},
		ByClass:           map[string]artifact.ClassWindowMetrics{},
	}
	if err := rec4K.Validate(); err != nil {
		t.Fatalf("rec4K.Validate: %v", err)
	}

	r1gTrain := 1000.0 / 1257.5
	r1gTest := 500.0 / 628.75
	rec1G := rec4K
	rec1G.Category = artifact.Category{Name: "1GiB", SizeBytes: 1073741824}
	rec1G.Train.Total = 1000.0
	rec1G.Train.RatioToOpt = &r1gTrain
	rec1G.Test.Total = 500.0
	rec1G.Test.RatioToOpt = &r1gTest

	// (c) only 4KiB has recency.json (partial) -> error
	writeJSONFile(t, filepath.Join(dir, "categories", "4KiB", "recency.json"), &rec4K)
	if _, err := report.GenerateMarkdownReport(dir); err == nil {
		t.Fatalf("expected error when only 1 of 2 categories has recency.json, got nil")
	}

	// (b) both categories have recency.json -> success, contains "## 4a.", test/train tables, all categories
	writeJSONFile(t, filepath.Join(dir, "categories", "1GiB", "recency.json"), &rec1G)
	mdRec, err := report.GenerateMarkdownReport(dir)
	if err != nil {
		t.Fatalf("GenerateMarkdownReport with recency failed: %v", err)
	}

	heading := "## 4a. EWMA vs Recency Baseline (AWS Intelligent-Tiering)"
	sec4aStart := strings.Index(mdRec, heading)
	if sec4aStart < 0 {
		t.Fatalf("expected report to contain heading %q", heading)
	}
	nextSecRel := strings.Index(mdRec[sec4aStart:], "\n## Category ")
	if nextSecRel < 0 {
		t.Fatalf("expected next '\\n## Category ' heading after section 4a")
	}
	sec4a := mdRec[sec4aStart : sec4aStart+nextSecRel]

	const intro = "Recency moves an object to tier j once it has not been accessed for `idle_days[j-1]` consecutive days and returns it to the first tier the day after any access; objects smaller than `min_object_size_bytes` never move. Move costs come from the cost model; the Intelligent-Tiering monitoring fee and its free tier moves are not modelled. The Archive Access and Deep Archive Access tiers, which do not give instant access, are not simulated, and the simulator simplifications in README §7 apply to both policies. EWMA is the candidate chosen on the train window (`proposal.json`); its test numbers are out-of-sample, while recency has no fitted parameters."
	if !strings.Contains(sec4a, "\n"+intro+"\n") {
		t.Fatalf("expected section 4a to contain intact intro line %q", intro)
	}

	const expectedBaseline = "Recency baseline: `idle_days` = [30], `min_object_size_bytes` = 131072."
	if !strings.Contains(sec4a, expectedBaseline) {
		t.Fatalf("expected section 4a to contain baseline line %q", expectedBaseline)
	}

	if strings.Count(sec4a, "#### Test window") != 1 {
		t.Fatalf("expected exactly one '#### Test window' in section 4a")
	}
	if strings.Count(sec4a, "#### Train window") != 1 {
		t.Fatalf("expected exactly one '#### Train window' in section 4a")
	}
	testPos := strings.Index(sec4a, "#### Test window")
	trainPos := strings.Index(sec4a, "#### Train window")
	if testPos >= trainPos {
		t.Fatalf("expected Test window to appear before Train window")
	}
	testRegion := sec4a[testPos:trainPos]
	trainRegion := sec4a[trainPos:]

	const expectedHeader = "| Category | OPT | EWMA | Recency | Recency / EWMA | EWMA ratio to OPT | Recency ratio to OPT | EWMA moves | Recency moves | EWMA feasible | Recency feasible | Recency cold ratio |"
	const expectedSep = "|---|---|---|---|---|---|---|---|---|---|---|---|"

	parseTableLines := func(regionName, regionText string) []string {
		var nonBlank []string
		for _, rawLine := range strings.Split(regionText, "\n") {
			trimmed := strings.TrimSpace(rawLine)
			if trimmed != "" {
				nonBlank = append(nonBlank, trimmed)
			}
		}
		if len(nonBlank) != 5 {
			t.Fatalf("%s region expected exactly 5 non-blank lines (title, header, sep, 2 data rows), got %d: %v", regionName, len(nonBlank), nonBlank)
		}
		expectedTitle := "#### " + regionName + " window"
		if nonBlank[0] != expectedTitle {
			t.Fatalf("%s title mismatch: got %q, want %q", regionName, nonBlank[0], expectedTitle)
		}
		if nonBlank[1] != expectedHeader {
			t.Fatalf("%s table header mismatch: got %q, want %q", regionName, nonBlank[1], expectedHeader)
		}
		if nonBlank[2] != expectedSep {
			t.Fatalf("%s table separator mismatch: got %q, want %q", regionName, nonBlank[2], expectedSep)
		}
		return nonBlank[3:]
	}

	splitCells := func(line string) []string {
		trimmed := strings.TrimSpace(line)
		if !strings.HasPrefix(trimmed, "|") || !strings.HasSuffix(trimmed, "|") {
			t.Fatalf("expected line to start and end with '|', got %q", line)
		}
		inner := trimmed[1 : len(trimmed)-1]
		parts := strings.Split(inner, "|")
		if len(parts) != 12 {
			t.Fatalf("expected 12 cells, got %d in %q", len(parts), line)
		}
		cells := make([]string, len(parts))
		for i, p := range parts {
			cells[i] = strings.TrimSpace(p)
		}
		return cells
	}

	type expectedRow struct {
		category     string
		opt          string
		recency      string
		ratioToOpt   string
		recencyMoves string
		feasible     string
	}

	checkRegionRows := func(regionName string, dataLines []string, expected [2]expectedRow) {
		for i, want := range expected {
			cells := splitCells(dataLines[i])
			if cells[0] != want.category {
				t.Fatalf("%s row %d category: got %q, want %q", regionName, i, cells[0], want.category)
			}
			if cells[1] != want.opt {
				t.Fatalf("%s row %d OPT: got %q, want %q", regionName, i, cells[1], want.opt)
			}
			if cells[3] != want.recency {
				t.Fatalf("%s row %d Recency: got %q, want %q", regionName, i, cells[3], want.recency)
			}
			if cells[6] != want.ratioToOpt {
				t.Fatalf("%s row %d Recency ratio to OPT: got %q, want %q", regionName, i, cells[6], want.ratioToOpt)
			}
			if cells[8] != want.recencyMoves {
				t.Fatalf("%s row %d Recency moves: got %q, want %q", regionName, i, cells[8], want.recencyMoves)
			}
			if cells[10] != want.feasible {
				t.Fatalf("%s row %d Recency feasible: got %q, want %q", regionName, i, cells[10], want.feasible)
			}
		}
	}

	testDataLines := parseTableLines("Test", testRegion)
	checkRegionRows("Test", testDataLines, [2]expectedRow{
		{
			category:     "4KiB",
			opt:          fmt.Sprintf("%.6g", opt4K.Test.Total),
			recency:      "50",
			ratioToOpt:   fmt.Sprintf("%.6g", rec4K.Test.Total/opt4K.Test.Total),
			recencyMoves: "1",
			feasible:     "true",
		},
		{
			category:     "1GiB",
			opt:          fmt.Sprintf("%.6g", opt1G.Test.Total),
			recency:      "500",
			ratioToOpt:   fmt.Sprintf("%.6g", rec1G.Test.Total/opt1G.Test.Total),
			recencyMoves: "1",
			feasible:     "true",
		},
	})

	trainDataLines := parseTableLines("Train", trainRegion)
	checkRegionRows("Train", trainDataLines, [2]expectedRow{
		{
			category:     "4KiB",
			opt:          fmt.Sprintf("%.6g", opt4K.Train.Total),
			recency:      "100",
			ratioToOpt:   fmt.Sprintf("%.6g", rec4K.Train.Total/opt4K.Train.Total),
			recencyMoves: "3",
			feasible:     "true",
		},
		{
			category:     "1GiB",
			opt:          fmt.Sprintf("%.6g", opt1G.Train.Total),
			recency:      "1000",
			ratioToOpt:   fmt.Sprintf("%.6g", rec1G.Train.Total/opt1G.Train.Total),
			recencyMoves: "3",
			feasible:     "true",
		},
	})

	// (d) idle_days mismatch between categories -> error
	rec1GDiff := rec1G
	rec1GDiff.IdleDays = []int64{60}
	writeJSONFile(t, filepath.Join(dir, "categories", "1GiB", "recency.json"), &rec1GDiff)
	if _, err := report.GenerateMarkdownReport(dir); err == nil {
		t.Fatalf("expected error when idle_days mismatch between categories, got nil")
	}
}
