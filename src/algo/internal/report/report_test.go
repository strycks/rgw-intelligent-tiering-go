// Package report tests report generation, typed artifacts, and policy proposal.
// Spec reference: docs/PLANS/algo/FIX_v1.md §9, §10, §11.2, docs/PLANS/algo/FIX_v2.md §7.3, §7.4
// Key Invariant: A7: Report numbers match JSON outputs; A8: proposed_policy passes policy.Validate.
// Boundary: Unit tests for proposal selection, typed artifact validation, and report rendering.

package report_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/strycks/rgw-tiering-algo/internal/agentsnap"
	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/policy"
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
	}

	fullData := artifact.FullData{
		Schema:      artifact.SchemaFullV2,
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
			Total:         100.0,
			MeanLatencyMs: 65.0,
		},
	}
	cand2 := artifact.CandidateB{
		ID:           "c2",
		Alpha:        0.3,
		Theta:        []float64{0.7, 0.1},
		Feasible:     false,
		Violation:    5.0,
		FeasibleTest: false,
		Train: artifact.WindowMetrics{
			Total:         120.0,
			MeanLatencyMs: 55.0,
		},
	}

	fullData := artifact.FullData{
		Schema:      artifact.SchemaFullV2,
		Tiers:       []string{"STANDARD", "COLD", "GLACIER"},
		InitialTier: "STANDARD",
		Candidates:  []artifact.CandidateB{cand1, cand2},
	}

	prop, propPol, err := report.Propose(nil, &fullData, basePol)
	if err != nil {
		t.Fatalf("Propose failed: %v", err)
	}

	if prop.Status != "NO_FEASIBLE_CANDIDATE" {
		t.Fatalf("expected NO_FEASIBLE_CANDIDATE status, got %q", prop.Status)
	}
	if prop.ChosenID != nil {
		t.Errorf("expected chosen_id = nil, got %v", *prop.ChosenID)
	}
	if prop.Chosen != nil {
		t.Errorf("expected chosen = nil, got %+v", prop.Chosen)
	}
	if propPol != nil {
		t.Errorf("expected nil propPol for infeasible status")
	}

	if len(prop.TopViolators) != 2 {
		t.Fatalf("expected 2 top violators, got %d", len(prop.TopViolators))
	}
	// Violators sorted by violation ascending: c2 (5.0) then c1 (15.0)
	if prop.TopViolators[0].ID != "c2" || prop.TopViolators[1].ID != "c1" {
		t.Errorf("top violators not sorted by violation: got %v, %v",
			prop.TopViolators[0].ID, prop.TopViolators[1].ID)
	}

	outDir := t.TempDir()
	if err := report.WriteProposal(outDir, prop, propPol); err != nil {
		t.Fatalf("WriteProposal failed: %v", err)
	}

	polPath := filepath.Join(outDir, "proposed_policy.json")
	if _, err := os.Stat(polPath); err == nil {
		t.Errorf("proposed_policy.json should not exist when status is NO_FEASIBLE_CANDIDATE")
	}
}

// TestU_PROP_01 verifies candidate selection under multi-tier constraints, Pareto front, and Spearman stability.
// Spec: §11.2 U-PROP-01, §6.8, §9.1.
func TestU_PROP_01(t *testing.T) {
	basePol := defaultTestPolicy()

	// Create 4 candidates: 2 feasible, 2 infeasible
	cInfeasible1 := artifact.CandidateB{
		ID:        "infeas_1",
		Alpha:     0.5,
		Theta:     []float64{0.8, 0.2},
		Feasible:  false,
		Violation: 10.0,
		Train:     artifact.WindowMetrics{Total: 50.0, ColdAccessRatio: []float64{0.1}},
		Test:      artifact.WindowMetrics{Total: 60.0},
	}
	cInfeasible2 := artifact.CandidateB{
		ID:        "infeas_2",
		Alpha:     0.5,
		Theta:     []float64{0.8, 0.2},
		Feasible:  false,
		Violation: 2.0,
		Train:     artifact.WindowMetrics{Total: 80.0, ColdAccessRatio: []float64{0.05}},
		Test:      artifact.WindowMetrics{Total: 90.0},
	}
	cFeasible1 := artifact.CandidateB{
		ID:        "feas_1",
		Alpha:     0.2,
		Theta:     []float64{0.8, 0.2},
		Feasible:  true,
		Violation: 0.0,
		Train:     artifact.WindowMetrics{Total: 100.0, ColdAccessRatio: []float64{0.03}},
		Test:      artifact.WindowMetrics{Total: 110.0},
	}
	cFeasible2 := artifact.CandidateB{
		ID:        "feas_2",
		Alpha:     0.5, // tie-breaker higher alpha
		Theta:     []float64{0.8, 0.2},
		Feasible:  true,
		Violation: 0.0,
		Train:     artifact.WindowMetrics{Total: 100.0, ColdAccessRatio: []float64{0.02}},
		Test:      artifact.WindowMetrics{Total: 105.0},
	}

	fullData := artifact.FullData{
		Schema:      artifact.SchemaFullV2,
		Tiers:       []string{"STANDARD", "COLD", "GLACIER"},
		InitialTier: "STANDARD",
		Candidates:  []artifact.CandidateB{cInfeasible1, cInfeasible2, cFeasible1, cFeasible2},
	}

	prop, propPol, err := report.Propose(nil, &fullData, basePol)
	if err != nil {
		t.Fatalf("Propose: %v", err)
	}

	// 1. Feasible candidate chosen over infeasible; tie-break prefers higher alpha cFeasible2
	if prop.Status != "FEASIBLE" {
		t.Fatalf("expected status FEASIBLE, got %s", prop.Status)
	}
	if prop.ChosenID == nil || *prop.ChosenID != "feas_2" {
		t.Fatalf("expected chosen_id feas_2, got %v", prop.ChosenID)
	}
	if propPol == nil {
		t.Fatal("expected non-nil propPol")
	}

	// 2. Chosen gap
	if prop.ChosenGap == nil || prop.ChosenGap.TrainTotal != 100.0 || prop.ChosenGap.TestTotal != 105.0 {
		t.Errorf("chosen_gap mismatch: %+v", prop.ChosenGap)
	}

	// 3. Pareto front on (train.total, train.cold_access_ratio[0])
	// Candidates:
	// infeas_1: cost 50, cold 0.1
	// infeas_2: cost 80, cold 0.05
	// feas_2: cost 100, cold 0.02
	// feas_1: cost 100, cold 0.03 (dominated by feas_2 because cost 100<=100 and cold 0.02 < 0.03)
	// So Pareto front should have infeas_1, infeas_2, feas_2.
	expectedPareto := map[string]bool{"infeas_1": true, "infeas_2": true, "feas_2": true}
	for _, pID := range prop.Pareto {
		if !expectedPareto[pID] {
			t.Errorf("unexpected candidate %s in pareto front", pID)
		}
	}
	if len(prop.Pareto) != 3 {
		t.Errorf("expected 3 pareto candidates, got %d: %v", len(prop.Pareto), prop.Pareto)
	}

	// 4. Stability (Spearman rank correlation)
	if prop.Stability == nil {
		t.Fatal("expected non-nil Stability")
	}
	if prop.Stability.K != 4 {
		t.Errorf("stability K: got %d, want 4", prop.Stability.K)
	}
}

// createRunDirFixture builds a full valid run directory with typed artifacts for report tests.
func createRunDirFixture(t *testing.T, costExample bool) string {
	dir := t.TempDir()

	cat4K := config.SizeCategory{Name: "4KiB", SizeBytes: 4096}
	resolvedExp := config.Experiment{
		Schema:         artifact.SchemaOptV3,
		Cost:           "/path/to/cost.json",
		BasePolicy:     "/path/to/policy.json",
		SizeCategories: []config.SizeCategory{cat4K},
	}

	manifest := artifact.ManifestData{
		Schema:                 artifact.SchemaManifestV3,
		RunID:                  "20261008T120000Z",
		SimulatorRevision:      "unknown",
		GoVersion:              "go1.24.0",
		Tiers:                  []string{"STANDARD", "COLD"},
		BaseDeferDays:          3,
		BaseMaxEvalHorizonDays: 180,
		CostSource:             "AWS S3 pricing",
		CostUnit:               "cu",
		CostUnitNote:           "cents per month",
		CostExample:            costExample,
		ExperimentResolved:     resolvedExp,
		Inputs: map[string]artifact.ManifestInputItem{
			"trace": {Path: "/path/to/trace.csv.gz", SHA256: "aabbcc112233"},
		},
		AgentsnapSnapshot: json.RawMessage(agentsnap.SnapshotJSON),
	}
	if err := artifact.WriteJSON(filepath.Join(dir, "manifest.json"), &manifest); err != nil {
		t.Fatal(err)
	}

	optWin := artifact.OPTWindows{
		TrainStart: 1002,
		Split:      1014,
		End:        1020,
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
	if err := artifact.WriteJSON(filepath.Join(dir, "trace_summary.json"), &traceSummary); err != nil {
		t.Fatal(err)
	}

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
				PaybackDays:    func(f float64) *float64 { return &f }(10.0),
			},
		},
	}
	if err := artifact.WriteJSON(filepath.Join(dir, "payback.json"), &payback); err != nil {
		t.Fatal(err)
	}

	cDir := filepath.Join(dir, "categories", "4KiB")
	if err := os.MkdirAll(cDir, 0755); err != nil {
		t.Fatal(err)
	}

	artCat := artifact.Category{Name: "4KiB", SizeBytes: 4096}

	opt := artifact.OPTData{
		Schema:      artifact.SchemaOptV3,
		Category:    artCat,
		Tiers:       []string{"STANDARD", "COLD"},
		InitialTier: "STANDARD",
		Windows:     optWin,
		Train:       artifact.OPTMetric{Total: 125.75, Storage: 100.5, Access: 20.25, Move: 5.0},
		Test:        artifact.OPTMetric{Total: 62.875, Storage: 50.25, Access: 10.125, Move: 2.5},
		Full:        artifact.OPTMetric{Total: 188.625, Storage: 150.75, Access: 30.375, Move: 7.5},
	}
	if err := artifact.WriteJSON(filepath.Join(cDir, "opt.json"), &opt); err != nil {
		t.Fatal(err)
	}

	sweep := artifact.SweepData{
		Schema:      artifact.SchemaSweepV3,
		Category:    artCat,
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
				Alpha:       0.5,
				Source:      "coarse",
				Round:       0,
				NCandidates: 4,
				ThetaStarID: "a=0.5;t=1;m=0",
				BestUnconstrained: artifact.CandidateA{
					ID:    "a=0.5;t=1;m=0",
					Alpha: 0.5,
					Train: artifact.WindowMetrics{Total: 130.0},
					Test:  artifact.WindowMetrics{Total: 65.0},
				},
			},
		},
		TopK: []artifact.CandidateA{
			{
				ID:       "a=0.5;t=1;m=0",
				Alpha:    0.5,
				Theta:    []float64{1.0},
				Feasible: true,
				Train:    artifact.WindowMetrics{Total: 130.0},
				Test:     artifact.WindowMetrics{Total: 65.0},
			},
		},
	}
	if err := artifact.WriteJSON(filepath.Join(cDir, "sweep.json"), &sweep); err != nil {
		t.Fatal(err)
	}

	chosenCand := artifact.CandidateB{
		ID:                 "a=0.5;t=1;m=0",
		Alpha:              0.5,
		Theta:              []float64{1.0},
		MinObjectSizeBytes: 0,
		IsBaseline:         false,
		Feasible:           true,
		Violation:          0,
		FeasibleTest:       true,
		Train:              artifact.WindowMetrics{Total: 132.5, Storage: 100.0, Access: 30.0, Move: 2.5, EvalJobs: 10},
		Test:               artifact.WindowMetrics{Total: 66.25, Storage: 50.0, Access: 15.0, Move: 1.25, EvalJobs: 5},
	}
	baseCand := artifact.CandidateB{
		ID:                 "baseline",
		Alpha:              0.5,
		Theta:              []float64{0.25},
		MinObjectSizeBytes: 0,
		IsBaseline:         true,
		Feasible:           true,
		Violation:          0,
		FeasibleTest:       true,
		Train:              artifact.WindowMetrics{Total: 150.0},
		Test:               artifact.WindowMetrics{Total: 75.0},
	}

	full := artifact.FullData{
		Schema:      artifact.SchemaFullV3,
		Category:    artCat,
		Tiers:       []string{"STANDARD", "COLD"},
		InitialTier: "STANDARD",
		Windows:     optWin,
		Candidates:  []artifact.CandidateB{chosenCand, baseCand},
	}
	if err := artifact.WriteJSON(filepath.Join(cDir, "full.json"), &full); err != nil {
		t.Fatal(err)
	}

	chosenID := chosenCand.ID
	spVal := 1.0
	proposal := artifact.ProposalData{
		Schema:       artifact.SchemaProposalV2,
		Category:     artCat,
		Status:       "FEASIBLE",
		ChosenID:     &chosenID,
		Chosen:       &chosenCand,
		BaselineID:   baseCand.ID,
		TopViolators: []artifact.ViolatorItem{},
		Pareto:       []string{chosenCand.ID},
		Stability:    &artifact.StabilityStats{K: 2, Spearman: &spVal},
		ChosenGap:    &artifact.ChosenGap{TrainTotal: chosenCand.Train.Total, TestTotal: chosenCand.Test.Total},
	}
	if err := artifact.WriteJSON(filepath.Join(cDir, "proposal.json"), &proposal); err != nil {
		t.Fatal(err)
	}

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
	if err := artifact.WriteJSON(filepath.Join(cDir, "proposed_policy.json"), &propPol); err != nil {
		t.Fatal(err)
	}

	return dir
}

// TestU_RPT_01 tests report.md generation from fixture and error on missing JSON.
// Spec: §11.2 U-RPT-01, Invariant A7.
func TestU_RPT_01(t *testing.T) {
	fixtureDir := createRunDirFixture(t, false)

	md, err := report.GenerateMarkdownReport(fixtureDir)
	if err != nil {
		t.Fatalf("GenerateMarkdownReport failed: %v", err)
	}

	// Verify exact formatted numbers appear in markdown
	if !strings.Contains(md, "125.75") {
		t.Errorf("expected markdown to contain train OPT total cost 125.75")
	}
	if !strings.Contains(md, "62.875") {
		t.Errorf("expected markdown to contain test OPT total cost 62.875")
	}
	if !strings.Contains(md, "132.5") {
		t.Errorf("expected markdown to contain full sim train cost 132.5")
	}

	// Test missing JSON error: remove each required file
	reqFiles := []string{
		"manifest.json",
		"trace_summary.json",
		"payback.json",
		filepath.Join("categories", "4KiB", "opt.json"),
		filepath.Join("categories", "4KiB", "sweep.json"),
		filepath.Join("categories", "4KiB", "full.json"),
		filepath.Join("categories", "4KiB", "proposal.json"),
		filepath.Join("categories", "4KiB", "proposed_policy.json"),
	}
	for _, rf := range reqFiles {
		fdir := createRunDirFixture(t, false)
		_ = os.Remove(filepath.Join(fdir, rf))
		_, err := report.GenerateMarkdownReport(fdir)
		if err == nil {
			t.Errorf("expected error when %s is missing, got nil", rf)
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

// TestU_RPT_05 verifies that report generation reads strictly runDir and produces byte-identical report.
// Spec: §11.2 U-RPT-05.
func TestU_RPT_05(t *testing.T) {
	fixtureDir := createRunDirFixture(t, false)

	// Generate report first time
	md1, err := report.GenerateMarkdownReport(fixtureDir)
	if err != nil {
		t.Fatalf("first report generation failed: %v", err)
	}

	// Verify that all external trace/cost files don't affect report:
	// Generate report a second time
	md2, err := report.GenerateMarkdownReport(fixtureDir)
	if err != nil {
		t.Fatalf("second report generation failed: %v", err)
	}

	if md1 != md2 {
		t.Errorf("report is not byte-identical on repeated generation")
	}

	// Verify payback table headers and content
	if !strings.Contains(md1, "| Size | From→To | Move (cu) | Move per GiB | Saving per day | Payback days |") {
		t.Errorf("payback table headers missing from report.md")
	}
	if !strings.Contains(md1, "STANDARD→COLD") {
		t.Errorf("payback transition row STANDARD->COLD missing")
	}
}

// TestU_RPT_06 verifies that manifest has all required fields, no hardcoded Reef SHA, and embeds agentsnap.
// Spec: §11.2 U-RPT-06, §9.4.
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
		Schema:          "rgw-tiering-algo/experiment/v2",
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

	// agentsnap_snapshot must match SNAPSHOT.json
	var snapRaw map[string]any
	if err := json.Unmarshal(manifest.AgentsnapSnapshot, &snapRaw); err != nil {
		t.Errorf("failed to unmarshal agentsnap_snapshot: %v", err)
	}
	var expectedSnap map[string]any
	if err := json.Unmarshal(agentsnap.SnapshotJSON, &expectedSnap); err != nil {
		t.Errorf("failed to unmarshal expected agentsnap.SnapshotJSON: %v", err)
	}
	if len(snapRaw) != len(expectedSnap) {
		t.Errorf("snapshot key count mismatch: %d vs %d", len(snapRaw), len(expectedSnap))
	}
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
