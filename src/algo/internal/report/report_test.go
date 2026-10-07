// Package report tests report generation, HTML embedding, and policy proposal.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §13.4, §13.5, §14.4
// Key Invariant: A7: Report numbers match JSON outputs; A8: proposed_policy passes policy.Validate.
// Boundary: Unit tests for proposal selection and report formatting.

package report_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/policy"
	"github.com/strycks/rgw-tiering-algo/internal/config"
	"github.com/strycks/rgw-tiering-algo/internal/fullsim"
	"github.com/strycks/rgw-tiering-algo/internal/report"
)

// TestU_CFG_02 tests proposed_policy.json generation and validation.
// Spec: §14.4 U-CFG-02, Invariant A8.
func TestU_CFG_02(t *testing.T) {
	basePol := policy.Policy{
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

	candRes := fullsim.CandidateResult{
		Candidate: fullsim.Candidate{
			Alpha:              0.2,
			Theta:              []float64{0.8, 0.15, 0.0},
			MinObjectSizeBytes: 1048576,
			DeferDays:          basePol.DeferDays,
			MaxEvalHorizonDays: basePol.MaxEvalHorizonDays,
		},
		Train: fullsim.WindowMetrics{
			TotalCost:       500.0,
			ColdAccessRatio: []float64{0.02, 0.01}, // COLD, GLACIER
			MeanLatencyMs:   30.0,
		},
	}

	objCfg := config.ObjectiveConfig{
		Minimize: "total_cost",
		Constraints: []config.ConstraintConfig{
			{Metric: "cold_access_ratio", TierFrom: "COLD", Max: 0.05},
			{Metric: "mean_latency_ms", Max: 50.0},
		},
	}

	prop, err := report.Propose([]fullsim.CandidateResult{candRes}, basePol, objCfg)
	if err != nil {
		t.Fatalf("Propose failed: %v", err)
	}

	if prop.Status != "FEASIBLE" {
		t.Fatalf("expected FEASIBLE status, got %q", prop.Status)
	}
	if prop.ProposedPolicy == nil {
		t.Fatal("expected non-nil ProposedPolicy")
	}

	// Invariant A8: proposed policy passes policy.Validate
	if err := prop.ProposedPolicy.Validate(); err != nil {
		t.Fatalf("proposed policy failed policy.Validate: %v", err)
	}

	// Verify fields match agent expectations and base policy inheritance
	if prop.ProposedPolicy.DeferDays != 3 {
		t.Errorf("defer_days: got %d, want 3", prop.ProposedPolicy.DeferDays)
	}
	if prop.ProposedPolicy.MaxEvalHorizonDays != 180 {
		t.Errorf("max_eval_horizon_days: got %d, want 180", prop.ProposedPolicy.MaxEvalHorizonDays)
	}
	if prop.ProposedPolicy.MinObjectSizeBytes != 1048576 {
		t.Errorf("min_object_size_bytes: got %d, want 1048576", prop.ProposedPolicy.MinObjectSizeBytes)
	}
	if prop.ProposedPolicy.EWMAAlpha != 0.2 {
		t.Errorf("ewma_alpha: got %v, want 0.2", prop.ProposedPolicy.EWMAAlpha)
	}

	// Parse JSON back into policy.Policy struct to ensure serialization matches
	var parsed policy.Policy
	if err := json.Unmarshal([]byte(prop.ProposedPolicyJSON), &parsed); err != nil {
		t.Fatalf("failed to unmarshal proposed policy JSON: %v", err)
	}
	if parsed.EWMAAlpha != 0.2 || parsed.DeferDays != 3 {
		t.Errorf("parsed policy values mismatch")
	}
}

// createRunDirFixture creates a synthetic run directory for report testing.
func createRunDirFixture(t *testing.T, costExample bool, maliciousSource string) string {
	dir := t.TempDir()

	manifest := report.RunManifest{
		RunID:       "20261007T120000Z",
		GitCommit:   "a5b0e13f9c96f3b45f596a95ad098f51ca0ccce1",
		GoVersion:   "go1.24.0",
		CostSource:  maliciousSource,
		CostUnit:    "cu",
		CostExample: costExample,
		InputHashes: map[string]string{
			"trace_sha256": "abcdef123456",
		},
	}
	mData, _ := json.MarshalIndent(manifest, "", "  ")
	_ = os.WriteFile(filepath.Join(dir, "manifest.json"), mData, 0644)

	opt := report.OPTData{
		Schema: "rgw-tiering-algo/opt/v1",
		Train:  report.OPTMetric{StorageCost: 100.5, AccessCost: 20.25, MoveCost: 5.0, TotalCost: 125.75},
		Test:   report.OPTMetric{StorageCost: 50.25, AccessCost: 10.125, MoveCost: 2.5, TotalCost: 62.875},
		Full:   report.OPTMetric{StorageCost: 150.75, AccessCost: 30.375, MoveCost: 7.5, TotalCost: 188.625},
	}
	oData, _ := json.MarshalIndent(opt, "", "  ")
	_ = os.WriteFile(filepath.Join(dir, "opt.json"), oData, 0644)

	sweep := report.SweepData{
		Schema: "rgw-tiering-algo/sweep/v1",
		AlphaGrid: []report.AlphaPointData{
			{Alpha: 0.5, Source: "coarse", BestTrainTotal: 130.0, BestTrainFeasibleTotal: 130.0, BestTestTotal: 65.0},
		},
	}
	sData, _ := json.MarshalIndent(sweep, "", "  ")
	_ = os.WriteFile(filepath.Join(dir, "sweep.json"), sData, 0644)

	full := fullsim.FullSimulationOutput{
		Schema: "rgw-tiering-algo/fullsim/v1",
		Candidates: []fullsim.CandidateResult{
			{
				Candidate: fullsim.Candidate{Alpha: 0.5, Theta: []float64{1.0, 0.25, 0.0}},
				Train:     fullsim.WindowMetrics{TotalCost: 132.5, EvalJobs: 10},
				Test:      fullsim.WindowMetrics{TotalCost: 66.25, EvalJobs: 5},
			},
		},
	}
	fData, _ := json.MarshalIndent(full, "", "  ")
	_ = os.WriteFile(filepath.Join(dir, "full.json"), fData, 0644)

	return dir
}

// TestU_RPT_01 tests report.md generation from fixture and error on missing JSON.
// Spec: §14.4 U-RPT-01, Invariant A7.
func TestU_RPT_01(t *testing.T) {
	fixtureDir := createRunDirFixture(t, false, "AWS S3 pricing")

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

	// Test missing JSON error: remove opt.json
	_ = os.Remove(filepath.Join(fixtureDir, "opt.json"))
	_, err = report.GenerateMarkdownReport(fixtureDir)
	if err == nil {
		t.Fatal("expected error on missing opt.json, got nil")
	}
}

// TestU_RPT_02 tests that CostExample: true produces top warning banner.
// Spec: §14.4 U-RPT-02, §8.5.
func TestU_RPT_02(t *testing.T) {
	fixtureDir := createRunDirFixture(t, true, "AWS S3 example proxy")

	md, err := report.GenerateMarkdownReport(fixtureDir)
	if err != nil {
		t.Fatalf("GenerateMarkdownReport failed: %v", err)
	}

	expectedBanner := "# COST MODEL IS AN EXAMPLE — RESULTS ARE NOT A RECOMMENDATION"
	if !strings.HasPrefix(strings.TrimSpace(md), expectedBanner) {
		t.Fatalf("expected banner at the top of report.md, got:\n%s", md[:minInt(len(md), 200)])
	}
}

// TestU_RPT_03 tests report.html constraints: no external links, safe JSON, and </script> escaping.
// Spec: §14.4 U-RPT-03, §13.5.
func TestU_RPT_03(t *testing.T) {
	malicious := `AWS S3 </script><script>alert('xss')</script>`
	fixtureDir := createRunDirFixture(t, false, malicious)

	html, err := report.GenerateHTMLReport(fixtureDir, 0)
	if err != nil {
		t.Fatalf("GenerateHTMLReport failed: %v", err)
	}

	// Constraint 1: No external http:// or https:// links
	if strings.Contains(html, `src="http://`) || strings.Contains(html, `src="https://`) ||
		strings.Contains(html, `href="http://`) || strings.Contains(html, `href="https://`) {
		t.Fatal("report.html contains external http/https resource references")
	}

	// Constraint 2: #run-data is valid parseable JSON
	startTag := `<script type="application/json" id="run-data">`
	endTag := `</script>`
	startIdx := strings.Index(html, startTag)
	if startIdx == -1 {
		t.Fatal("could not find #run-data script tag")
	}
	contentStart := startIdx + len(startTag)
	endIdx := strings.Index(html[contentStart:], endTag)
	if endIdx == -1 {
		t.Fatal("could not find closing </script> tag for #run-data")
	}
	jsonStr := strings.TrimSpace(html[contentStart : contentStart+endIdx])

	var parsed map[string]interface{}
	if err := json.Unmarshal([]byte(jsonStr), &parsed); err != nil {
		t.Fatalf("run-data JSON unmarshal failed: %v", err)
	}

	// Constraint 3: Malicious </script> inside source string did NOT terminate the script block early
	manifestMap, ok := parsed["manifest"].(map[string]interface{})
	if !ok {
		t.Fatal("manifest not found in parsed run-data")
	}
	if costSrc, ok := manifestMap["cost_source"].(string); !ok || costSrc != malicious {
		t.Fatalf("cost_source mismatch: got %v, want %v", costSrc, malicious)
	}
}

// TestU_RPT_04 tests max_html_bytes downsampling reduction and error handling.
// Spec: §14.4 U-RPT-04, §13.5.
func TestU_RPT_04(t *testing.T) {
	fixtureDir := createRunDirFixture(t, false, "AWS S3")

	// 1. Extreme limit that cannot be satisfied -> should fail with error
	_, err := report.GenerateHTMLReport(fixtureDir, 100)
	if err == nil {
		t.Fatal("expected error when max_html_bytes is impossibly small, got nil")
	}

	// 2. Normal rendering with plenty of allowance succeeds without reduction banner
	htmlNormal, err := report.GenerateHTMLReport(fixtureDir, 20*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(htmlNormal, "Report size exceeded limit") {
		t.Fatal("unexpected reduction warning on normal render")
	}
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
