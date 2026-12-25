// SPDX-License-Identifier: LGPL-2.1-or-later

// Package artifact tests typed schema serialization, presence checking, and validation.
// Spec reference: docs/PLANS/algo/FIX_v1.md §9.5, §10, docs/PLANS/algo/FIX_v2.md §7.1, §10.3
// Key Invariant: Fail-closed presence checking on raw JSON tree; strict type decoding; typed semantic validation.
// Boundary: Unit tests for typed artifacts in package artifact.

package artifact_test

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/strycks/rgw-tiering-algo/internal/agentsnap"
	"github.com/strycks/rgw-tiering-algo/internal/artifact"
	"github.com/strycks/rgw-tiering-algo/internal/config"
)

func writeJSONFile(t *testing.T, path string, v any) {
	t.Helper()
	if err := artifact.WriteJSON(path, v); err != nil {
		t.Fatalf("WriteJSON failed: %v", err)
	}
}

type fieldTestItem struct {
	path     string
	nullable bool
}

func collectStructFields(v reflect.Value, currentPath string) []fieldTestItem {
	for v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface {
		if v.IsNil() {
			return nil
		}
		v = v.Elem()
	}
	t := v.Type()
	if t.Kind() == reflect.Slice {
		if v.Len() == 0 {
			return nil
		}
		elemVal := v.Index(0)
		for elemVal.Kind() == reflect.Pointer || elemVal.Kind() == reflect.Interface {
			if elemVal.IsNil() {
				return nil
			}
			elemVal = elemVal.Elem()
		}
		if elemVal.Kind() == reflect.Struct && elemVal.Type() != reflect.TypeOf(json.RawMessage{}) {
			return collectStructFields(elemVal, currentPath+"[0]")
		}
		return nil
	}
	if t.Kind() != reflect.Struct || t == reflect.TypeOf(json.RawMessage{}) {
		return nil
	}

	var items []fieldTestItem
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if !f.IsExported() {
			continue
		}
		tag := f.Tag.Get("json")
		if tag == "-" {
			continue
		}
		name := strings.Split(tag, ",")[0]
		if name == "" {
			name = f.Name
		}
		isNullable := f.Tag.Get("nullable") == "true"
		fieldPath := name
		if currentPath != "" {
			fieldPath = currentPath + "." + name
		}

		// In Layer A (including layer_a inside CandidateB), TierFraction must be length T (non-null)
		if strings.HasSuffix(fieldPath, "tier_fraction") && !strings.Contains(fieldPath, "final_tier_fraction") {
			if !strings.HasSuffix(fieldPath, "candidates[0].train.tier_fraction") &&
				!strings.HasSuffix(fieldPath, "candidates[0].test.tier_fraction") &&
				!strings.HasSuffix(fieldPath, "chosen.train.tier_fraction") &&
				!strings.HasSuffix(fieldPath, "chosen.test.tier_fraction") {
				isNullable = false
			}
		}

		// chosen and chosen_id in ProposalData with status FEASIBLE cannot be null
		if fieldPath == "chosen" || fieldPath == "chosen_id" {
			isNullable = false
		}

		items = append(items, fieldTestItem{path: fieldPath, nullable: isNullable})

		fieldVal := v.Field(i)
		for fieldVal.Kind() == reflect.Pointer || fieldVal.Kind() == reflect.Interface {
			if fieldVal.IsNil() {
				break
			}
			fieldVal = fieldVal.Elem()
		}
		if fieldVal.IsValid() {
			if fieldVal.Kind() == reflect.Struct && fieldVal.Type() != reflect.TypeOf(json.RawMessage{}) {
				items = append(items, collectStructFields(fieldVal, fieldPath)...)
			} else if fieldVal.Kind() == reflect.Slice && fieldVal.Len() > 0 {
				elemVal := fieldVal.Index(0)
				for elemVal.Kind() == reflect.Pointer || elemVal.Kind() == reflect.Interface {
					if elemVal.IsNil() {
						break
					}
					elemVal = elemVal.Elem()
				}
				if elemVal.IsValid() && elemVal.Kind() == reflect.Struct && elemVal.Type() != reflect.TypeOf(json.RawMessage{}) {
					items = append(items, collectStructFields(elemVal, fieldPath+"[0]")...)
				}
			}
		}
	}
	return items
}

// TestU_ART_01 verifies fail-closed presence, null rejection, unknown key detection, and semantic validation per FIX_v2 §7.1 and §10.3.
func TestU_ART_01(t *testing.T) {
	spVal := 0.8
	tiesVal := 2
	vcsVal := false

	cat := artifact.Category{Name: "4KiB", SizeBytes: 4096}
	tiers := []string{"STANDARD", "COLD"}
	windows := artifact.OPTWindows{TrainStart: 1, Split: 5, End: 10}

	optValid := &artifact.OPTData{
		Schema:      artifact.SchemaOptV3,
		Category:    cat,
		Tiers:       tiers,
		InitialTier: "STANDARD",
		Windows:     windows,
		Train:       artifact.OPTMetric{Total: 100, Storage: 80, Access: 20, Move: 0, Transitions: 0},
		Test:        artifact.OPTMetric{Total: 50, Storage: 40, Access: 10, Move: 0, Transitions: 0},
		Full:        artifact.OPTMetric{Total: 150, Storage: 120, Access: 30, Move: 0, Transitions: 0},
	}

	candA := artifact.CandidateA{
		ID:                 artifact.FormatCandidateID(0.5, []float64{1.0}, 0),
		Alpha:              0.5,
		Theta:              []float64{1.0},
		MinObjectSizeBytes: 0,
		Feasible:           true,
		Violation:          0,
		FeasibleTest:       true,
		Train: artifact.WindowMetrics{
			Total:           100,
			Storage:         80,
			Access:          20,
			ColdAccessRatio: []float64{0.1},
			TierFraction:    []float64{0.8, 0.2},
		},
		Test: artifact.WindowMetrics{
			Total:           50,
			Storage:         40,
			Access:          10,
			ColdAccessRatio: []float64{0.1},
			TierFraction:    []float64{0.8, 0.2},
		},
	}

	sweepValid := &artifact.SweepData{
		Schema:      artifact.SchemaSweepV3,
		Category:    cat,
		Tiers:       tiers,
		InitialTier: "STANDARD",
		Windows:     windows,
		ThetaGrid: artifact.ThetaGridArtifact{
			Min:       0.01,
			Max:       10.0,
			RelStep:   0.1,
			MaxPoints: 100,
			Extra:     []float64{},
			Values:    []float64{0.01, 0.1, 1.0, 10.0},
		},
		Alphas: []artifact.AlphaArtifact{
			{
				Alpha:             0.5,
				Source:            "coarse",
				Round:             0,
				NCandidates:       1,
				OutOfRange:        artifact.OutOfRangeStats{Records: 10, Zero: 0, BelowMin: 0, AboveMax: 0},
				Counts:            artifact.SweepCounts{RecordsTrain: 10, RecordsTest: 10, PairsTrain: 5, PairsTest: 5},
				CD:                &artifact.CDStats{SliceBuilds: 1, PairVisits: 5, TestEvals: 1},
				Kept:              []artifact.CandidateA{candA},
				BestUnconstrained: candA,
				ThetaStarID:       candA.ID,
			},
		},
		TopK: []artifact.CandidateA{candA},
	}

	candB := artifact.CandidateB{
		ID:                 artifact.FormatCandidateID(0.5, []float64{1.0}, 0),
		Alpha:              0.5,
		Theta:              []float64{1.0},
		MinObjectSizeBytes: 0,
		IsBaseline:         true,
		Feasible:           true,
		Violation:          0,
		FeasibleTest:       true,
		Train: artifact.WindowMetrics{
			Total:           100,
			Storage:         80,
			Access:          20,
			ColdAccessRatio: []float64{0.1},
			TierFraction:    nil, // Must be null for layer B
		},
		Test: artifact.WindowMetrics{
			Total:           50,
			Storage:         40,
			Access:          10,
			ColdAccessRatio: []float64{0.1},
			TierFraction:    nil,
		},
		LayerA: artifact.LayerAMetrics{
			Train: candA.Train,
			Test:  candA.Test,
		},
		DeltaTotalTrain:   0,
		DeltaTotalTest:    0,
		JobsByPath:        map[string]int64{"recalc": 1},
		FinalTierFraction: nil,
		ByClass: map[string]artifact.ClassWindowMetrics{
			"decay": {
				Train: artifact.WindowMetrics{Total: 100, Storage: 80, Access: 20, ColdAccessRatio: []float64{0.1}},
				Test:  artifact.WindowMetrics{Total: 50, Storage: 40, Access: 10, ColdAccessRatio: []float64{0.1}},
			},
		},
	}

	candBNonBaseline := artifact.CandidateB{
		ID:                 artifact.FormatCandidateID(0.3, []float64{0.5}, 0),
		Alpha:              0.3,
		Theta:              []float64{0.5},
		MinObjectSizeBytes: 0,
		IsBaseline:         false,
		Feasible:           true,
		Violation:          0,
		FeasibleTest:       true,
		Train: artifact.WindowMetrics{
			Total:           110,
			Storage:         85,
			Access:          25,
			ColdAccessRatio: []float64{0.1},
		},
		Test: artifact.WindowMetrics{
			Total:           55,
			Storage:         45,
			Access:          10,
			ColdAccessRatio: []float64{0.1},
		},
		LayerA: artifact.LayerAMetrics{
			Train: candA.Train,
			Test:  candA.Test,
		},
		JobsByPath: map[string]int64{"recalc": 1},
		ByClass: map[string]artifact.ClassWindowMetrics{
			"decay": {
				Train: artifact.WindowMetrics{Total: 60, ColdAccessRatio: []float64{0.1}},
				Test:  artifact.WindowMetrics{Total: 30, ColdAccessRatio: []float64{0.1}},
			},
			"steady": {
				Train: artifact.WindowMetrics{Total: 50, ColdAccessRatio: []float64{0.1}},
				Test:  artifact.WindowMetrics{Total: 25, ColdAccessRatio: []float64{0.1}},
			},
		},
	}

	fullValid := &artifact.FullData{
		Schema:      artifact.SchemaFullV3,
		Category:    cat,
		Tiers:       tiers,
		InitialTier: "STANDARD",
		Windows:     windows,
		Candidates:  []artifact.CandidateB{candB, candBNonBaseline},
	}

	chosenID := candB.ID
	propValid := &artifact.ProposalData{
		Schema:              artifact.SchemaProposalV2,
		Category:            cat,
		Status:              "FEASIBLE",
		ChosenID:            &chosenID,
		Chosen:              &candB,
		BaselineID:          candB.ID,
		TopViolators:        []artifact.ViolatorItem{},
		Pareto:              []string{candB.ID},
		Stability:           &artifact.StabilityStats{K: 1, Spearman: &spVal},
		ChosenGap:           &artifact.ChosenGap{TrainTotal: 100, TestTotal: 50},
		TrainTiesWithChosen: &tiesVal,
	}

	paybackValid := &artifact.PaybackData{
		Schema: artifact.SchemaPaybackV2,
		Rows: []artifact.PaybackRow{
			{
				Category:       "4KiB",
				SizeBytes:      4096,
				From:           "STANDARD",
				To:             "COLD",
				MoveCost:       0.01,
				MoveCostPerGiB: 2.62,
				SavingPerDay:   0.001,
				PaybackDays:    &spVal,
			},
		},
	}

	summaryValid := &artifact.TraceSummaryData{
		Schema:           artifact.SchemaTraceSummaryV2,
		NObjects:         2,
		NDays:            10,
		Windows:          windows,
		TotalAccesses:    20,
		AccessesByWindow: artifact.AccessesByWindow{Warmup: 2, Train: 10, Test: 8},
		ClassCounts:      map[string]int64{"decay": 2},
		AccessesByClass:  map[string]int64{"decay": 20},
		PutOnlyObjects:   0,
		MaxDailyCount:    5,
	}

	var snap artifact.AgentSnapshot
	if err := json.Unmarshal(agentsnap.SnapshotJSON, &snap); err != nil {
		t.Fatal(err)
	}

	validExpJSON := `{
		"schema": "rgw-tiering-algo/experiment/v3",
		"trace": "/absolute/trace.csv.gz",
		"cost": "/absolute/cost.json",
		"base_policy": "/absolute/base_policy.json",
		"size_categories": [
			{"name": "4KiB", "size_bytes": 4096}
		],
		"warmup_days": 0,
		"train_fraction": 0.5,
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
	}`
	expParsed, err := config.Parse([]byte(validExpJSON), "/absolute/manifest.json")
	if err != nil {
		t.Fatal(err)
	}
	expResolvedBytes, err := json.Marshal(expParsed)
	if err != nil {
		t.Fatal(err)
	}

	manifestValid := &artifact.ManifestData{
		Schema:                 artifact.SchemaManifestV3,
		RunID:                  "RUN_20261009",
		SimulatorRevision:      "unknown",
		VCSModified:            &vcsVal,
		GoVersion:              "go1.26.6",
		Tiers:                  tiers,
		BaseDeferDays:          1,
		BaseMaxEvalHorizonDays: 100,
		ExperimentResolved:     json.RawMessage(expResolvedBytes),
		Inputs: map[string]artifact.ManifestInputItem{
			"experiment":  {Path: "/path/exp.json", SHA256: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"},
			"cost":        {Path: "/path/cost.json", SHA256: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"},
			"base_policy": {Path: "/path/policy.json", SHA256: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"},
			"trace":       {Path: "/path/trace.csv.gz", SHA256: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"},
			"trace_meta":  {Path: "/path/trace.meta.json", SHA256: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"},
		},
		AgentsnapSnapshot: snap,
		CostSource:        "test",
		CostUnit:          "cu",
		CostUnitNote:      "cents",
		CostExample:       true,
	}

	type schemaCase struct {
		name     string
		schema   string
		validObj any
		targetFn func() any
	}

	cases := []schemaCase{
		{
			name:     "opt",
			schema:   artifact.SchemaOptV3,
			validObj: optValid,
			targetFn: func() any { return &artifact.OPTData{} },
		},
		{
			name:     "sweep",
			schema:   artifact.SchemaSweepV3,
			validObj: sweepValid,
			targetFn: func() any { return &artifact.SweepData{} },
		},
		{
			name:     "full",
			schema:   artifact.SchemaFullV3,
			validObj: fullValid,
			targetFn: func() any { return &artifact.FullData{} },
		},
		{
			name:     "proposal",
			schema:   artifact.SchemaProposalV2,
			validObj: propValid,
			targetFn: func() any { return &artifact.ProposalData{} },
		},
		{
			name:     "payback",
			schema:   artifact.SchemaPaybackV2,
			validObj: paybackValid,
			targetFn: func() any { return &artifact.PaybackData{} },
		},
		{
			name:     "trace_summary",
			schema:   artifact.SchemaTraceSummaryV2,
			validObj: summaryValid,
			targetFn: func() any { return &artifact.TraceSummaryData{} },
		},
		{
			name:     "manifest",
			schema:   artifact.SchemaManifestV3,
			validObj: manifestValid,
			targetFn: func() any { return &artifact.ManifestData{} },
		},
	}

	for _, sc := range cases {
		t.Run("schema_"+sc.name, func(t *testing.T) {
			tmpDir := t.TempDir()
			validPath := filepath.Join(tmpDir, "valid.json")
			writeJSONFile(t, validPath, sc.validObj)

			// 1. Valid file reads without error
			target := sc.targetFn()
			if err := artifact.ReadJSON(validPath, target, sc.schema); err != nil {
				t.Fatalf("ReadJSON valid %s failed: %v", sc.name, err)
			}

			// Read bytes and decode to generic map to mutate
			rawBytes, err := os.ReadFile(validPath)
			if err != nil {
				t.Fatal(err)
			}
			var rootMap map[string]any
			if err := json.Unmarshal(rawBytes, &rootMap); err != nil {
				t.Fatal(err)
			}

			allFields := collectStructFields(reflect.ValueOf(sc.validObj), "")

			cloneMap := func(src map[string]any) map[string]any {
				b, err := json.Marshal(src)
				if err != nil {
					t.Fatal(err)
				}
				var dst map[string]any
				if err := json.Unmarshal(b, &dst); err != nil {
					t.Fatal(err)
				}
				return dst
			}

			mutatePath := func(m map[string]any, p string, del bool, setVal any) {
				parts := strings.Split(p, ".")
				var curr any = m
				for i := 0; i < len(parts)-1; i++ {
					part := parts[i]
					if strings.Contains(part, "[") {
						idxStart := strings.Index(part, "[")
						idxEnd := strings.Index(part, "]")
						keyName := part[:idxStart]
						var idx int
						fmt.Sscanf(part[idxStart+1:idxEnd], "%d", &idx)
						sl := curr.(map[string]any)[keyName].([]any)
						if idx < len(sl) {
							curr = sl[idx]
						}
					} else {
						curr = curr.(map[string]any)[part]
					}
				}
				lastPart := parts[len(parts)-1]
				if del {
					if cm, ok := curr.(map[string]any); ok {
						delete(cm, lastPart)
					}
				} else {
					if cm, ok := curr.(map[string]any); ok {
						cm[lastPart] = setVal
					}
				}
			}

			// 2. Test deleting each field
			for _, fi := range allFields {
				mutated := cloneMap(rootMap)
				mutatePath(mutated, fi.path, true, nil)
				mutPath := filepath.Join(tmpDir, "mut_del.json")
				b, err := json.Marshal(mutated)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(mutPath, b, 0644); err != nil {
					t.Fatal(err)
				}

				readErr := artifact.ReadJSON(mutPath, sc.targetFn(), sc.schema)
				if readErr == nil {
					t.Fatalf("[%s] expected error when deleting key %q, got nil", sc.name, fi.path)
				}
				lastPart := fi.path[strings.LastIndex(fi.path, ".")+1:]
				if !strings.Contains(readErr.Error(), lastPart) {
					t.Errorf("[%s] error %q does not mention deleted key %q", sc.name, readErr.Error(), lastPart)
				}
			}

			// 3. Test null on each field
			for _, fi := range allFields {
				mutated := cloneMap(rootMap)
				mutatePath(mutated, fi.path, false, nil)
				mutPath := filepath.Join(tmpDir, "mut_null.json")
				b, err := json.Marshal(mutated)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(mutPath, b, 0644); err != nil {
					t.Fatal(err)
				}

				readNullErr := artifact.ReadJSON(mutPath, sc.targetFn(), sc.schema)
				if fi.nullable {
					if readNullErr != nil {
						t.Errorf("[%s] expected success for nullable null %q, got: %v", sc.name, fi.path, readNullErr)
					}
				} else {
					if readNullErr == nil {
						t.Fatalf("[%s] expected error when setting non-nullable key %q to null, got nil", sc.name, fi.path)
					}
					lastPart := fi.path[strings.LastIndex(fi.path, ".")+1:]
					if !strings.Contains(readNullErr.Error(), lastPart) {
						t.Errorf("[%s] error %q does not mention null key %q", sc.name, readNullErr.Error(), lastPart)
					}
				}
			}

			// 4. Test adding unknown key
			mutatedUnknown := cloneMap(rootMap)
			mutatedUnknown["extra_unknown_field"] = "bad"
			mutPath := filepath.Join(tmpDir, "mut_unknown.json")
			b, err := json.Marshal(mutatedUnknown)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(mutPath, b, 0644); err != nil {
				t.Fatal(err)
			}
			unknownErr := artifact.ReadJSON(mutPath, sc.targetFn(), sc.schema)
			if unknownErr == nil {
				t.Fatalf("[%s] expected error when adding unknown key, got nil", sc.name)
			}
			if !strings.Contains(unknownErr.Error(), "extra_unknown_field") {
				t.Errorf("[%s] error %q does not mention extra_unknown_field", sc.name, unknownErr.Error())
			}
		})
	}

	// 5. Semantic validation checks per U-ART-01
	tmpDir := t.TempDir()

	// a) OPT with all total = 0 -> OK
	t.Run("opt_zero_total_ok", func(t *testing.T) {
		optZero := *optValid
		optZero.Train.Total = 0
		optZero.Train.Storage = 0
		optZero.Train.Access = 0
		optZero.Test.Total = 0
		optZero.Full.Total = 0
		p := filepath.Join(tmpDir, "opt_zero.json")
		writeJSONFile(t, p, &optZero)
		var readOpt artifact.OPTData
		if err := artifact.ReadJSON(p, &readOpt, artifact.SchemaOptV3); err != nil {
			t.Fatalf("expected success when OPT total = 0, got: %v", err)
		}
	})

	// b) Theta not strictly decreasing -> error
	t.Run("theta_not_decreasing", func(t *testing.T) {
		badSweep := *sweepValid
		badSweep.TopK = []artifact.CandidateA{candA}
		badSweep.TopK[0].Theta = []float64{0.5, 0.5} // non-decreasing
		p := filepath.Join(tmpDir, "bad_theta.json")
		writeJSONFile(t, p, &badSweep)
		var readSweep artifact.SweepData
		err := artifact.ReadJSON(p, &readSweep, artifact.SchemaSweepV3)
		if err == nil || !strings.Contains(err.Error(), "theta") {
			t.Fatalf("expected error mentioning theta, got: %v", err)
		}
	})

	// c) Cold access ratio wrong length -> error
	t.Run("cold_ratio_wrong_length", func(t *testing.T) {
		badSweep := *sweepValid
		badSweep.TopK = []artifact.CandidateA{candA}
		badSweep.TopK[0].Train.ColdAccessRatio = []float64{0.1, 0.2} // len 2 != T-1 (1)
		p := filepath.Join(tmpDir, "bad_cold.json")
		writeJSONFile(t, p, &badSweep)
		var readSweep artifact.SweepData
		err := artifact.ReadJSON(p, &readSweep, artifact.SchemaSweepV3)
		if err == nil || !strings.Contains(err.Error(), "cold_access_ratio") {
			t.Fatalf("expected error mentioning cold_access_ratio, got: %v", err)
		}
	})

	// d) Candidate ID does not match format -> error
	t.Run("id_not_matching_format", func(t *testing.T) {
		badSweep := *sweepValid
		badSweep.TopK = []artifact.CandidateA{candA}
		badSweep.TopK[0].ID = "wrong_id_format"
		p := filepath.Join(tmpDir, "bad_id.json")
		writeJSONFile(t, p, &badSweep)
		var readSweep artifact.SweepData
		err := artifact.ReadJSON(p, &readSweep, artifact.SchemaSweepV3)
		if err == nil || !strings.Contains(err.Error(), "id") {
			t.Fatalf("expected error mentioning id, got: %v", err)
		}
	})

	// e) Windows wrong (train_start >= split) -> error
	t.Run("windows_invalid", func(t *testing.T) {
		badFull := *fullValid
		badFull.Windows = artifact.OPTWindows{TrainStart: 5, Split: 5, End: 10}
		p := filepath.Join(tmpDir, "bad_windows.json")
		writeJSONFile(t, p, &badFull)
		var readFull artifact.FullData
		err := artifact.ReadJSON(p, &readFull, artifact.SchemaFullV3)
		if err == nil || !strings.Contains(err.Error(), "windows") {
			t.Fatalf("expected error mentioning windows, got: %v", err)
		}
	})

	// Explicit cases per FIX_v3 §9.2 (U-ART-01)
	// 1. Delete experiment_resolved.alpha_grid
	t.Run("experiment_resolved_delete_alpha_grid", func(t *testing.T) {
		m := *manifestValid
		var rawExp map[string]any
		if err := json.Unmarshal(m.ExperimentResolved, &rawExp); err != nil {
			t.Fatal(err)
		}
		delete(rawExp, "alpha_grid")
		b, err := json.Marshal(rawExp)
		if err != nil {
			t.Fatal(err)
		}
		m.ExperimentResolved = json.RawMessage(b)
		p := filepath.Join(tmpDir, "exp_no_alpha.json")
		writeJSONFile(t, p, &m)
		var readM artifact.ManifestData
		err = artifact.ReadJSON(p, &readM, artifact.SchemaManifestV3)
		if err == nil || !strings.Contains(err.Error(), "alpha_grid") {
			t.Fatalf("expected error mentioning alpha_grid, got: %v", err)
		}
	})

	// 2. Add experiment_resolved.unknown_key
	t.Run("experiment_resolved_unknown_key", func(t *testing.T) {
		m := *manifestValid
		var rawExp map[string]any
		if err := json.Unmarshal(m.ExperimentResolved, &rawExp); err != nil {
			t.Fatal(err)
		}
		rawExp["unknown_key"] = "bad"
		b, err := json.Marshal(rawExp)
		if err != nil {
			t.Fatal(err)
		}
		m.ExperimentResolved = json.RawMessage(b)
		p := filepath.Join(tmpDir, "exp_unknown_key.json")
		writeJSONFile(t, p, &m)
		var readM artifact.ManifestData
		err = artifact.ReadJSON(p, &readM, artifact.SchemaManifestV3)
		if err == nil || !strings.Contains(err.Error(), "unknown_key") {
			t.Fatalf("expected error mentioning unknown_key, got: %v", err)
		}
	})

	// 3. experiment_resolved.objective = null
	t.Run("experiment_resolved_null_objective", func(t *testing.T) {
		m := *manifestValid
		var rawExp map[string]any
		if err := json.Unmarshal(m.ExperimentResolved, &rawExp); err != nil {
			t.Fatal(err)
		}
		rawExp["objective"] = nil
		b, err := json.Marshal(rawExp)
		if err != nil {
			t.Fatal(err)
		}
		m.ExperimentResolved = json.RawMessage(b)
		p := filepath.Join(tmpDir, "exp_null_obj.json")
		writeJSONFile(t, p, &m)
		var readM artifact.ManifestData
		err = artifact.ReadJSON(p, &readM, artifact.SchemaManifestV3)
		if err == nil || (!strings.Contains(err.Error(), "objective") && !strings.Contains(err.Error(), "null")) {
			t.Fatalf("expected error mentioning objective or null, got: %v", err)
		}
	})

	// 4. experiment_resolved.cost relative path
	t.Run("experiment_resolved_relative_cost", func(t *testing.T) {
		m := *manifestValid
		var rawExp map[string]any
		if err := json.Unmarshal(m.ExperimentResolved, &rawExp); err != nil {
			t.Fatal(err)
		}
		rawExp["cost"] = "cost.json" // relative path
		b, err := json.Marshal(rawExp)
		if err != nil {
			t.Fatal(err)
		}
		m.ExperimentResolved = json.RawMessage(b)
		p := filepath.Join(tmpDir, "exp_rel_cost.json")
		writeJSONFile(t, p, &m)
		var readM artifact.ManifestData
		err = artifact.ReadJSON(p, &readM, artifact.SchemaManifestV3)
		if err == nil || !strings.Contains(err.Error(), "experiment_resolved.cost: path not absolute") {
			t.Fatalf("expected error mentioning 'experiment_resolved.cost: path not absolute', got: %v", err)
		}
	})

	// 5. agentsnap_snapshot = {}
	t.Run("agentsnap_snapshot_empty", func(t *testing.T) {
		p := filepath.Join(tmpDir, "snap_empty.json")
		b, err := json.Marshal(manifestValid)
		if err != nil {
			t.Fatal(err)
		}
		var rawM map[string]any
		if err := json.Unmarshal(b, &rawM); err != nil {
			t.Fatal(err)
		}
		rawM["agentsnap_snapshot"] = map[string]any{}
		mb, err := json.Marshal(rawM)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, mb, 0644); err != nil {
			t.Fatal(err)
		}
		var readM artifact.ManifestData
		err = artifact.ReadJSON(p, &readM, artifact.SchemaManifestV3)
		if err == nil || !strings.Contains(err.Error(), "agentsnap_snapshot") {
			t.Fatalf("expected error mentioning agentsnap_snapshot, got: %v", err)
		}
	})

	// 6. agentsnap_snapshot.files[0].sha256 = "x"
	t.Run("agentsnap_snapshot_bad_sha", func(t *testing.T) {
		m := *manifestValid
		snapCopy := m.AgentsnapSnapshot
		filesCopy := make([]artifact.AgentSnapshotFile, len(snapCopy.Files))
		copy(filesCopy, snapCopy.Files)
		if len(filesCopy) > 0 {
			filesCopy[0].SHA256 = "x"
			snapCopy.Files = filesCopy
			m.AgentsnapSnapshot = snapCopy
		}
		p := filepath.Join(tmpDir, "snap_bad_sha.json")
		writeJSONFile(t, p, &m)
		var readM artifact.ManifestData
		err := artifact.ReadJSON(p, &readM, artifact.SchemaManifestV3)
		if err == nil || !strings.Contains(err.Error(), "agentsnap_snapshot.files[0].sha256") {
			t.Fatalf("expected error mentioning 'agentsnap_snapshot.files[0].sha256', got: %v", err)
		}
	})

	cloneFull := func() artifact.FullData {
		b, err := json.Marshal(fullValid)
		if err != nil {
			t.Fatal(err)
		}
		var dst artifact.FullData
		if err := json.Unmarshal(b, &dst); err != nil {
			t.Fatal(err)
		}
		return dst
	}

	// 7. Non-baseline, non-chosen candidate: by_class.<cls>.train.cold_access_ratio = []
	t.Run("by_class_cold_ratio_empty", func(t *testing.T) {
		badFull := cloneFull()
		cand1 := badFull.Candidates[1]
		cw := cand1.ByClass["decay"]
		cw.Train.ColdAccessRatio = []float64{}
		cand1.ByClass["decay"] = cw
		badFull.Candidates[1] = cand1
		p := filepath.Join(tmpDir, "by_class_cold_empty.json")
		writeJSONFile(t, p, &badFull)
		var readFull artifact.FullData
		err := artifact.ReadJSON(p, &readFull, artifact.SchemaFullV3)
		if err == nil || !strings.Contains(err.Error(), "by_class[decay].train.cold_access_ratio") {
			t.Fatalf("expected error mentioning 'by_class[decay].train.cold_access_ratio', got: %v", err)
		}
	})

	// 8. Non-baseline, non-chosen candidate: by_class.<cls>.train.tier_fraction = [1]
	t.Run("by_class_tier_fraction_not_null", func(t *testing.T) {
		badFull := cloneFull()
		cand1 := badFull.Candidates[1]
		cw := cand1.ByClass["decay"]
		cw.Train.TierFraction = []float64{1.0}
		cand1.ByClass["decay"] = cw
		badFull.Candidates[1] = cand1
		p := filepath.Join(tmpDir, "by_class_tier_fraction.json")
		writeJSONFile(t, p, &badFull)
		var readFull artifact.FullData
		err := artifact.ReadJSON(p, &readFull, artifact.SchemaFullV3)
		if err == nil || !strings.Contains(err.Error(), "by_class[decay].train.tier_fraction: must be null for layer B") {
			t.Fatalf("expected error mentioning 'by_class[decay].train.tier_fraction: must be null for layer B', got: %v", err)
		}
	})

	// 9. sweep.top_k[0] m = 4096 and formatted id
	t.Run("sweep_top_k_non_zero_m", func(t *testing.T) {
		badSweep := *sweepValid
		badSweep.TopK = []artifact.CandidateA{candA}
		badSweep.TopK[0].MinObjectSizeBytes = 4096
		badSweep.TopK[0].ID = artifact.FormatCandidateID(badSweep.TopK[0].Alpha, badSweep.TopK[0].Theta, 4096)
		p := filepath.Join(tmpDir, "topk_nonzero_m.json")
		writeJSONFile(t, p, &badSweep)
		var readSweep artifact.SweepData
		err := artifact.ReadJSON(p, &readSweep, artifact.SchemaSweepV3)
		if err == nil || !strings.Contains(err.Error(), "min_object_size_bytes: must be 0 for layer A") {
			t.Fatalf("expected error mentioning 'min_object_size_bytes: must be 0 for layer A', got: %v", err)
		}
	})
}

// TestU_ART_02 verifies recency/v1 fail-closed read and Validate per PLAN_v1 §3.5.
func TestU_ART_02(t *testing.T) {
	tmpDir := t.TempDir()

	validRecency := func() artifact.RecencyData {
		ratioTrain := 1.05
		ratioTest := 1.10
		return artifact.RecencyData{
			Schema: artifact.SchemaRecencyV1,
			Category: artifact.Category{
				Name:      "1MiB",
				SizeBytes: 1048576,
			},
			Tiers:       []string{"STANDARD", "COLD", "GLACIER"},
			InitialTier: "STANDARD",
			Windows: artifact.OPTWindows{
				TrainStart: 0,
				Split:      108,
				End:        180,
			},
			IdleDays:           []int64{30, 90},
			MinObjectSizeBytes: 131072,
			Feasible:           true,
			Violation:          0,
			FeasibleTest:       true,
			Train: artifact.WindowMetrics{
				Total:           100.0,
				Storage:         60.0,
				Access:          30.0,
				Move:            10.0,
				Eval:            0.0,
				ColdAccessRatio: []float64{0.1, 0.05},
				MeanLatencyMs:   15.0,
				Transitions:     map[string]int64{"STANDARD->COLD": 1},
				EvalJobs:        0,
				TierFraction:    nil,
				RatioToOpt:      &ratioTrain,
			},
			Test: artifact.WindowMetrics{
				Total:           80.0,
				Storage:         50.0,
				Access:          20.0,
				Move:            10.0,
				Eval:            0.0,
				ColdAccessRatio: []float64{0.1, 0.05},
				MeanLatencyMs:   15.0,
				Transitions:     map[string]int64{"COLD->STANDARD": 1},
				EvalJobs:        0,
				TierFraction:    nil,
				RatioToOpt:      &ratioTest,
			},
			Transitions:       map[string]int64{"STANDARD->COLD": 1, "COLD->STANDARD": 1},
			FinalTierFraction: []float64{0.8, 0.15, 0.05},
			ByClass: map[string]artifact.ClassWindowMetrics{
				"decay": {
					Train: artifact.WindowMetrics{
						Total:           100.0,
						Storage:         60.0,
						Access:          30.0,
						Move:            10.0,
						Eval:            0.0,
						ColdAccessRatio: []float64{0.1, 0.05},
						MeanLatencyMs:   15.0,
						Transitions:     map[string]int64{"STANDARD->COLD": 1},
						EvalJobs:        0,
						TierFraction:    nil,
						RatioToOpt:      nil,
					},
					Test: artifact.WindowMetrics{
						Total:           80.0,
						Storage:         50.0,
						Access:          20.0,
						Move:            10.0,
						Eval:            0.0,
						ColdAccessRatio: []float64{0.1, 0.05},
						MeanLatencyMs:   15.0,
						Transitions:     map[string]int64{"COLD->STANDARD": 1},
						EvalJobs:        0,
						TierFraction:    nil,
						RatioToOpt:      nil,
					},
				},
			},
		}
	}

	// 1. Valid recency passes ReadJSON and Validate
	t.Run("valid", func(t *testing.T) {
		r := validRecency()
		p := filepath.Join(tmpDir, "valid.json")
		writeJSONFile(t, p, &r)
		var readR artifact.RecencyData
		if err := artifact.ReadJSON(p, &readR, artifact.SchemaRecencyV1); err != nil {
			t.Fatalf("unexpected error on valid recency: %v", err)
		}
	})

	// 2. Unknown key rejected
	t.Run("unknown_key", func(t *testing.T) {
		r := validRecency()
		data, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		var raw map[string]any
		if err := json.Unmarshal(data, &raw); err != nil {
			t.Fatal(err)
		}
		raw["unexpected_extra_field"] = "bad"
		modData, err := json.Marshal(raw)
		if err != nil {
			t.Fatal(err)
		}
		p := filepath.Join(tmpDir, "unknown_key.json")
		if err := os.WriteFile(p, modData, 0644); err != nil {
			t.Fatal(err)
		}
		var readR artifact.RecencyData
		err = artifact.ReadJSON(p, &readR, artifact.SchemaRecencyV1)
		if err == nil || !strings.Contains(err.Error(), "unknown field") {
			t.Fatalf("expected unknown field error, got: %v", err)
		}
	})

	// 3. Missing field rejected
	t.Run("missing_field", func(t *testing.T) {
		r := validRecency()
		data, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		var raw map[string]any
		if err := json.Unmarshal(data, &raw); err != nil {
			t.Fatal(err)
		}
		delete(raw, "min_object_size_bytes")
		modData, err := json.Marshal(raw)
		if err != nil {
			t.Fatal(err)
		}
		p := filepath.Join(tmpDir, "missing_field.json")
		if err := os.WriteFile(p, modData, 0644); err != nil {
			t.Fatal(err)
		}
		var readR artifact.RecencyData
		err = artifact.ReadJSON(p, &readR, artifact.SchemaRecencyV1)
		if err == nil || !strings.Contains(err.Error(), "missing required field") {
			t.Fatalf("expected missing required field error, got: %v", err)
		}
	})

	// 4. Null at idle_days rejected
	t.Run("null_idle_days", func(t *testing.T) {
		r := validRecency()
		data, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		var raw map[string]any
		if err := json.Unmarshal(data, &raw); err != nil {
			t.Fatal(err)
		}
		raw["idle_days"] = nil
		modData, err := json.Marshal(raw)
		if err != nil {
			t.Fatal(err)
		}
		p := filepath.Join(tmpDir, "null_idle_days.json")
		if err := os.WriteFile(p, modData, 0644); err != nil {
			t.Fatal(err)
		}
		var readR artifact.RecencyData
		err = artifact.ReadJSON(p, &readR, artifact.SchemaRecencyV1)
		if err == nil || !strings.Contains(err.Error(), "cannot be null") {
			t.Fatalf("expected cannot be null error, got: %v", err)
		}
	})

	// 5. Wrong schema rejected
	t.Run("wrong_schema", func(t *testing.T) {
		r := validRecency()
		r.Schema = "rgw-tiering-algo/recency/v2"
		p := filepath.Join(tmpDir, "wrong_schema.json")
		writeJSONFile(t, p, &r)
		var readR artifact.RecencyData
		err := artifact.ReadJSON(p, &readR, artifact.SchemaRecencyV1)
		if err == nil || !strings.Contains(err.Error(), "schema mismatch") {
			t.Fatalf("expected schema mismatch error, got: %v", err)
		}
	})

	// 6. Validate rejects len(idle_days) != T-1
	t.Run("validate_idle_days_len", func(t *testing.T) {
		r := validRecency()
		r.IdleDays = []int64{30} // T=3 requires 2 idle_days
		err := r.Validate()
		if err == nil || !strings.Contains(err.Error(), "idle_days length") {
			t.Fatalf("expected error for idle_days length, got: %v", err)
		}
	})

	// 7. Validate rejects len(final_tier_fraction) != T
	t.Run("validate_final_tier_fraction_len", func(t *testing.T) {
		r := validRecency()
		r.FinalTierFraction = []float64{0.5, 0.5} // T=3 requires 3 elements
		err := r.Validate()
		if err == nil || !strings.Contains(err.Error(), "final_tier_fraction length") {
			t.Fatalf("expected error for final_tier_fraction length, got: %v", err)
		}
	})

	// 8. Validate rejects eval_jobs != 0
	t.Run("validate_eval_jobs_non_zero", func(t *testing.T) {
		r := validRecency()
		r.Train.EvalJobs = 1
		err := r.Validate()
		if err == nil || !strings.Contains(err.Error(), "eval_jobs: must be 0 for recency") {
			t.Fatalf("expected error for eval_jobs != 0, got: %v", err)
		}
	})
}
