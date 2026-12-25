// SPDX-License-Identifier: LGPL-2.1-or-later

// Package artifact manages typed input and output JSON artifacts for the tiering simulator.
// Spec reference: docs/PLANS/algo/FIX_v1.md §9.5, §10, docs/PLANS/algo/FIX_v2.md §7.1, §7.2, docs/PLANS/algo/FIX_v3.md §4, §7.1, §7.2, §7.3
// Key Invariant: Fail-closed presence checking on raw JSON tree; strict type decoding; typed semantic validation.
// Boundary: Simulation pipeline artifact reading, writing, and schema validation.

package artifact

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"

	"github.com/strycks/rgw-tiering-algo/internal/config"
)

// FormatCandidateID formats candidate parameters into a canonical string ID per §6.8 and FIX_v2 §7.1.
func FormatCandidateID(alpha float64, theta []float64, m int64) string {
	thStrs := make([]string, len(theta))
	for i, th := range theta {
		thStrs[i] = strconv.FormatFloat(th, 'g', -1, 64)
	}
	return fmt.Sprintf("a=%s;t=%s;m=%d",
		strconv.FormatFloat(alpha, 'g', -1, 64),
		strings.Join(thStrs, ","),
		m)
}

const (
	SchemaOptV2          = "rgw-tiering-algo/opt/v2"
	SchemaOptV3          = "rgw-tiering-algo/opt/v3"
	SchemaSweepV2        = "rgw-tiering-algo/sweep/v2"
	SchemaSweepV3        = "rgw-tiering-algo/sweep/v3"
	SchemaFullV2         = "rgw-tiering-algo/full/v2"
	SchemaFullV3         = "rgw-tiering-algo/full/v3"
	SchemaProposalV1     = "rgw-tiering-algo/proposal/v1"
	SchemaProposalV2     = "rgw-tiering-algo/proposal/v2"
	SchemaPaybackV1      = "rgw-tiering-algo/payback/v1"
	SchemaPaybackV2      = "rgw-tiering-algo/payback/v2"
	SchemaTraceSummaryV2 = "rgw-tiering-algo/trace_summary/v2"
	SchemaManifestV2     = "rgw-tiering-algo/manifest/v2"
	SchemaManifestV3     = "rgw-tiering-algo/manifest/v3"
	SchemaRecencyV1      = "rgw-tiering-algo/recency/v1"
)

// Category describes a fixed size evaluation tier per FIX_v2 §7.2.
type Category struct {
	Name      string `json:"name"`
	SizeBytes int64  `json:"size_bytes"`
}

// WindowMetrics holds all metrics for a single simulation window.
type WindowMetrics struct {
	Total           float64          `json:"total"`
	Storage         float64          `json:"storage"`
	Access          float64          `json:"access"`
	Move            float64          `json:"move"`
	Eval            float64          `json:"eval"`
	ColdAccessRatio []float64        `json:"cold_access_ratio"`
	MeanLatencyMs   float64          `json:"mean_latency_ms"`
	Transitions     map[string]int64 `json:"transitions" nullable:"true"`
	EvalJobs        int64            `json:"eval_jobs"`
	TierFraction    []float64        `json:"tier_fraction" nullable:"true"`
	RatioToOpt      *float64         `json:"ratio_to_opt" nullable:"true"`
}

// CandidateA represents an evaluated threshold candidate from Layer A.
type CandidateA struct {
	ID                 string        `json:"id"`
	Alpha              float64       `json:"alpha"`
	Theta              []float64     `json:"theta"`
	MinObjectSizeBytes int64         `json:"min_object_size_bytes"`
	Feasible           bool          `json:"feasible"`
	Violation          float64       `json:"violation"`
	FeasibleTest       bool          `json:"feasible_test"`
	Train              WindowMetrics `json:"train"`
	Test               WindowMetrics `json:"test"`
}

type OPTWindows struct {
	TrainStart int64 `json:"train_start"`
	Split      int64 `json:"split"`
	End        int64 `json:"end"`
}

// OPTMetric holds cost components and transitions for an OPT window.
type OPTMetric struct {
	Total       float64 `json:"total"`
	Storage     float64 `json:"storage"`
	Access      float64 `json:"access"`
	Move        float64 `json:"move"`
	Transitions int64   `json:"transitions"`
}

// ThetaGridArtifact stores the evaluated theta grid configuration and computed values.
type ThetaGridArtifact struct {
	Min       float64   `json:"min"`
	Max       float64   `json:"max"`
	RelStep   float64   `json:"rel_step"`
	MaxPoints int       `json:"max_points"`
	Extra     []float64 `json:"extra" nullable:"true"`
	Values    []float64 `json:"values"`
}

// OutOfRangeStats counts records outside the theta grid range.
type OutOfRangeStats struct {
	Records  int64 `json:"records"`
	Zero     int64 `json:"zero"`
	BelowMin int64 `json:"below_min"`
	AboveMax int64 `json:"above_max"`
}

type SweepCounts struct {
	RecordsTrain int64 `json:"records_train"`
	RecordsTest  int64 `json:"records_test"`
	PairsTrain   int64 `json:"pairs_train"`
	PairsTest    int64 `json:"pairs_test"`
}

type CDStats struct {
	SliceBuilds int64 `json:"slice_builds"`
	PairVisits  int64 `json:"pair_visits"`
	TestEvals   int64 `json:"test_evals"`
}

// AlphaArtifact records Layer A evaluation results for a single alpha.
type AlphaArtifact struct {
	Alpha             float64         `json:"alpha"`
	Source            string          `json:"source"`
	Round             int             `json:"round"`
	NCandidates       int             `json:"n_candidates"`
	OutOfRange        OutOfRangeStats `json:"out_of_range"`
	Counts            SweepCounts     `json:"counts"`
	CD                *CDStats        `json:"cd" nullable:"true"`
	Kept              []CandidateA    `json:"kept"`
	BestUnconstrained CandidateA      `json:"best_unconstrained"`
	ThetaStarID       string          `json:"theta_star_id"`
}

// LayerAMetrics contains train and test WindowMetrics from Layer A for comparison.
type LayerAMetrics struct {
	Train WindowMetrics `json:"train"`
	Test  WindowMetrics `json:"test"`
}

// ClassWindowMetrics holds train and test metrics for a single label class.
type ClassWindowMetrics struct {
	Train WindowMetrics `json:"train"`
	Test  WindowMetrics `json:"test"`
}

// CandidateB represents a fully simulated Layer B candidate.
type CandidateB struct {
	ID                 string                        `json:"id"`
	Alpha              float64                       `json:"alpha"`
	Theta              []float64                     `json:"theta"`
	MinObjectSizeBytes int64                         `json:"min_object_size_bytes"`
	IsBaseline         bool                          `json:"is_baseline"`
	Feasible           bool                          `json:"feasible"`
	Violation          float64                       `json:"violation"`
	FeasibleTest       bool                          `json:"feasible_test"`
	Train              WindowMetrics                 `json:"train"`
	Test               WindowMetrics                 `json:"test"`
	LayerA             LayerAMetrics                 `json:"layer_a"`
	DeltaTotalTrain    float64                       `json:"delta_total_train"`
	DeltaTotalTest     float64                       `json:"delta_total_test"`
	JobsByPath         map[string]int64              `json:"jobs_by_path"`
	FinalTierFraction  []float64                     `json:"final_tier_fraction" nullable:"true"`
	ByClass            map[string]ClassWindowMetrics `json:"by_class"`
}

// FullData represents the full/v3 artifact per FIX_v2 §7.2.
type FullData struct {
	Schema      string       `json:"schema"`
	Category    Category     `json:"category"`
	Tiers       []string     `json:"tiers"`
	InitialTier string       `json:"initial_tier"`
	Windows     OPTWindows   `json:"windows"`
	Candidates  []CandidateB `json:"candidates"`
}

func (f *FullData) GetSchema() string {
	return f.Schema
}

type SweepData struct {
	Schema      string            `json:"schema"`
	Category    Category          `json:"category"`
	Tiers       []string          `json:"tiers"`
	InitialTier string            `json:"initial_tier"`
	Windows     OPTWindows        `json:"windows"`
	ThetaGrid   ThetaGridArtifact `json:"theta_grid"`
	Alphas      []AlphaArtifact   `json:"alphas"`
	TopK        []CandidateA      `json:"top_k"`
}

func (s *SweepData) GetSchema() string {
	return s.Schema
}

type OPTData struct {
	Schema      string     `json:"schema"`
	Category    Category   `json:"category"`
	Tiers       []string   `json:"tiers"`
	InitialTier string     `json:"initial_tier"`
	Windows     OPTWindows `json:"windows"`
	Train       OPTMetric  `json:"train"`
	Test        OPTMetric  `json:"test"`
	Full        OPTMetric  `json:"full"`
}

func (o *OPTData) GetSchema() string {
	return o.Schema
}

type RecencyData struct {
	Schema             string                        `json:"schema"`
	Category           Category                      `json:"category"`
	Tiers              []string                      `json:"tiers"`
	InitialTier        string                        `json:"initial_tier"`
	Windows            OPTWindows                    `json:"windows"`
	IdleDays           []int64                       `json:"idle_days"`
	MinObjectSizeBytes int64                         `json:"min_object_size_bytes"`
	Feasible           bool                          `json:"feasible"`
	Violation          float64                       `json:"violation"`
	FeasibleTest       bool                          `json:"feasible_test"`
	Train              WindowMetrics                 `json:"train"`
	Test               WindowMetrics                 `json:"test"`
	Transitions        map[string]int64              `json:"transitions"`
	FinalTierFraction  []float64                     `json:"final_tier_fraction"`
	ByClass            map[string]ClassWindowMetrics `json:"by_class"`
}

func (r *RecencyData) GetSchema() string {
	return r.Schema
}

// WriteJSON marshals v with indentation, writes to a temporary file in the same directory, and renames atomically.
func WriteJSON(path string, v interface{}) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("mkdir for %s: %w", path, err)
	}

	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal json for %s: %w", path, err)
	}
	data = append(data, '\n')

	tmpFile, err := os.CreateTemp(dir, fmt.Sprintf("%s.tmp.%d.*", filepath.Base(path), rand.Int64()))
	if err != nil {
		return fmt.Errorf("create temp file for %s: %w", path, err)
	}
	tmpName := tmpFile.Name()

	if _, err := tmpFile.Write(data); err != nil {
		tmpFile.Close()
		os.Remove(tmpName)
		return fmt.Errorf("write temp file for %s: %w", path, err)
	}
	if err := tmpFile.Close(); err != nil {
		os.Remove(tmpName)
		return fmt.Errorf("close temp file for %s: %w", path, err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("rename %s to %s: %w", tmpName, path, err)
	}
	return nil
}

// ReadJSON strictly decodes a JSON artifact, failing on missing required fields, nulls, unknown fields, trailing data, or schema/validation mismatch per FIX_v2 §7.1.
func ReadJSON(path string, v interface{}, expectedSchema string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if len(data) == 0 {
		return fmt.Errorf("read json %s: file is empty", path)
	}

	decRaw := json.NewDecoder(bytes.NewReader(data))
	decRaw.UseNumber()
	var rawTree any
	if err := decRaw.Decode(&rawTree); err != nil {
		return fmt.Errorf("decode json %s: %w", path, err)
	}
	if decRaw.More() {
		return fmt.Errorf("decode json %s: trailing data after JSON", path)
	}
	var extra any
	if err := decRaw.Decode(&extra); err != io.EOF {
		return fmt.Errorf("decode json %s: trailing data after JSON", path)
	}

	vType := reflect.TypeOf(v)
	if vType == nil || vType.Kind() != reflect.Pointer {
		return fmt.Errorf("v must be a pointer to struct, got %T", v)
	}

	if err := validatePresence(rawTree, vType.Elem(), "", false); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}

	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return fmt.Errorf("decode json %s: %w", path, err)
	}

	if expectedSchema != "" {
		if sh, ok := v.(interface{ GetSchema() string }); ok {
			if sh.GetSchema() != expectedSchema {
				return fmt.Errorf("schema mismatch in %s: expected %q, got %q", path, expectedSchema, sh.GetSchema())
			}
		}
	}

	if val, ok := v.(interface{ Validate() error }); ok {
		if err := val.Validate(); err != nil {
			return fmt.Errorf("validate %s: %w", path, err)
		}
	}

	return nil
}

func validatePresence(raw any, t reflect.Type, path string, nullable bool) error {
	if t.Kind() == reflect.Pointer {
		if raw == nil {
			if !nullable {
				return fmt.Errorf("%s: field cannot be null", path)
			}
			return nil
		}
		return validatePresence(raw, t.Elem(), path, false)
	}

	if t.Kind() == reflect.Struct {
		if raw == nil {
			if !nullable {
				return fmt.Errorf("%s: field cannot be null", path)
			}
			return nil
		}
		rawMap, ok := raw.(map[string]any)
		if !ok {
			return fmt.Errorf("%s: expected object, got %T", path, raw)
		}

		type fieldInfo struct {
			fType    reflect.Type
			nullable bool
		}
		fields := make(map[string]fieldInfo, t.NumField())
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			if !f.IsExported() {
				continue
			}
			tag := f.Tag.Get("json")
			if tag == "-" {
				continue
			}
			jsonName := strings.Split(tag, ",")[0]
			if jsonName == "" {
				jsonName = f.Name
			}
			isNullable := f.Tag.Get("nullable") == "true"
			fields[jsonName] = fieldInfo{
				fType:    f.Type,
				nullable: isNullable,
			}
		}

		// Unknown keys
		for k := range rawMap {
			if _, exists := fields[k]; !exists {
				childPath := k
				if path != "" {
					childPath = path + "." + k
				}
				return fmt.Errorf("%s: unknown field", childPath)
			}
		}

		// Required fields presence and non-null
		for jsonName, fi := range fields {
			childPath := jsonName
			if path != "" {
				childPath = path + "." + jsonName
			}
			val, exists := rawMap[jsonName]
			if !exists {
				return fmt.Errorf("%s: missing required field", childPath)
			}
			if val == nil {
				if !fi.nullable {
					return fmt.Errorf("%s: field cannot be null", childPath)
				}
				continue
			}
			if err := validatePresence(val, fi.fType, childPath, fi.nullable); err != nil {
				return err
			}
		}
		return nil
	}

	if t.Kind() == reflect.Slice {
		if t == reflect.TypeOf(json.RawMessage{}) {
			if raw == nil && !nullable {
				return fmt.Errorf("%s: field cannot be null", path)
			}
			return nil
		}
		if raw == nil {
			if !nullable {
				return fmt.Errorf("%s: field cannot be null", path)
			}
			return nil
		}
		rawSlice, ok := raw.([]any)
		if !ok {
			return fmt.Errorf("%s: expected array, got %T", path, raw)
		}
		elemType := t.Elem()
		elemNullable := (elemType.Kind() == reflect.Pointer || elemType.Kind() == reflect.Slice || elemType.Kind() == reflect.Map)
		for i, elemVal := range rawSlice {
			elemPath := fmt.Sprintf("%s[%d]", path, i)
			if elemVal == nil && !elemNullable {
				return fmt.Errorf("%s: element cannot be null", elemPath)
			}
			if elemVal != nil {
				if err := validatePresence(elemVal, elemType, elemPath, false); err != nil {
					return err
				}
			}
		}
		return nil
	}

	if t.Kind() == reflect.Map {
		if raw == nil {
			if !nullable {
				return fmt.Errorf("%s: field cannot be null", path)
			}
			return nil
		}
		rawMap, ok := raw.(map[string]any)
		if !ok {
			return fmt.Errorf("%s: expected object for map, got %T", path, raw)
		}
		valType := t.Elem()
		valNullable := (valType.Kind() == reflect.Pointer || valType.Kind() == reflect.Slice || valType.Kind() == reflect.Map)
		for k, mapVal := range rawMap {
			elemPath := fmt.Sprintf("%s[%s]", path, k)
			if mapVal == nil && !valNullable {
				return fmt.Errorf("%s: map value cannot be null", elemPath)
			}
			if mapVal != nil {
				if err := validatePresence(mapVal, valType, elemPath, false); err != nil {
					return err
				}
			}
		}
		return nil
	}

	if t.Kind() == reflect.Interface {
		if raw == nil && !nullable {
			return fmt.Errorf("%s: field cannot be null", path)
		}
		return nil
	}

	if raw == nil {
		if !nullable {
			return fmt.Errorf("%s: field cannot be null", path)
		}
	}
	return nil
}

// PaybackRow describes cost differences and payback period for a tier transition.
type PaybackRow struct {
	Category       string   `json:"category"`
	SizeBytes      int64    `json:"size_bytes"`
	From           string   `json:"from"`
	To             string   `json:"to"`
	MoveCost       float64  `json:"move_cost"`
	MoveCostPerGiB float64  `json:"move_cost_per_gib"`
	SavingPerDay   float64  `json:"saving_per_day"`
	PaybackDays    *float64 `json:"payback_days" nullable:"true"`
}

// PaybackData represents the payback/v2 artifact.
type PaybackData struct {
	Schema string       `json:"schema"`
	Rows   []PaybackRow `json:"rows"`
}

func (p *PaybackData) GetSchema() string {
	return p.Schema
}

type AccessesByWindow struct {
	Warmup int64 `json:"warmup"`
	Train  int64 `json:"train"`
	Test   int64 `json:"test"`
}

// TraceSummaryData represents the trace_summary/v2 artifact per FIX_v2 §7.3.
type TraceSummaryData struct {
	Schema           string           `json:"schema"`
	NObjects         int64            `json:"n_objects"`
	NDays            int64            `json:"n_days"`
	Windows          OPTWindows       `json:"windows"`
	TotalAccesses    int64            `json:"total_accesses"`
	AccessesByWindow AccessesByWindow `json:"accesses_by_window"`
	ClassCounts      map[string]int64 `json:"class_counts"`
	AccessesByClass  map[string]int64 `json:"accesses_by_class"`
	PutOnlyObjects   int64            `json:"put_only_objects"`
	MaxDailyCount    uint32           `json:"max_daily_count"`
}

func (t *TraceSummaryData) GetSchema() string {
	return t.Schema
}

type ViolatorItem struct {
	ID        string        `json:"id"`
	Violation float64       `json:"violation"`
	Train     WindowMetrics `json:"train"`
}

type StabilityStats struct {
	K        int      `json:"k"`
	Spearman *float64 `json:"spearman" nullable:"true"`
}

type ChosenGap struct {
	TrainTotal float64 `json:"train_total"`
	TestTotal  float64 `json:"test_total"`
}

// ProposalData represents the proposal/v2 artifact per FIX_v2 §7.2.
type ProposalData struct {
	Schema              string          `json:"schema"`
	Category            Category        `json:"category"`
	Status              string          `json:"status"`
	ChosenID            *string         `json:"chosen_id" nullable:"true"`
	Chosen              *CandidateB     `json:"chosen" nullable:"true"`
	BaselineID          string          `json:"baseline_id"`
	TopViolators        []ViolatorItem  `json:"top_violators"`
	Pareto              []string        `json:"pareto"`
	Stability           *StabilityStats `json:"stability"`
	ChosenGap           *ChosenGap      `json:"chosen_gap" nullable:"true"`
	TrainTiesWithChosen *int            `json:"train_ties_with_chosen" nullable:"true"`
}

func (p *ProposalData) GetSchema() string {
	return p.Schema
}

type ManifestInputItem struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
}

type AgentSnapshotFile struct {
	Src    string `json:"src"`
	Dst    string `json:"dst"`
	SHA256 string `json:"sha256"`
}

type AgentSnapshot struct {
	Schema      string              `json:"schema"`
	AgentCommit string              `json:"agent_commit"`
	Files       []AgentSnapshotFile `json:"files"`
}

// ManifestData represents the manifest/v3 artifact per FIX_v2 §7.5, FIX_v3 §7.1, §7.2.
type ManifestData struct {
	Schema                 string                       `json:"schema"`
	RunID                  string                       `json:"run_id"`
	SimulatorRevision      string                       `json:"simulator_revision"`
	VCSModified            *bool                        `json:"vcs_modified" nullable:"true"`
	GoVersion              string                       `json:"go_version"`
	Tiers                  []string                     `json:"tiers"`
	BaseDeferDays          int64                        `json:"base_defer_days"`
	BaseMaxEvalHorizonDays int64                        `json:"base_max_eval_horizon_days"`
	ExperimentResolved     json.RawMessage              `json:"experiment_resolved"`
	Inputs                 map[string]ManifestInputItem `json:"inputs"`
	AgentsnapSnapshot      AgentSnapshot                `json:"agentsnap_snapshot"`
	CostSource             string                       `json:"cost_source"`
	CostUnit               string                       `json:"cost_unit"`
	CostUnitNote           string                       `json:"cost_unit_note"`
	CostExample            bool                         `json:"cost_example"`
}

func (m *ManifestData) GetSchema() string {
	return m.Schema
}

// Artifact semantic validations per FIX_v2 §7.1

func validateCategory(c Category, prefix string) error {
	if c.SizeBytes < 1 {
		return fmt.Errorf("%s.size_bytes must be >= 1, got %d", prefix, c.SizeBytes)
	}
	if c.Name == "" {
		return fmt.Errorf("%s.name cannot be empty", prefix)
	}
	return nil
}

func validateTiersAndInitial(tiers []string, initialTier string, prefix string) (int, error) {
	T := len(tiers)
	if T < 2 {
		return 0, fmt.Errorf("%s.tiers must have >= 2 elements, got %d", prefix, T)
	}
	seen := make(map[string]bool, T)
	for i, t := range tiers {
		if t == "" {
			return 0, fmt.Errorf("%s.tiers[%d] cannot be empty", prefix, i)
		}
		if seen[t] {
			return 0, fmt.Errorf("%s.tiers has duplicate element %q", prefix, t)
		}
		seen[t] = true
	}
	if initialTier != tiers[0] {
		return 0, fmt.Errorf("%s.initial_tier %q must equal tiers[0] %q", prefix, initialTier, tiers[0])
	}
	return T, nil
}

func validateWindows(w OPTWindows, prefix string) error {
	if !(w.TrainStart < w.Split && w.Split < w.End) {
		return fmt.Errorf("%s: train_start=%d < split=%d < end=%d not satisfied", prefix, w.TrainStart, w.Split, w.End)
	}
	return nil
}

type MetricsLayer int

const (
	MetricsLayerA MetricsLayer = iota // tier_fraction has length T
	MetricsLayerB                     // tier_fraction must be null
)

// ValidateWindowMetrics checks dimension rules of FIX_v2 §7.1 for one window (FIX_v3 §7.3).
func ValidateWindowMetrics(w WindowMetrics, T int, layer MetricsLayer, path string) error {
	if len(w.ColdAccessRatio) != T-1 {
		return fmt.Errorf("%s.cold_access_ratio: length %d != T-1 (%d)", path, len(w.ColdAccessRatio), T-1)
	}
	if layer == MetricsLayerA {
		if len(w.TierFraction) != T {
			return fmt.Errorf("%s.tier_fraction: length %d != T (%d)", path, len(w.TierFraction), T)
		}
	} else {
		if w.TierFraction != nil {
			return fmt.Errorf("%s.tier_fraction: must be null for layer B", path)
		}
	}
	return nil
}

func validateCandidateA(c CandidateA, T int, prefix string) error {
	if c.MinObjectSizeBytes != 0 {
		return fmt.Errorf("%s.min_object_size_bytes: must be 0 for layer A, got %d", prefix, c.MinObjectSizeBytes)
	}
	expectedID := FormatCandidateID(c.Alpha, c.Theta, c.MinObjectSizeBytes)
	if c.ID != expectedID {
		return fmt.Errorf("%s.id %q does not match format %q", prefix, c.ID, expectedID)
	}
	if len(c.Theta) != T-1 {
		return fmt.Errorf("%s.theta length %d != T-1 (%d)", prefix, len(c.Theta), T-1)
	}
	for j, th := range c.Theta {
		if th <= 0 || math.IsNaN(th) || math.IsInf(th, 0) {
			return fmt.Errorf("%s.theta[%d] must be > 0 and finite, got %g", prefix, j, th)
		}
		if j > 0 && th >= c.Theta[j-1] {
			return fmt.Errorf("%s.theta not strictly decreasing at %d", prefix, j)
		}
	}
	if err := ValidateWindowMetrics(c.Train, T, MetricsLayerA, prefix+".train"); err != nil {
		return err
	}
	if err := ValidateWindowMetrics(c.Test, T, MetricsLayerA, prefix+".test"); err != nil {
		return err
	}
	return nil
}

func validateCandidateB(c CandidateB, T int, prefix string) error {
	expectedID := FormatCandidateID(c.Alpha, c.Theta, c.MinObjectSizeBytes)
	if c.ID != expectedID {
		return fmt.Errorf("%s.id %q does not match format %q", prefix, c.ID, expectedID)
	}
	if len(c.Theta) != T-1 {
		return fmt.Errorf("%s.theta length %d != T-1 (%d)", prefix, len(c.Theta), T-1)
	}
	for j, th := range c.Theta {
		if th <= 0 || math.IsNaN(th) || math.IsInf(th, 0) {
			return fmt.Errorf("%s.theta[%d] must be > 0 and finite, got %g", prefix, j, th)
		}
		if j > 0 && th >= c.Theta[j-1] {
			return fmt.Errorf("%s.theta not strictly decreasing at %d", prefix, j)
		}
	}
	if err := ValidateWindowMetrics(c.Train, T, MetricsLayerB, prefix+".train"); err != nil {
		return err
	}
	if err := ValidateWindowMetrics(c.Test, T, MetricsLayerB, prefix+".test"); err != nil {
		return err
	}
	if err := ValidateWindowMetrics(c.LayerA.Train, T, MetricsLayerA, prefix+".layer_a.train"); err != nil {
		return err
	}
	if err := ValidateWindowMetrics(c.LayerA.Test, T, MetricsLayerA, prefix+".layer_a.test"); err != nil {
		return err
	}
	var classes []string
	for cls := range c.ByClass {
		classes = append(classes, cls)
	}
	sort.Strings(classes)
	for _, cls := range classes {
		cw := c.ByClass[cls]
		if err := ValidateWindowMetrics(cw.Train, T, MetricsLayerB, fmt.Sprintf("%s.by_class[%s].train", prefix, cls)); err != nil {
			return err
		}
		if err := ValidateWindowMetrics(cw.Test, T, MetricsLayerB, fmt.Sprintf("%s.by_class[%s].test", prefix, cls)); err != nil {
			return err
		}
	}
	return nil
}

func (o *OPTData) Validate() error {
	if o.Schema != SchemaOptV3 {
		return fmt.Errorf("schema mismatch: got %q, expected %q", o.Schema, SchemaOptV3)
	}
	if err := validateCategory(o.Category, "category"); err != nil {
		return err
	}
	if _, err := validateTiersAndInitial(o.Tiers, o.InitialTier, "root"); err != nil {
		return err
	}
	if err := validateWindows(o.Windows, "windows"); err != nil {
		return err
	}
	return nil
}

func (s *SweepData) Validate() error {
	if s.Schema != SchemaSweepV3 {
		return fmt.Errorf("schema mismatch: got %q, expected %q", s.Schema, SchemaSweepV3)
	}
	if err := validateCategory(s.Category, "category"); err != nil {
		return err
	}
	T, err := validateTiersAndInitial(s.Tiers, s.InitialTier, "root")
	if err != nil {
		return err
	}
	if err := validateWindows(s.Windows, "windows"); err != nil {
		return err
	}
	for i, a := range s.Alphas {
		prefix := fmt.Sprintf("alphas[%d]", i)
		if err := validateCandidateA(a.BestUnconstrained, T, prefix+".best_unconstrained"); err != nil {
			return err
		}
		for k, kept := range a.Kept {
			if err := validateCandidateA(kept, T, fmt.Sprintf("%s.kept[%d]", prefix, k)); err != nil {
				return err
			}
		}
	}
	for i, tk := range s.TopK {
		if err := validateCandidateA(tk, T, fmt.Sprintf("top_k[%d]", i)); err != nil {
			return err
		}
	}
	return nil
}

func (f *FullData) Validate() error {
	if f.Schema != SchemaFullV3 {
		return fmt.Errorf("schema mismatch: got %q, expected %q", f.Schema, SchemaFullV3)
	}
	if err := validateCategory(f.Category, "category"); err != nil {
		return err
	}
	T, err := validateTiersAndInitial(f.Tiers, f.InitialTier, "root")
	if err != nil {
		return err
	}
	if err := validateWindows(f.Windows, "windows"); err != nil {
		return err
	}
	for i, c := range f.Candidates {
		prefix := fmt.Sprintf("candidates[%d](%s)", i, c.ID)
		if err := validateCandidateB(c, T, prefix); err != nil {
			return err
		}
	}
	return nil
}

func (r *RecencyData) Validate() error {
	if r.Schema != SchemaRecencyV1 {
		return fmt.Errorf("schema mismatch: got %q, expected %q", r.Schema, SchemaRecencyV1)
	}
	if err := validateCategory(r.Category, "category"); err != nil {
		return err
	}
	T, err := validateTiersAndInitial(r.Tiers, r.InitialTier, "root")
	if err != nil {
		return err
	}
	if err := validateWindows(r.Windows, "windows"); err != nil {
		return err
	}
	if len(r.IdleDays) != T-1 {
		return fmt.Errorf("idle_days length %d != T-1 (%d)", len(r.IdleDays), T-1)
	}
	for i, d := range r.IdleDays {
		if d < 2 || d > 36500 {
			return fmt.Errorf("idle_days[%d] = %d out of valid range [2, 36500]", i, d)
		}
		if i > 0 && d <= r.IdleDays[i-1] {
			return fmt.Errorf("idle_days not strictly increasing at index %d: %d <= %d", i, d, r.IdleDays[i-1])
		}
	}
	if r.MinObjectSizeBytes < 0 {
		return fmt.Errorf("min_object_size_bytes cannot be negative (%d)", r.MinObjectSizeBytes)
	}
	if len(r.FinalTierFraction) != T {
		return fmt.Errorf("final_tier_fraction length %d != T (%d)", len(r.FinalTierFraction), T)
	}
	if err := validateRecencyWindowMetrics(r.Train, T, "train"); err != nil {
		return err
	}
	if err := validateRecencyWindowMetrics(r.Test, T, "test"); err != nil {
		return err
	}
	var classes []string
	for cls := range r.ByClass {
		classes = append(classes, cls)
	}
	sort.Strings(classes)
	for _, cls := range classes {
		cw := r.ByClass[cls]
		if err := validateRecencyWindowMetrics(cw.Train, T, fmt.Sprintf("by_class[%s].train", cls)); err != nil {
			return err
		}
		if err := validateRecencyWindowMetrics(cw.Test, T, fmt.Sprintf("by_class[%s].test", cls)); err != nil {
			return err
		}
	}
	return nil
}

func validateRecencyWindowMetrics(w WindowMetrics, T int, path string) error {
	if len(w.ColdAccessRatio) != T-1 {
		return fmt.Errorf("%s.cold_access_ratio: length %d != T-1 (%d)", path, len(w.ColdAccessRatio), T-1)
	}
	if w.TierFraction != nil {
		return fmt.Errorf("%s.tier_fraction: must be null for recency", path)
	}
	if w.Eval != 0 {
		return fmt.Errorf("%s.eval: must be 0 for recency, got %g", path, w.Eval)
	}
	if w.EvalJobs != 0 {
		return fmt.Errorf("%s.eval_jobs: must be 0 for recency, got %d", path, w.EvalJobs)
	}
	return nil
}

func (p *ProposalData) Validate() error {
	if p.Schema != SchemaProposalV2 {
		return fmt.Errorf("schema mismatch: got %q, expected %q", p.Schema, SchemaProposalV2)
	}
	if err := validateCategory(p.Category, "category"); err != nil {
		return err
	}
	if p.Status != "FEASIBLE" && p.Status != "NO_FEASIBLE_CANDIDATE" {
		return fmt.Errorf("status must be FEASIBLE or NO_FEASIBLE_CANDIDATE, got %q", p.Status)
	}
	if p.Status == "FEASIBLE" {
		if p.ChosenID == nil || p.Chosen == nil {
			return fmt.Errorf("chosen_id and chosen must be non-null when status is FEASIBLE")
		}
		if p.Chosen.ID != *p.ChosenID {
			return fmt.Errorf("chosen.id %q != chosen_id %q", p.Chosen.ID, *p.ChosenID)
		}
		T := len(p.Chosen.Theta) + 1
		if err := validateCandidateB(*p.Chosen, T, "chosen"); err != nil {
			return err
		}
	} else {
		if p.ChosenID != nil || p.Chosen != nil || p.ChosenGap != nil {
			return fmt.Errorf("chosen fields must be null when status is NO_FEASIBLE_CANDIDATE")
		}
	}
	return nil
}

func (p *PaybackData) Validate() error {
	if p.Schema != SchemaPaybackV2 {
		return fmt.Errorf("schema mismatch: got %q, expected %q", p.Schema, SchemaPaybackV2)
	}
	for i, r := range p.Rows {
		prefix := fmt.Sprintf("rows[%d]", i)
		if r.Category == "" {
			return fmt.Errorf("%s.category cannot be empty", prefix)
		}
		if r.SizeBytes < 1 {
			return fmt.Errorf("%s.size_bytes must be >= 1, got %d", prefix, r.SizeBytes)
		}
		if r.From == "" || r.To == "" || r.From == r.To {
			return fmt.Errorf("%s: invalid transition pair from=%q to=%q", prefix, r.From, r.To)
		}
	}
	return nil
}

func (t *TraceSummaryData) Validate() error {
	if t.Schema != SchemaTraceSummaryV2 {
		return fmt.Errorf("schema mismatch: got %q, expected %q", t.Schema, SchemaTraceSummaryV2)
	}
	if t.NObjects < 1 {
		return fmt.Errorf("n_objects must be >= 1, got %d", t.NObjects)
	}
	if t.NDays < 1 {
		return fmt.Errorf("n_days must be >= 1, got %d", t.NDays)
	}
	if err := validateWindows(t.Windows, "windows"); err != nil {
		return err
	}
	var sumClass int64
	for _, cnt := range t.ClassCounts {
		sumClass += cnt
	}
	if sumClass != t.NObjects {
		return fmt.Errorf("sum(class_counts)=%d != n_objects=%d", sumClass, t.NObjects)
	}
	var sumAccess int64
	for _, cnt := range t.AccessesByClass {
		sumAccess += cnt
	}
	if sumAccess != t.TotalAccesses {
		return fmt.Errorf("sum(accesses_by_class)=%d != total_accesses=%d", sumAccess, t.TotalAccesses)
	}
	winSum := t.AccessesByWindow.Warmup + t.AccessesByWindow.Train + t.AccessesByWindow.Test
	if winSum != t.TotalAccesses {
		return fmt.Errorf("warmup+train+test=%d != total_accesses=%d", winSum, t.TotalAccesses)
	}
	return nil
}

func isLowerHex(s string, length int) bool {
	if len(s) != length {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

// ResolvedExperiment parses experiment_resolved with the experiment loader rules (FIX_v3 §7.1).
func (m *ManifestData) ResolvedExperiment() (*config.Experiment, error) {
	exp, err := config.Parse([]byte(m.ExperimentResolved), "manifest.json")
	if err != nil {
		return nil, fmt.Errorf("experiment_resolved: %w", err)
	}
	if exp.Trace != "" && !filepath.IsAbs(exp.Trace) {
		return nil, fmt.Errorf("experiment_resolved.trace: path not absolute: %s", exp.Trace)
	}
	if exp.GeneratorConfig != "" && !filepath.IsAbs(exp.GeneratorConfig) {
		return nil, fmt.Errorf("experiment_resolved.generator_config: path not absolute: %s", exp.GeneratorConfig)
	}
	if exp.Cost != "" && !filepath.IsAbs(exp.Cost) {
		return nil, fmt.Errorf("experiment_resolved.cost: path not absolute: %s", exp.Cost)
	}
	if exp.BasePolicy != "" && !filepath.IsAbs(exp.BasePolicy) {
		return nil, fmt.Errorf("experiment_resolved.base_policy: path not absolute: %s", exp.BasePolicy)
	}
	return exp, nil
}

func (m *ManifestData) Validate() error {
	if m.Schema != SchemaManifestV3 {
		return fmt.Errorf("schema mismatch: got %q, expected %q", m.Schema, SchemaManifestV3)
	}
	if len(m.Tiers) < 2 {
		return fmt.Errorf("tiers must have >= 2 elements, got %d", len(m.Tiers))
	}
	reqInputs := []string{"experiment", "cost", "base_policy", "trace", "trace_meta"}
	for _, req := range reqInputs {
		if _, exists := m.Inputs[req]; !exists {
			return fmt.Errorf("inputs[%q]: missing required input", req)
		}
	}
	if _, err := m.ResolvedExperiment(); err != nil {
		return err
	}
	if m.AgentsnapSnapshot.Schema != "rgw-tiering-algo/agentsnap/v1" {
		return fmt.Errorf("agentsnap_snapshot.schema: got %q, expected %q", m.AgentsnapSnapshot.Schema, "rgw-tiering-algo/agentsnap/v1")
	}
	if !isLowerHex(m.AgentsnapSnapshot.AgentCommit, 40) {
		return fmt.Errorf("agentsnap_snapshot.agent_commit: invalid")
	}
	if len(m.AgentsnapSnapshot.Files) < 1 {
		return fmt.Errorf("agentsnap_snapshot.files: must have >= 1 element")
	}
	for i, f := range m.AgentsnapSnapshot.Files {
		if f.Src == "" {
			return fmt.Errorf("agentsnap_snapshot.files[%d].src: cannot be empty", i)
		}
		if f.Dst == "" {
			return fmt.Errorf("agentsnap_snapshot.files[%d].dst: cannot be empty", i)
		}
		if !isLowerHex(f.SHA256, 64) {
			return fmt.Errorf("agentsnap_snapshot.files[%d].sha256: invalid", i)
		}
	}
	return nil
}
