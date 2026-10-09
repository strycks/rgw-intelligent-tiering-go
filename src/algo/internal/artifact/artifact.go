// Package artifact manages typed input and output JSON artifacts for the tiering simulator.
// Spec reference: docs/PLANS/algo/FIX_v1.md §9.5, §10, docs/PLANS/algo/FIX_v2.md §7.1, §7.2
// Key Invariant: Typed schemas; fail-closed on unknown fields and trailing data; atomic file writes.
// Boundary: Simulation pipeline artifact reading, writing, and schema validation.

package artifact

import (
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"strings"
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
)

// Category describes a fixed size evaluation tier per FIX_v2 §7.2.
type Category struct {
	Name      string `json:"name"`
	SizeBytes int64  `json:"size_bytes"`
}

// OPTWindows represents window boundaries in opt.json.

// WindowMetrics holds all metrics for a single simulation window.
type WindowMetrics struct {
	Total           float64          `json:"total"`
	Storage         float64          `json:"storage"`
	Access          float64          `json:"access"`
	Move            float64          `json:"move"`
	Eval            float64          `json:"eval"`
	ColdAccessRatio []float64        `json:"cold_access_ratio"`
	MeanLatencyMs   float64          `json:"mean_latency_ms"`
	Transitions     map[string]int64 `json:"transitions"`
	EvalJobs        int64            `json:"eval_jobs"`
	TierFraction    []float64        `json:"tier_fraction"`
	RatioToOpt      *float64         `json:"ratio_to_opt"`
}

// CandidateA represents a evaluated threshold candidate from Layer A.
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

// OPTData represents the opt/v2 artifact.

// ThetaGridArtifact stores the evaluated theta grid configuration and computed values.
type ThetaGridArtifact struct {
	Min       float64   `json:"min"`
	Max       float64   `json:"max"`
	RelStep   float64   `json:"rel_step"`
	MaxPoints int       `json:"max_points"`
	Extra     []float64 `json:"extra"`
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

// SweepData represents the sweep/v2 artifact.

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
		_ = tmpFile.Close()
		_ = os.Remove(tmpName)
		return fmt.Errorf("write temp file for %s: %w", path, err)
	}
	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("close temp file for %s: %w", path, err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("rename %s to %s: %w", tmpName, path, err)
	}
	return nil
}

// ReadJSON strictly decodes a JSON artifact, failing on unknown fields, trailing data, or schema mismatch.
func ReadJSON(path string, v interface{}, expectedSchema string) error {
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("read json %s: %w", path, err)
	}
	defer f.Close()

	fi, err := f.Stat()
	if err != nil {
		return fmt.Errorf("stat json %s: %w", path, err)
	}
	if fi.Size() == 0 {
		return fmt.Errorf("read json %s: file is empty", path)
	}

	dec := json.NewDecoder(f)
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return fmt.Errorf("decode json %s: %w", path, err)
	}

	var trailing json.RawMessage
	if err := dec.Decode(&trailing); err != io.EOF {
		return fmt.Errorf("decode json %s: trailing data after JSON", path)
	}

	if expectedSchema != "" {
		if sh, ok := v.(interface{ GetSchema() string }); ok {
			if sh.GetSchema() != expectedSchema {
				return fmt.Errorf("schema mismatch in %s: expected %q, got %q", path, expectedSchema, sh.GetSchema())
			}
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

// PaybackData represents the payback/v1 artifact.
type PaybackData struct {
	Schema string       `json:"schema"`
	Rows   []PaybackRow `json:"rows"`
}

func (p *PaybackData) GetSchema() string {
	return p.Schema
}

type SizePercentiles struct {
	P50 int64 `json:"p50"`
	P90 int64 `json:"p90"`
	P99 int64 `json:"p99"`
	Max int64 `json:"max"`
}

type SizeBuckets struct {
	Lt128KiB             int64 `json:"lt_128kib"`
	Between128KiBAnd1MiB int64 `json:"between_128kib_and_1mib"`
	Gte1MiB              int64 `json:"gte_1mib"`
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

// ManifestData represents the manifest/v3 artifact per FIX_v2 §7.5.
type ManifestData struct {
	Schema                 string                       `json:"schema"`
	RunID                  string                       `json:"run_id"`
	SimulatorRevision      string                       `json:"simulator_revision"`
	VCSModified            *bool                        `json:"vcs_modified" nullable:"true"`
	GoVersion              string                       `json:"go_version"`
	Tiers                  []string                     `json:"tiers"`
	BaseDeferDays          int64                        `json:"base_defer_days"`
	BaseMaxEvalHorizonDays int64                        `json:"base_max_eval_horizon_days"`
	ExperimentResolved     interface{}                  `json:"experiment_resolved"`
	Inputs                 map[string]ManifestInputItem `json:"inputs"`
	AgentsnapSnapshot      json.RawMessage              `json:"agentsnap_snapshot"`
	CostSource             string                       `json:"cost_source"`
	CostUnit               string                       `json:"cost_unit"`
	CostUnitNote           string                       `json:"cost_unit_note"`
	CostExample            bool                         `json:"cost_example"`
}

func (m *ManifestData) GetSchema() string {
	return m.Schema
}
