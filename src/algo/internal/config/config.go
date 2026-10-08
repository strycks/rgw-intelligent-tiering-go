// Package config handles fail-closed parsing and validation for experiment specifications.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §9.2, §13.2, docs/PLANS/algo/FIX_v1.md §5.2
// Key Invariant: Fail-closed validation; unknown fields rejected; mutual exclusivity enforced.
// Boundary: Configuration ingestion and schema validation for the tiering simulator pipeline.

package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"

	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/policy"
	"github.com/strycks/rgw-tiering-algo/internal/trace"
)

const ExpectedSchema = "rgw-tiering-algo/experiment/v2"

var (
	ErrInvalidConfig = errors.New("invalid experiment configuration")
)

type ConstraintConfig struct {
	Metric   string  `json:"metric"`
	TierFrom string  `json:"tier_from,omitempty"`
	Max      float64 `json:"max"`
}

type ObjectiveConfig struct {
	Minimize    string             `json:"minimize"`
	Constraints []ConstraintConfig `json:"constraints"`
}

type ThetaGridConfig struct {
	Min       float64   `json:"min"`
	Max       float64   `json:"max"`
	RelStep   float64   `json:"rel_step"`
	MaxPoints int       `json:"max_points"`
	Extra     []float64 `json:"extra,omitempty"`
}

type CDConfig struct {
	Restarts  int    `json:"restarts"`
	MaxRounds int    `json:"max_rounds"`
	Seed      uint64 `json:"seed"`
}

type Experiment struct {
	Schema                  string          `json:"schema"`
	Trace                   string          `json:"trace,omitempty"`
	GeneratorConfig         string          `json:"generator_config,omitempty"`
	Cost                    string          `json:"cost"`
	BasePolicy              string          `json:"base_policy"`
	DaySeconds              int64           `json:"day_seconds"`
	WarmupDays              int64           `json:"warmup_days"`
	TrainFraction           float64         `json:"train_fraction,omitempty"`
	SplitDay                int64           `json:"split_day,omitempty"`
	HasSplitDay             bool            `json:"-"`
	Objective               ObjectiveConfig `json:"objective"`
	AlphaGrid               []float64       `json:"alpha_grid"`
	RefineRounds            int             `json:"refine_rounds"`
	RefineTop               int             `json:"refine_top"`
	RefinePoints            int             `json:"refine_points"`
	ThetaGrid               ThetaGridConfig `json:"theta_grid"`
	KPerAlpha               int             `json:"k_per_alpha"`
	TopK                    int             `json:"top_k"`
	MinObjectSizeCandidates []int64         `json:"min_object_size_candidates"`
	CD                      CDConfig        `json:"cd"`
	Workers                 int             `json:"workers"`
	MaxObjects              int             `json:"max_objects"`
	MaxRecords              int             `json:"max_records"`
	MaxObjectDays           int64           `json:"max_object_days"`

	// Resolved absolute paths
	Dir               string `json:"-"`
	ResolvedTrace     string `json:"-"`
	ResolvedGenConfig string `json:"-"`
	ResolvedCost      string `json:"-"`
	ResolvedBasePol   string `json:"-"`
}

type Windows struct {
	Start      int64
	TrainStart int64
	Split      int64
	End        int64
}

// Windows computes trainStart, split, and end window boundaries per FIX_v1 §5.2.
func (exp *Experiment) Windows(meta trace.Meta) (Windows, error) {
	if exp.HasSplitDay && exp.TrainFraction > 0 {
		return Windows{}, fmt.Errorf("train_fraction and split_day cannot both be specified")
	}
	if !exp.HasSplitDay && exp.TrainFraction <= 0 {
		return Windows{}, fmt.Errorf("must specify either train_fraction or split_day")
	}
	trainStart := meta.StartDay + exp.WarmupDays
	end := meta.StartDay + meta.NDays
	var split int64
	if exp.HasSplitDay {
		split = exp.SplitDay
	} else {
		split = trainStart + int64(math.Floor(float64(end-trainStart)*exp.TrainFraction))
	}

	if !(meta.StartDay <= trainStart && trainStart < split && split < end) {
		return Windows{}, fmt.Errorf("invalid windows: start=%d <= trainStart=%d < split=%d < end=%d not satisfied",
			meta.StartDay, trainStart, split, end)
	}

	return Windows{
		Start:      meta.StartDay,
		TrainStart: trainStart,
		Split:      split,
		End:        end,
	}, nil
}

type ResolvedConstraint struct {
	Metric      string
	TierFrom    string
	TierFromIdx int
	Max         float64
}

type ResolvedObjective struct {
	Minimize    string
	Constraints []ResolvedConstraint
}

// ResolveObjective validates and resolves constraints against base policy per FIX_v1 §5.2.
func ResolveObjective(exp *Experiment, pol policy.Policy) (ResolvedObjective, error) {
	if exp.Objective.Minimize != "total_cost" {
		return ResolvedObjective{}, fmt.Errorf("objective minimize must be 'total_cost', got %q", exp.Objective.Minimize)
	}

	tierMap := make(map[string]int)
	for i, t := range pol.Tiers {
		tierMap[t.StorageClass] = i
	}

	var resolved []ResolvedConstraint
	for _, c := range exp.Objective.Constraints {
		rc := ResolvedConstraint{
			Metric: c.Metric,
			Max:    c.Max,
		}
		if c.Metric == "cold_access_ratio" {
			idx, ok := tierMap[c.TierFrom]
			if !ok {
				return ResolvedObjective{}, fmt.Errorf("constraint cold_access_ratio tier_from %q not in policy tiers", c.TierFrom)
			}
			if idx < 1 || idx >= len(pol.Tiers) {
				return ResolvedObjective{}, fmt.Errorf("constraint cold_access_ratio tier_from %q must be in 1..%d, got index %d",
					c.TierFrom, len(pol.Tiers)-1, idx)
			}
			rc.TierFrom = c.TierFrom
			rc.TierFromIdx = idx
		} else if c.Metric == "mean_latency_ms" {
			if strings.TrimSpace(c.TierFrom) != "" {
				return ResolvedObjective{}, fmt.Errorf("constraint mean_latency_ms must not have tier_from")
			}
		}
		resolved = append(resolved, rc)
	}

	return ResolvedObjective{
		Minimize:    exp.Objective.Minimize,
		Constraints: resolved,
	}, nil
}

// Load loads and strictly validates an experiment.json file.
func Load(path string) (*Experiment, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read experiment file: %w", err)
	}
	return Parse(data, path)
}

// Parse parses and strictly validates experiment JSON bytes.
func Parse(data []byte, path string) (*Experiment, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()

	var raw map[string]any
	if err := dec.Decode(&raw); err != nil {
		return nil, fmt.Errorf("%w: invalid json: %v", ErrInvalidConfig, err)
	}

	if dec.More() {
		return nil, fmt.Errorf("%w: trailing data", ErrInvalidConfig)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, fmt.Errorf("%w: trailing data", ErrInvalidConfig)
	}

	// 1. Check nulls anywhere
	if err := checkNoNulls(raw, "$"); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}

	// 2. Validate raw keys
	allowedRoot := map[string]bool{
		"schema": true, "trace": true, "generator_config": true, "cost": true,
		"base_policy": true, "day_seconds": true, "warmup_days": true,
		"train_fraction": true, "split_day": true, "objective": true,
		"alpha_grid": true, "refine_rounds": true, "refine_top": true,
		"refine_points": true, "theta_grid": true, "k_per_alpha": true,
		"top_k": true, "min_object_size_candidates": true, "cd": true,
		"workers": true, "max_objects": true, "max_records": true,
		"max_object_days": true,
	}
	for k := range raw {
		if !allowedRoot[k] {
			return nil, fmt.Errorf("%w: unknown root key %q", ErrInvalidConfig, k)
		}
	}

	// Check required presence
	reqRoot := []string{
		"schema", "cost", "base_policy", "day_seconds", "warmup_days",
		"objective", "alpha_grid", "refine_rounds", "refine_top", "refine_points",
		"theta_grid", "k_per_alpha", "top_k", "min_object_size_candidates",
		"cd", "workers", "max_objects", "max_records", "max_object_days",
	}
	for _, req := range reqRoot {
		if _, ok := raw[req]; !ok {
			return nil, fmt.Errorf("%w: missing required key %q", ErrInvalidConfig, req)
		}
	}

	// Mutual exclusivity by presence
	_, hasTrace := raw["trace"]
	_, hasGen := raw["generator_config"]
	if hasTrace == hasGen {
		return nil, fmt.Errorf("%w: exactly one of 'trace' or 'generator_config' must be present", ErrInvalidConfig)
	}

	_, hasFrac := raw["train_fraction"]
	_, hasSplitDay := raw["split_day"]
	if hasFrac == hasSplitDay {
		return nil, fmt.Errorf("%w: exactly one of 'train_fraction' or 'split_day' must be present", ErrInvalidConfig)
	}

	// Check theta_grid raw
	rawTG, ok := raw["theta_grid"].(map[string]any)
	if !ok {
		return nil, fmt.Errorf("%w: theta_grid must be object", ErrInvalidConfig)
	}
	allowedTG := map[string]bool{"min": true, "max": true, "rel_step": true, "max_points": true, "extra": true}
	for k := range rawTG {
		if !allowedTG[k] {
			return nil, fmt.Errorf("%w: unknown theta_grid key %q", ErrInvalidConfig, k)
		}
	}
	for _, req := range []string{"min", "max", "rel_step", "max_points"} {
		if _, ok := rawTG[req]; !ok {
			return nil, fmt.Errorf("%w: missing theta_grid key %q", ErrInvalidConfig, req)
		}
	}

	// Check objective raw
	rawObj, ok := raw["objective"].(map[string]any)
	if !ok {
		return nil, fmt.Errorf("%w: objective must be object", ErrInvalidConfig)
	}
	allowedObj := map[string]bool{"minimize": true, "constraints": true}
	for k := range rawObj {
		if !allowedObj[k] {
			return nil, fmt.Errorf("%w: unknown objective key %q", ErrInvalidConfig, k)
		}
	}
	if _, ok := rawObj["minimize"]; !ok {
		return nil, fmt.Errorf("%w: objective missing 'minimize'", ErrInvalidConfig)
	}
	if _, ok := rawObj["constraints"]; !ok {
		return nil, fmt.Errorf("%w: objective missing 'constraints'", ErrInvalidConfig)
	}

	// 3. Strict unmarshal
	decStrict := json.NewDecoder(bytes.NewReader(data))
	decStrict.DisallowUnknownFields()
	var exp Experiment
	if err := decStrict.Decode(&exp); err != nil {
		return nil, fmt.Errorf("%w: parse error: %v", ErrInvalidConfig, err)
	}
	exp.HasSplitDay = hasSplitDay

	if err := exp.Validate(); err != nil {
		return nil, err
	}

	dir := filepath.Dir(path)
	exp.Dir = dir
	if exp.Trace != "" {
		if filepath.IsAbs(exp.Trace) {
			exp.ResolvedTrace = exp.Trace
		} else {
			exp.ResolvedTrace = filepath.Join(dir, exp.Trace)
		}
	}
	if exp.GeneratorConfig != "" {
		if filepath.IsAbs(exp.GeneratorConfig) {
			exp.ResolvedGenConfig = exp.GeneratorConfig
		} else {
			exp.ResolvedGenConfig = filepath.Join(dir, exp.GeneratorConfig)
		}
	}
	if filepath.IsAbs(exp.Cost) {
		exp.ResolvedCost = exp.Cost
	} else {
		exp.ResolvedCost = filepath.Join(dir, exp.Cost)
	}
	if filepath.IsAbs(exp.BasePolicy) {
		exp.ResolvedBasePol = exp.BasePolicy
	} else {
		exp.ResolvedBasePol = filepath.Join(dir, exp.BasePolicy)
	}

	return &exp, nil
}

func checkNoNulls(v any, path string) error {
	switch val := v.(type) {
	case nil:
		return fmt.Errorf("field %s cannot be null", path)
	case map[string]any:
		for k, child := range val {
			if child == nil {
				return fmt.Errorf("field %s.%s cannot be null", path, k)
			}
			if err := checkNoNulls(child, path+"."+k); err != nil {
				return err
			}
		}
	case []any:
		for i, child := range val {
			if child == nil {
				return fmt.Errorf("element %s[%d] cannot be null", path, i)
			}
			if err := checkNoNulls(child, fmt.Sprintf("%s[%d]", path, i)); err != nil {
				return err
			}
		}
	}
	return nil
}

// Validate performs fail-closed verification of configuration properties.
func (exp *Experiment) Validate() error {
	if exp.Schema != ExpectedSchema {
		return fmt.Errorf("%w: invalid schema %q, expected %q", ErrInvalidConfig, exp.Schema, ExpectedSchema)
	}

	if exp.Trace != "" && exp.GeneratorConfig != "" {
		return fmt.Errorf("%w: cannot specify both trace and generator_config", ErrInvalidConfig)
	}
	if exp.Trace == "" && exp.GeneratorConfig == "" {
		return fmt.Errorf("%w: either trace or generator_config must be specified", ErrInvalidConfig)
	}

	if strings.TrimSpace(exp.Cost) == "" {
		return fmt.Errorf("%w: cost must be non-empty", ErrInvalidConfig)
	}
	if strings.TrimSpace(exp.BasePolicy) == "" {
		return fmt.Errorf("%w: base_policy must be non-empty", ErrInvalidConfig)
	}

	if exp.DaySeconds <= 0 {
		return fmt.Errorf("%w: day_seconds must be positive, got %d", ErrInvalidConfig, exp.DaySeconds)
	}
	if exp.WarmupDays < 0 {
		return fmt.Errorf("%w: warmup_days cannot be negative, got %d", ErrInvalidConfig, exp.WarmupDays)
	}

	if !exp.HasSplitDay {
		if exp.TrainFraction <= 0 || exp.TrainFraction >= 1.0 || math.IsNaN(exp.TrainFraction) || math.IsInf(exp.TrainFraction, 0) {
			return fmt.Errorf("%w: train_fraction must be in (0, 1), got %v", ErrInvalidConfig, exp.TrainFraction)
		}
	} else {
		if exp.SplitDay < 0 {
			return fmt.Errorf("%w: split_day cannot be negative, got %d", ErrInvalidConfig, exp.SplitDay)
		}
	}

	// Objective
	if exp.Objective.Minimize != "total_cost" {
		return fmt.Errorf("%w: objective minimize must be 'total_cost', got %q", ErrInvalidConfig, exp.Objective.Minimize)
	}
	for _, c := range exp.Objective.Constraints {
		if c.Metric != "cold_access_ratio" && c.Metric != "mean_latency_ms" {
			return fmt.Errorf("%w: unknown constraint metric %q", ErrInvalidConfig, c.Metric)
		}
		if c.Max <= 0 || math.IsNaN(c.Max) || math.IsInf(c.Max, 0) {
			return fmt.Errorf("%w: constraint max must be positive finite number, got %v", ErrInvalidConfig, c.Max)
		}
		if c.Metric == "cold_access_ratio" && strings.TrimSpace(c.TierFrom) == "" {
			return fmt.Errorf("%w: cold_access_ratio constraint requires tier_from", ErrInvalidConfig)
		}
		if c.Metric == "mean_latency_ms" && strings.TrimSpace(c.TierFrom) != "" {
			return fmt.Errorf("%w: mean_latency_ms constraint must not have tier_from", ErrInvalidConfig)
		}
	}

	// Alpha grid
	if len(exp.AlphaGrid) == 0 {
		return fmt.Errorf("%w: alpha_grid cannot be empty", ErrInvalidConfig)
	}
	for _, a := range exp.AlphaGrid {
		if a <= 0 || a >= 1.0 || math.IsNaN(a) || math.IsInf(a, 0) {
			return fmt.Errorf("%w: alpha grid value %v must be in (0, 1)", ErrInvalidConfig, a)
		}
	}

	if exp.RefineRounds < 0 {
		return fmt.Errorf("%w: refine_rounds cannot be negative, got %d", ErrInvalidConfig, exp.RefineRounds)
	}
	if exp.RefineTop < 1 {
		return fmt.Errorf("%w: refine_top must be >= 1, got %d", ErrInvalidConfig, exp.RefineTop)
	}
	if exp.RefinePoints < 1 {
		return fmt.Errorf("%w: refine_points must be >= 1, got %d", ErrInvalidConfig, exp.RefinePoints)
	}

	// Theta grid
	tg := exp.ThetaGrid
	if tg.Min <= 0 || math.IsNaN(tg.Min) || math.IsInf(tg.Min, 0) {
		return fmt.Errorf("%w: theta_grid.min must be positive finite number, got %v", ErrInvalidConfig, tg.Min)
	}
	if tg.Max <= tg.Min || math.IsNaN(tg.Max) || math.IsInf(tg.Max, 0) {
		return fmt.Errorf("%w: theta_grid.max must be greater than min, got max=%v, min=%v", ErrInvalidConfig, tg.Max, tg.Min)
	}
	if tg.RelStep <= 0 || math.IsNaN(tg.RelStep) || math.IsInf(tg.RelStep, 0) {
		return fmt.Errorf("%w: theta_grid.rel_step must be positive, got %v", ErrInvalidConfig, tg.RelStep)
	}
	if tg.MaxPoints < 2 {
		return fmt.Errorf("%w: theta_grid.max_points must be >= 2, got %d", ErrInvalidConfig, tg.MaxPoints)
	}
	for _, ex := range tg.Extra {
		if ex <= 0 || math.IsNaN(ex) || math.IsInf(ex, 0) {
			return fmt.Errorf("%w: theta_grid extra point %v must be positive finite", ErrInvalidConfig, ex)
		}
	}

	if exp.KPerAlpha < 1 {
		return fmt.Errorf("%w: k_per_alpha must be >= 1, got %d", ErrInvalidConfig, exp.KPerAlpha)
	}
	if exp.TopK < 1 {
		return fmt.Errorf("%w: top_k must be >= 1, got %d", ErrInvalidConfig, exp.TopK)
	}
	for _, sz := range exp.MinObjectSizeCandidates {
		if sz < 0 {
			return fmt.Errorf("%w: min_object_size_candidates contains negative size %d", ErrInvalidConfig, sz)
		}
	}

	if exp.CD.Restarts < 1 {
		return fmt.Errorf("%w: cd.restarts must be >= 1, got %d", ErrInvalidConfig, exp.CD.Restarts)
	}
	if exp.CD.MaxRounds < 1 {
		return fmt.Errorf("%w: cd.max_rounds must be >= 1, got %d", ErrInvalidConfig, exp.CD.MaxRounds)
	}

	if exp.Workers < 1 || exp.Workers > 64 {
		return fmt.Errorf("%w: workers must be in [1, 64], got %d", ErrInvalidConfig, exp.Workers)
	}
	if exp.MaxObjects < 1 {
		return fmt.Errorf("%w: max_objects must be >= 1, got %d", ErrInvalidConfig, exp.MaxObjects)
	}
	if exp.MaxRecords < 1 {
		return fmt.Errorf("%w: max_records must be >= 1, got %d", ErrInvalidConfig, exp.MaxRecords)
	}
	if exp.MaxObjectDays < 1 {
		return fmt.Errorf("%w: max_object_days must be >= 1, got %d", ErrInvalidConfig, exp.MaxObjectDays)
	}

	return nil
}

// ComputeWindows is a package-level helper that computes windows from exp and meta.
func ComputeWindows(exp *Experiment, meta trace.Meta) (Windows, error) {
	return exp.Windows(meta)
}
