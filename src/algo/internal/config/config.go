// SPDX-License-Identifier: LGPL-2.1-or-later

// Package config handles fail-closed parsing and validation for experiment specifications.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §9.2, §13.2, docs/PLANS/algo/FIX_v1.md §5.2, docs/PLANS/algo/FIX_v2.md §5.3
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
	"regexp"
	"strings"

	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/policy"
	"github.com/strycks/rgw-tiering-algo/internal/trace"
)

const ExpectedSchema = "rgw-tiering-algo/experiment/v3"

var (
	ErrInvalidConfig = errors.New("invalid experiment configuration")
)

var categoryNameRegex = regexp.MustCompile(`^[0-9A-Za-z._-]{1,32}$`)

// SizeCategory defines an independent evaluation tier for a fixed object size.
type SizeCategory struct {
	Name      string `json:"name"`
	SizeBytes int64  `json:"size_bytes"`
}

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

// Experiment represents the complete tiering experiment specification per FIX_v2 §5.3.
type Experiment struct {
	Schema          string          `json:"schema"`
	Note            string          `json:"note,omitempty"`
	Trace           string          `json:"trace,omitempty"`
	GeneratorConfig string          `json:"generator_config,omitempty"`
	Cost            string          `json:"cost"`
	BasePolicy      string          `json:"base_policy"`
	SizeCategories  []SizeCategory  `json:"size_categories"`
	WarmupDays      int64           `json:"warmup_days"`
	TrainFraction   *float64        `json:"train_fraction,omitempty"`
	SplitDay        *int64          `json:"split_day,omitempty"`
	Objective       ObjectiveConfig `json:"objective"`
	AlphaGrid       []float64       `json:"alpha_grid"`
	RefineRounds    int             `json:"refine_rounds"`
	RefineTop       int             `json:"refine_top"`
	RefinePoints    int             `json:"refine_points"`
	ThetaGrid       ThetaGridConfig `json:"theta_grid"`
	KPerAlpha       int             `json:"k_per_alpha"`
	TopK            int             `json:"top_k"`
	CD              CDConfig        `json:"cd"`
	Workers         int             `json:"workers"`
	MaxObjects      int             `json:"max_objects"`
	MaxRecords      int             `json:"max_records"`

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

// Windows computes trainStart, split, and end window boundaries per FIX_v2 §5.3.
func (exp *Experiment) Windows(meta trace.Meta) (Windows, error) {
	return ComputeWindows(exp, meta)
}

// ComputeWindows calculates window boundaries enforcing 0 <= trainStart < split < end.
func ComputeWindows(exp *Experiment, meta trace.Meta) (Windows, error) {
	start := int64(0)
	end := meta.NDays
	trainStart := exp.WarmupDays

	if exp.SplitDay != nil && exp.TrainFraction != nil {
		return Windows{}, fmt.Errorf("train_fraction and split_day are mutually exclusive")
	}
	var split int64
	if exp.SplitDay != nil {
		split = *exp.SplitDay
	} else if exp.TrainFraction != nil {
		split = trainStart + int64(math.Floor(float64(end-trainStart)*(*exp.TrainFraction)))
	} else {
		return Windows{}, fmt.Errorf("must specify either train_fraction or split_day")
	}

	if !(0 <= trainStart && trainStart < split && split < end) {
		return Windows{}, fmt.Errorf("invalid windows: 0 <= trainStart=%d < split=%d < end=%d not satisfied (warmup_days=%d, split_day=%v, train_fraction=%v, n_days=%d)",
			trainStart, split, end, exp.WarmupDays, exp.SplitDay, exp.TrainFraction, meta.NDays)
	}

	return Windows{
		Start:      start,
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

// ResolveObjective validates and resolves constraints against base policy per FIX_v2 §5.3.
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

func checkNoNulls(v any, path string) error {
	switch val := v.(type) {
	case nil:
		return fmt.Errorf("%s: null forbidden", path)
	case map[string]any:
		for k, child := range val {
			if child == nil {
				return fmt.Errorf("%s.%s: null forbidden", path, k)
			}
			p := k
			if path != "$" {
				p = path + "." + k
			}
			if err := checkNoNulls(child, p); err != nil {
				return err
			}
		}
	case []any:
		for i, child := range val {
			if child == nil {
				return fmt.Errorf("%s[%d]: null forbidden", path, i)
			}
			if err := checkNoNulls(child, fmt.Sprintf("%s[%d]", path, i)); err != nil {
				return err
			}
		}
	}
	return nil
}

// Load loads and strictly validates an experiment.json file.
func Load(path string) (*Experiment, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read experiment file: %w", err)
	}
	return Parse(data, path)
}

// Parse parses and strictly validates experiment JSON bytes per FIX_v2 §5.3.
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

	// 2. Table-driven recursive presence checking per FIX_v2 §5.3
	if err := validateExperimentPresence(raw); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}

	// 3. Strict struct decode
	decStruct := json.NewDecoder(bytes.NewReader(data))
	decStruct.DisallowUnknownFields()
	var exp Experiment
	if err := decStruct.Decode(&exp); err != nil {
		return nil, fmt.Errorf("%w: schema decode error: %v", ErrInvalidConfig, err)
	}

	// 4. Validate semantic values
	if err := exp.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}

	// 5. Resolve absolute paths
	absPath, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("resolve experiment path %q: %w", path, err)
	}
	exp.Dir = filepath.Dir(absPath)

	resolve := func(target string) (string, error) {
		if target == "" {
			return "", nil
		}
		if filepath.IsAbs(target) {
			return target, nil
		}
		return filepath.Abs(filepath.Join(exp.Dir, target))
	}

	if exp.Trace != "" {
		res, err := resolve(exp.Trace)
		if err != nil {
			return nil, err
		}
		exp.ResolvedTrace = res
	}
	if exp.GeneratorConfig != "" {
		res, err := resolve(exp.GeneratorConfig)
		if err != nil {
			return nil, err
		}
		exp.ResolvedGenConfig = res
	}
	resCost, err := resolve(exp.Cost)
	if err != nil {
		return nil, err
	}
	exp.ResolvedCost = resCost

	resPol, err := resolve(exp.BasePolicy)
	if err != nil {
		return nil, err
	}
	exp.ResolvedBasePol = resPol

	return &exp, nil
}

func validateExperimentPresence(raw map[string]any) error {
	allowedRoot := map[string]bool{
		"schema": true, "note": true, "trace": true, "generator_config": true,
		"cost": true, "base_policy": true, "size_categories": true, "warmup_days": true,
		"train_fraction": true, "split_day": true, "objective": true, "alpha_grid": true,
		"refine_rounds": true, "refine_top": true, "refine_points": true,
		"theta_grid": true, "k_per_alpha": true, "top_k": true, "cd": true,
		"workers": true, "max_objects": true, "max_records": true,
	}
	for k := range raw {
		if !allowedRoot[k] {
			return fmt.Errorf("%s: unknown", k)
		}
	}

	reqRoot := []string{
		"schema", "cost", "base_policy", "size_categories", "warmup_days",
		"objective", "alpha_grid", "refine_rounds", "refine_top", "refine_points",
		"theta_grid", "k_per_alpha", "top_k", "cd", "workers", "max_objects", "max_records",
	}
	for _, req := range reqRoot {
		if _, ok := raw[req]; !ok {
			return fmt.Errorf("%s: missing", req)
		}
	}

	// trace vs generator_config: exactly one
	_, hasTrace := raw["trace"]
	_, hasGen := raw["generator_config"]
	if !hasTrace && !hasGen {
		return fmt.Errorf("trace or generator_config: missing")
	}
	if hasTrace && hasGen {
		return fmt.Errorf("trace and generator_config: mutual exclusivity violation")
	}

	// train_fraction vs split_day: exactly one
	_, hasTF := raw["train_fraction"]
	_, hasSD := raw["split_day"]
	if !hasTF && !hasSD {
		return fmt.Errorf("train_fraction or split_day: missing")
	}
	if hasTF && hasSD {
		return fmt.Errorf("train_fraction and split_day: mutual exclusivity violation")
	}

	// size_categories
	scRaw, ok := raw["size_categories"].([]any)
	if !ok {
		return fmt.Errorf("size_categories: must be an array")
	}
	for i, elem := range scRaw {
		em, ok := elem.(map[string]any)
		if !ok {
			return fmt.Errorf("size_categories[%d]: must be an object", i)
		}
		allowedSC := map[string]bool{"name": true, "size_bytes": true}
		for k := range em {
			if !allowedSC[k] {
				return fmt.Errorf("size_categories[%d].%s: unknown", i, k)
			}
		}
		if _, ok := em["name"]; !ok {
			return fmt.Errorf("size_categories[%d].name: missing", i)
		}
		if _, ok := em["size_bytes"]; !ok {
			return fmt.Errorf("size_categories[%d].size_bytes: missing", i)
		}
	}

	// objective
	objRaw, ok := raw["objective"].(map[string]any)
	if !ok {
		return fmt.Errorf("objective: must be an object")
	}
	allowedObj := map[string]bool{"minimize": true, "constraints": true}
	for k := range objRaw {
		if !allowedObj[k] {
			return fmt.Errorf("objective.%s: unknown", k)
		}
	}
	if _, ok := objRaw["minimize"]; !ok {
		return fmt.Errorf("objective.minimize: missing")
	}
	if _, ok := objRaw["constraints"]; !ok {
		return fmt.Errorf("objective.constraints: missing")
	}
	cList, ok := objRaw["constraints"].([]any)
	if !ok {
		return fmt.Errorf("objective.constraints: must be an array")
	}
	for i, cElem := range cList {
		cm, ok := cElem.(map[string]any)
		if !ok {
			return fmt.Errorf("objective.constraints[%d]: must be an object", i)
		}
		allowedC := map[string]bool{"metric": true, "max": true, "tier_from": true}
		for k := range cm {
			if !allowedC[k] {
				return fmt.Errorf("objective.constraints[%d].%s: unknown", i, k)
			}
		}
		if _, ok := cm["metric"]; !ok {
			return fmt.Errorf("objective.constraints[%d].metric: missing", i)
		}
		if _, ok := cm["max"]; !ok {
			return fmt.Errorf("objective.constraints[%d].max: missing", i)
		}
		metricStr, _ := cm["metric"].(string)
		if metricStr == "cold_access_ratio" {
			if _, ok := cm["tier_from"]; !ok {
				return fmt.Errorf("objective.constraints[%d].tier_from: missing", i)
			}
		}
		if metricStr == "mean_latency_ms" {
			if _, ok := cm["tier_from"]; ok {
				return fmt.Errorf("objective.constraints[%d].tier_from: forbidden", i)
			}
		}
	}

	// theta_grid
	tgRaw, ok := raw["theta_grid"].(map[string]any)
	if !ok {
		return fmt.Errorf("theta_grid: must be an object")
	}
	allowedTG := map[string]bool{"min": true, "max": true, "rel_step": true, "max_points": true, "extra": true}
	for k := range tgRaw {
		if !allowedTG[k] {
			return fmt.Errorf("theta_grid.%s: unknown", k)
		}
	}
	for _, req := range []string{"min", "max", "rel_step", "max_points"} {
		if _, ok := tgRaw[req]; !ok {
			return fmt.Errorf("theta_grid.%s: missing", req)
		}
	}

	// cd
	cdRaw, ok := raw["cd"].(map[string]any)
	if !ok {
		return fmt.Errorf("cd: must be an object")
	}
	allowedCD := map[string]bool{"restarts": true, "max_rounds": true, "seed": true}
	for k := range cdRaw {
		if !allowedCD[k] {
			return fmt.Errorf("cd.%s: unknown", k)
		}
	}
	for _, req := range []string{"restarts", "max_rounds", "seed"} {
		if _, ok := cdRaw[req]; !ok {
			return fmt.Errorf("cd.%s: missing", req)
		}
	}

	return nil
}

// Validate checks semantic constraints of Experiment per FIX_v2 §5.3.
func (exp *Experiment) Validate() error {
	if exp.Schema != ExpectedSchema {
		return fmt.Errorf("invalid schema %q, expected %q", exp.Schema, ExpectedSchema)
	}

	if exp.Trace == "" && exp.GeneratorConfig == "" {
		return fmt.Errorf("must specify either trace or generator_config")
	}
	if exp.Trace != "" && exp.GeneratorConfig != "" {
		return fmt.Errorf("trace and generator_config are mutually exclusive")
	}

	if strings.TrimSpace(exp.Cost) == "" {
		return fmt.Errorf("cost path cannot be empty")
	}
	if strings.TrimSpace(exp.BasePolicy) == "" {
		return fmt.Errorf("base_policy path cannot be empty")
	}

	// Size categories: 1..16 elements, unique names and sizes
	if len(exp.SizeCategories) < 1 || len(exp.SizeCategories) > 16 {
		return fmt.Errorf("size_categories must contain 1..16 elements, got %d", len(exp.SizeCategories))
	}
	namesSeen := make(map[string]bool)
	sizesSeen := make(map[int64]bool)
	for i, sc := range exp.SizeCategories {
		if !categoryNameRegex.MatchString(sc.Name) {
			return fmt.Errorf("size_categories[%d].name %q does not match regex", i, sc.Name)
		}
		if namesSeen[sc.Name] {
			return fmt.Errorf("size_categories[%d].name %q is duplicated", i, sc.Name)
		}
		namesSeen[sc.Name] = true

		if sc.SizeBytes < 1 || sc.SizeBytes > (1<<53) {
			return fmt.Errorf("size_categories[%d].size_bytes %d must be in [1, 2^53]", i, sc.SizeBytes)
		}
		if sizesSeen[sc.SizeBytes] {
			return fmt.Errorf("size_categories[%d].size_bytes %d is duplicated", i, sc.SizeBytes)
		}
		sizesSeen[sc.SizeBytes] = true
	}

	if exp.WarmupDays < 0 {
		return fmt.Errorf("warmup_days must be >= 0, got %d", exp.WarmupDays)
	}

	if exp.TrainFraction != nil && exp.SplitDay != nil {
		return fmt.Errorf("train_fraction and split_day are mutually exclusive")
	}
	if exp.TrainFraction == nil && exp.SplitDay == nil {
		return fmt.Errorf("must specify either train_fraction or split_day")
	}
	if exp.TrainFraction != nil {
		tf := *exp.TrainFraction
		if math.IsNaN(tf) || math.IsInf(tf, 0) || tf <= 0 || tf >= 1.0 {
			return fmt.Errorf("train_fraction must be in (0, 1), got %v", tf)
		}
	}
	if exp.SplitDay != nil && *exp.SplitDay < 0 {
		return fmt.Errorf("split_day cannot be negative, got %d", *exp.SplitDay)
	}

	if exp.Objective.Minimize != "total_cost" {
		return fmt.Errorf("objective.minimize must be 'total_cost', got %q", exp.Objective.Minimize)
	}
	for i, c := range exp.Objective.Constraints {
		if c.Metric != "cold_access_ratio" && c.Metric != "mean_latency_ms" {
			return fmt.Errorf("objective.constraints[%d].metric must be 'cold_access_ratio' or 'mean_latency_ms', got %q", i, c.Metric)
		}
		if math.IsNaN(c.Max) || math.IsInf(c.Max, 0) || c.Max <= 0 {
			return fmt.Errorf("objective.constraints[%d].max must be finite > 0, got %v", i, c.Max)
		}
		if c.Metric == "cold_access_ratio" && strings.TrimSpace(c.TierFrom) == "" {
			return fmt.Errorf("objective.constraints[%d].tier_from required for cold_access_ratio", i)
		}
		if c.Metric == "mean_latency_ms" && c.TierFrom != "" {
			return fmt.Errorf("objective.constraints[%d].tier_from forbidden for mean_latency_ms", i)
		}
	}

	if len(exp.AlphaGrid) == 0 {
		return fmt.Errorf("alpha_grid cannot be empty")
	}
	for i, a := range exp.AlphaGrid {
		if math.IsNaN(a) || math.IsInf(a, 0) || a <= 0 || a >= 1.0 {
			return fmt.Errorf("alpha_grid[%d] must be in (0, 1), got %v", i, a)
		}
	}

	if exp.RefineRounds < 0 {
		return fmt.Errorf("refine_rounds must be >= 0, got %d", exp.RefineRounds)
	}
	if exp.RefineTop < 1 {
		return fmt.Errorf("refine_top must be >= 1, got %d", exp.RefineTop)
	}
	if exp.RefinePoints < 1 {
		return fmt.Errorf("refine_points must be >= 1, got %d", exp.RefinePoints)
	}

	// Theta grid
	tg := exp.ThetaGrid
	if math.IsNaN(tg.Min) || math.IsInf(tg.Min, 0) || tg.Min <= 0 {
		return fmt.Errorf("theta_grid.min must be finite > 0, got %v", tg.Min)
	}
	if math.IsNaN(tg.Max) || math.IsInf(tg.Max, 0) || tg.Max <= tg.Min {
		return fmt.Errorf("theta_grid.max must be finite > min, got %v", tg.Max)
	}
	if math.IsNaN(tg.RelStep) || math.IsInf(tg.RelStep, 0) || tg.RelStep <= 0 {
		return fmt.Errorf("theta_grid.rel_step must be finite > 0, got %v", tg.RelStep)
	}
	if tg.MaxPoints < 2 {
		return fmt.Errorf("theta_grid.max_points must be >= 2, got %d", tg.MaxPoints)
	}
	for i, ex := range tg.Extra {
		if math.IsNaN(ex) || math.IsInf(ex, 0) || ex <= 0 {
			return fmt.Errorf("theta_grid.extra[%d] must be finite > 0, got %v", i, ex)
		}
	}

	if exp.KPerAlpha < 1 {
		return fmt.Errorf("k_per_alpha must be >= 1, got %d", exp.KPerAlpha)
	}
	if exp.TopK < 1 {
		return fmt.Errorf("top_k must be >= 1, got %d", exp.TopK)
	}

	if exp.CD.Restarts < 1 {
		return fmt.Errorf("cd.restarts must be >= 1, got %d", exp.CD.Restarts)
	}
	if exp.CD.MaxRounds < 1 {
		return fmt.Errorf("cd.max_rounds must be >= 1, got %d", exp.CD.MaxRounds)
	}

	if exp.Workers < 1 || exp.Workers > 64 {
		return fmt.Errorf("workers must be in 1..64, got %d", exp.Workers)
	}
	if exp.MaxObjects < 1 {
		return fmt.Errorf("max_objects must be >= 1, got %d", exp.MaxObjects)
	}
	if exp.MaxRecords < 1 {
		return fmt.Errorf("max_records must be >= 1, got %d", exp.MaxRecords)
	}

	return nil
}
