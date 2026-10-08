// Package config handles fail-closed parsing and validation for experiment specifications.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §9.2, §13.2
// Key Invariant: Fail-closed validation; unknown fields rejected; mutual exclusivity enforced.
// Boundary: Configuration ingestion and schema validation for the tiering simulator pipeline.

package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
)

const ExpectedSchema = "rgw-tiering-algo/experiment/v1"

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
	Kind   string    `json:"kind"` // "quantile" or "log"
	Points int       `json:"points"`
	Extra  []float64 `json:"extra,omitempty"`
}

type CDConfig struct {
	Restarts  int    `json:"restarts"`
	MaxRounds int    `json:"max_rounds"`
	Seed      uint64 `json:"seed"`
}

type PlotConfig struct {
	PlotGridMax  int   `json:"plot_grid_max"`
	HistBins     int   `json:"hist_bins"`
	MaxHTMLBytes int64 `json:"max_html_bytes"`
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
	Objective               ObjectiveConfig `json:"objective"`
	AlphaGrid               []float64       `json:"alpha_grid"`
	RefineTop               int             `json:"refine_top"`
	RefinePoints            int             `json:"refine_points"`
	RefineRounds            int             `json:"refine_rounds"`
	ThetaGrid               ThetaGridConfig `json:"theta_grid"`
	KPerAlpha               int             `json:"k_per_alpha"`
	TopK                    int             `json:"top_k"`
	MinObjectSizeCandidates []int64         `json:"min_object_size_candidates"`
	CD                      CDConfig        `json:"cd"`
	Workers                 int             `json:"workers"`
	MaxObjects              int             `json:"max_objects"`
	MaxRecords              int             `json:"max_records"`
	Plot                    PlotConfig      `json:"plot"`

	// Resolved absolute paths
	Dir               string `json:"-"`
	ResolvedTrace     string `json:"-"`
	ResolvedGenConfig string `json:"-"`
	ResolvedCost      string `json:"-"`
	ResolvedBasePol   string `json:"-"`
}

// Load loads and strictly validates an experiment.json file.
func Load(path string) (*Experiment, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read experiment file: %w", err)
	}

	dec := json.NewDecoder(strings.NewReader(string(data)))
	dec.DisallowUnknownFields()

	var exp Experiment
	if err := dec.Decode(&exp); err != nil {
		return nil, fmt.Errorf("%w: parse error: %v", ErrInvalidConfig, err)
	}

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

// Validate performs fail-closed verification of configuration properties.
func (exp *Experiment) Validate() error {
	if exp.Schema != ExpectedSchema {
		return fmt.Errorf("%w: invalid schema %q, expected %q", ErrInvalidConfig, exp.Schema, ExpectedSchema)
	}

	// Mutual exclusivity between trace and generator_config
	hasTrace := strings.TrimSpace(exp.Trace) != ""
	hasGen := strings.TrimSpace(exp.GeneratorConfig) != ""
	if !hasTrace && !hasGen {
		return fmt.Errorf("%w: either 'trace' or 'generator_config' must be specified", ErrInvalidConfig)
	}
	if hasTrace && hasGen {
		return fmt.Errorf("%w: cannot specify both 'trace' and 'generator_config'", ErrInvalidConfig)
	}

	if strings.TrimSpace(exp.Cost) == "" {
		return fmt.Errorf("%w: 'cost' must be specified", ErrInvalidConfig)
	}
	if strings.TrimSpace(exp.BasePolicy) == "" {
		return fmt.Errorf("%w: 'base_policy' must be specified", ErrInvalidConfig)
	}

	if exp.DaySeconds <= 0 {
		return fmt.Errorf("%w: 'day_seconds' must be positive, got %d", ErrInvalidConfig, exp.DaySeconds)
	}
	if exp.WarmupDays < 0 {
		return fmt.Errorf("%w: 'warmup_days' cannot be negative, got %d", ErrInvalidConfig, exp.WarmupDays)
	}

	// Mutual exclusivity between train_fraction and split_day
	hasFrac := exp.TrainFraction > 0
	hasSplitDay := exp.SplitDay > 0
	if !hasFrac && !hasSplitDay {
		return fmt.Errorf("%w: either 'train_fraction' or 'split_day' must be specified", ErrInvalidConfig)
	}
	if hasFrac && hasSplitDay {
		return fmt.Errorf("%w: cannot specify both 'train_fraction' and 'split_day'", ErrInvalidConfig)
	}
	if hasFrac && (exp.TrainFraction <= 0 || exp.TrainFraction >= 1.0) {
		return fmt.Errorf("%w: 'train_fraction' must be in (0, 1), got %v", ErrInvalidConfig, exp.TrainFraction)
	}

	// Objective
	if exp.Objective.Minimize != "total_cost" {
		return fmt.Errorf("%w: objective minimize must be 'total_cost', got %q", ErrInvalidConfig, exp.Objective.Minimize)
	}
	for _, c := range exp.Objective.Constraints {
		if c.Metric != "cold_access_ratio" && c.Metric != "mean_latency_ms" {
			return fmt.Errorf("%w: unknown constraint metric %q", ErrInvalidConfig, c.Metric)
		}
		if c.Metric == "cold_access_ratio" && strings.TrimSpace(c.TierFrom) == "" {
			return fmt.Errorf("%w: 'cold_access_ratio' constraint requires 'tier_from'", ErrInvalidConfig)
		}
		if c.Max < 0 || math.IsNaN(c.Max) || math.IsInf(c.Max, 0) {
			return fmt.Errorf("%w: constraint max must be non-negative finite number, got %v", ErrInvalidConfig, c.Max)
		}
	}

	// Alpha grid
	if len(exp.AlphaGrid) == 0 {
		return fmt.Errorf("%w: 'alpha_grid' cannot be empty", ErrInvalidConfig)
	}
	for _, a := range exp.AlphaGrid {
		if a <= 0 || a >= 1.0 || math.IsNaN(a) || math.IsInf(a, 0) {
			return fmt.Errorf("%w: alpha grid value %v must be in (0, 1)", ErrInvalidConfig, a)
		}
	}

	// Theta grid
	if exp.ThetaGrid.Kind != "quantile" && exp.ThetaGrid.Kind != "log" {
		return fmt.Errorf("%w: theta_grid kind must be 'quantile' or 'log', got %q", ErrInvalidConfig, exp.ThetaGrid.Kind)
	}
	if exp.ThetaGrid.Points <= 0 {
		return fmt.Errorf("%w: theta_grid points must be positive, got %d", ErrInvalidConfig, exp.ThetaGrid.Points)
	}
	for _, ex := range exp.ThetaGrid.Extra {
		if ex <= 0 || math.IsNaN(ex) || math.IsInf(ex, 0) {
			return fmt.Errorf("%w: theta_grid extra point %v must be positive", ErrInvalidConfig, ex)
		}
	}

	if exp.KPerAlpha <= 0 {
		return fmt.Errorf("%w: 'k_per_alpha' must be positive, got %d", ErrInvalidConfig, exp.KPerAlpha)
	}
	if exp.TopK <= 0 {
		return fmt.Errorf("%w: 'top_k' must be positive, got %d", ErrInvalidConfig, exp.TopK)
	}
	for _, sz := range exp.MinObjectSizeCandidates {
		if sz < 0 {
			return fmt.Errorf("%w: min_object_size_candidates contains negative size %d", ErrInvalidConfig, sz)
		}
	}

	if exp.Workers <= 0 {
		return fmt.Errorf("%w: 'workers' must be positive, got %d", ErrInvalidConfig, exp.Workers)
	}
	if exp.MaxObjects <= 0 {
		return fmt.Errorf("%w: 'max_objects' must be positive, got %d", ErrInvalidConfig, exp.MaxObjects)
	}
	if exp.MaxRecords <= 0 {
		return fmt.Errorf("%w: 'max_records' must be positive, got %d", ErrInvalidConfig, exp.MaxRecords)
	}

	if exp.Plot.PlotGridMax <= 0 {
		return fmt.Errorf("%w: plot.plot_grid_max must be positive, got %d", ErrInvalidConfig, exp.Plot.PlotGridMax)
	}
	if exp.Plot.HistBins <= 0 {
		return fmt.Errorf("%w: plot.hist_bins must be positive, got %d", ErrInvalidConfig, exp.Plot.HistBins)
	}
	if exp.Plot.MaxHTMLBytes <= 0 {
		return fmt.Errorf("%w: plot.max_html_bytes must be positive, got %d", ErrInvalidConfig, exp.Plot.MaxHTMLBytes)
	}

	return nil
}
