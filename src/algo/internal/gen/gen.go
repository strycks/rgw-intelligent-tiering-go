// Package gen implements synthetic access trace generation with seeded determinism.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §7, docs/PLANS/algo/FIX_v1.md §5.5, §11.2
// Key Invariant: A9: Same input config and seed produces byte-identical trace output.
// Boundary: Offline synthetic trace generator creating canonical CSV and metadata files.

package gen

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/strycks/rgw-tiering-algo/internal/trace"
)

const ExpectedSchema = "rgw-tiering-algo/synthetic/v2"

// LogNormalConfig defines mu and sigma parameters for lognormal distribution.
type LogNormalConfig struct {
	Mu    float64 `json:"mu"`
	Sigma float64 `json:"sigma"`
}

// AgeDistribution holds optional age distribution spec.
type AgeDistribution struct {
	Lognormal LogNormalConfig `json:"lognormal"`
}

// TauDistribution holds optional tau distribution spec.
type TauDistribution struct {
	Lognormal LogNormalConfig `json:"lognormal"`
}

// DecayConfig holds parameters for decay class.
type DecayConfig struct {
	TauDays TauDistribution `json:"tau_days"`
}

// PeriodicConfig holds parameters for periodic class.
type PeriodicConfig struct {
	Periods  []int64 `json:"periods"`
	PeakMult float64 `json:"peak_mult"`
	OffMult  float64 `json:"off_mult"`
}

// WriteOnceConfig holds parameters for write_once class.
type WriteOnceConfig struct {
	TauDays TauDistribution `json:"tau_days"`
}

// BurstConfig holds parameters for burst behavior.
type BurstConfig struct {
	PBurst       float64 `json:"p_burst"`
	BurstLenMean float64 `json:"burst_len_mean"`
	BurstMult    float64 `json:"burst_mult"`
}

// SizeComponent represents a mixture component for size generation.
type SizeComponent struct {
	Weight    float64          `json:"w"`
	Lognormal *LogNormalConfig `json:"lognormal,omitempty"`
	Pareto    *ParetoConfig    `json:"pareto,omitempty"`
}

// ParetoConfig defines Pareto xm and alpha.
type ParetoConfig struct {
	Xm    float64 `json:"xm"`
	Alpha float64 `json:"alpha"`
}

// SizeConfig holds configuration for object size mixture.
type SizeConfig struct {
	Mix []SizeComponent `json:"mix"`
	Min int64           `json:"min"`
	Max int64           `json:"max"`
}

// DeleteConfig holds parameters for object deletion.
type DeleteConfig struct {
	DeleteFraction float64         `json:"delete_fraction"`
	LifetimeDays   AgeDistribution `json:"lifetime_days"`
}

// NoiseConfig defines noise events like HEAD and failed GETs.
type NoiseConfig struct {
	PHead      float64 `json:"p_head"`
	PFail      float64 `json:"p_fail"`
	ListPerDay int64   `json:"list_per_day"`
}

// Config represents the complete synthetic generator configuration.
type Config struct {
	Schema              string             `json:"schema"`
	Note                string             `json:"note,omitempty"`
	Seed                int64              `json:"seed"`
	NObjects            int                `json:"n_objects"`
	StartDay            int64              `json:"start_day"`
	NDays               int64              `json:"n_days"`
	DaySeconds          int64              `json:"day_seconds"`
	InitialStorageClass string             `json:"initial_storage_class"`
	PreexistingFraction float64            `json:"preexisting_fraction"`
	PreexistingAgeDays  AgeDistribution    `json:"preexisting_age_days"`
	ZipfS               float64            `json:"zipf_s"`
	TotalReadsPerDay    float64            `json:"total_reads_per_day"`
	ClassWeights        map[string]float64 `json:"class_weights"`
	Decay               DecayConfig        `json:"decay"`
	Periodic            PeriodicConfig     `json:"periodic"`
	WriteOnce           WriteOnceConfig    `json:"write_once"`
	Burst               BurstConfig        `json:"burst"`
	Size                SizeConfig         `json:"size"`
	Delete              DeleteConfig       `json:"delete"`
	Noise               NoiseConfig        `json:"noise"`
	CreateOpWeights     map[string]float64 `json:"create_op_weights"`
}

// LoadConfig loads and unmarshals synthetic generator configuration from JSON strictly per FIX_v1 §5.5.
func LoadConfig(path string) (Config, string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, "", fmt.Errorf("read generator config: %w", err)
	}
	h := sha256.Sum256(data)
	shaHex := hex.EncodeToString(h[:])

	// 1. Strict raw check: no nulls, no trailing data
	decRaw := json.NewDecoder(bytes.NewReader(data))
	var raw map[string]any
	if err := decRaw.Decode(&raw); err != nil {
		return Config{}, "", fmt.Errorf("parse generator config: %w", err)
	}
	if decRaw.More() {
		return Config{}, "", fmt.Errorf("generator config has trailing data")
	}
	var extra any
	if err := decRaw.Decode(&extra); err != io.EOF {
		return Config{}, "", fmt.Errorf("generator config has trailing data")
	}

	if err := checkNoNulls(raw, "$"); err != nil {
		return Config{}, "", err
	}

	// 2. Strict struct decode
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var cfg Config
	if err := dec.Decode(&cfg); err != nil {
		return Config{}, "", fmt.Errorf("schema decode error: %w", err)
	}

	// 3. Validation per §5.5
	if err := cfg.Validate(); err != nil {
		return Config{}, "", err
	}

	return cfg, shaHex, nil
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

// Validate checks generator configuration constraints per FIX_v1 §5.5.
func (cfg *Config) Validate() error {
	if cfg.Schema != ExpectedSchema {
		return fmt.Errorf("invalid schema %q, expected %q", cfg.Schema, ExpectedSchema)
	}
	if cfg.NObjects < 1 {
		return fmt.Errorf("n_objects must be >= 1, got %d", cfg.NObjects)
	}
	if cfg.NDays < 1 {
		return fmt.Errorf("n_days must be >= 1, got %d", cfg.NDays)
	}
	if cfg.StartDay < 0 {
		return fmt.Errorf("start_day must be >= 0, got %d", cfg.StartDay)
	}
	if cfg.DaySeconds <= 0 {
		return fmt.Errorf("day_seconds must be > 0, got %d", cfg.DaySeconds)
	}
	if strings.TrimSpace(cfg.InitialStorageClass) == "" {
		return fmt.Errorf("initial_storage_class cannot be empty")
	}

	if cfg.PreexistingFraction < 0 || cfg.PreexistingFraction > 1.0 {
		return fmt.Errorf("preexisting_fraction must be in [0, 1], got %v", cfg.PreexistingFraction)
	}
	if cfg.PreexistingFraction > 0 && cfg.PreexistingAgeDays.Lognormal.Sigma < 0 {
		return fmt.Errorf("preexisting_age_days.lognormal.sigma must be >= 0, got %v", cfg.PreexistingAgeDays.Lognormal.Sigma)
	}

	if cfg.ZipfS < 0 {
		return fmt.Errorf("zipf_s must be >= 0, got %v", cfg.ZipfS)
	}
	if cfg.TotalReadsPerDay < 0 {
		return fmt.Errorf("total_reads_per_day must be >= 0, got %v", cfg.TotalReadsPerDay)
	}

	// Class weights
	if len(cfg.ClassWeights) == 0 {
		return fmt.Errorf("class_weights cannot be empty")
	}
	allowedClasses := map[string]bool{"decay": true, "steady": true, "periodic": true, "write_once": true}
	classSum := 0.0
	for k, w := range cfg.ClassWeights {
		if !allowedClasses[k] {
			return fmt.Errorf("unknown class_weights key %q", k)
		}
		if w < 0 {
			return fmt.Errorf("class_weights[%s] cannot be negative (%v)", k, w)
		}
		classSum += w
	}
	if classSum <= 0 {
		return fmt.Errorf("class_weights total sum must be > 0")
	}

	if cfg.ClassWeights["decay"] > 0 && cfg.Decay.TauDays.Lognormal.Sigma < 0 {
		return fmt.Errorf("decay.tau_days.lognormal.sigma must be >= 0, got %v", cfg.Decay.TauDays.Lognormal.Sigma)
	}
	if cfg.ClassWeights["write_once"] > 0 && cfg.WriteOnce.TauDays.Lognormal.Sigma < 0 {
		return fmt.Errorf("write_once.tau_days.lognormal.sigma must be >= 0, got %v", cfg.WriteOnce.TauDays.Lognormal.Sigma)
	}

	if cfg.ClassWeights["periodic"] > 0 {
		if len(cfg.Periodic.Periods) == 0 {
			return fmt.Errorf("periodic.periods cannot be empty")
		}
		for _, p := range cfg.Periodic.Periods {
			if p < 1 {
				return fmt.Errorf("periodic.periods must all be >= 1, got %d", p)
			}
		}
		if cfg.Periodic.PeakMult < 0 {
			return fmt.Errorf("periodic.peak_mult must be >= 0, got %v", cfg.Periodic.PeakMult)
		}
		if cfg.Periodic.OffMult < 0 {
			return fmt.Errorf("periodic.off_mult must be >= 0, got %v", cfg.Periodic.OffMult)
		}
	}

	// Burst
	if cfg.Burst.PBurst < 0 || cfg.Burst.PBurst > 1.0 {
		return fmt.Errorf("burst.p_burst must be in [0, 1], got %v", cfg.Burst.PBurst)
	}
	if cfg.Burst.BurstLenMean < 1.0 {
		return fmt.Errorf("burst.burst_len_mean must be >= 1, got %v", cfg.Burst.BurstLenMean)
	}
	if cfg.Burst.BurstMult < 0 {
		return fmt.Errorf("burst.burst_mult must be >= 0, got %v", cfg.Burst.BurstMult)
	}

	// Size
	if len(cfg.Size.Mix) == 0 {
		return fmt.Errorf("size.mix cannot be empty")
	}
	sizeSum := 0.0
	for i, comp := range cfg.Size.Mix {
		hasLN := comp.Lognormal != nil
		hasP := comp.Pareto != nil
		if hasLN == hasP {
			return fmt.Errorf("size.mix[%d] must specify exactly one of lognormal or pareto", i)
		}
		if comp.Weight < 0 {
			return fmt.Errorf("size.mix[%d].w cannot be negative (%v)", i, comp.Weight)
		}
		sizeSum += comp.Weight
		if hasLN && comp.Lognormal.Sigma < 0 {
			return fmt.Errorf("size.mix[%d].lognormal.sigma must be >= 0, got %v", i, comp.Lognormal.Sigma)
		}
		if hasP {
			if comp.Pareto.Xm <= 0 {
				return fmt.Errorf("size.mix[%d].pareto.xm must be > 0, got %v", i, comp.Pareto.Xm)
			}
			if comp.Pareto.Alpha <= 0 {
				return fmt.Errorf("size.mix[%d].pareto.alpha must be > 0, got %v", i, comp.Pareto.Alpha)
			}
		}
	}
	if sizeSum <= 0 {
		return fmt.Errorf("size.mix weights total sum must be > 0")
	}
	if cfg.Size.Min < 0 || cfg.Size.Max < cfg.Size.Min {
		return fmt.Errorf("size min/max must satisfy 0 <= min <= max, got min=%d, max=%d", cfg.Size.Min, cfg.Size.Max)
	}

	// Delete
	if cfg.Delete.DeleteFraction < 0 || cfg.Delete.DeleteFraction > 1.0 {
		return fmt.Errorf("delete.delete_fraction must be in [0, 1], got %v", cfg.Delete.DeleteFraction)
	}
	if cfg.Delete.LifetimeDays.Lognormal.Sigma < 0 {
		return fmt.Errorf("delete.lifetime_days.lognormal.sigma must be >= 0, got %v", cfg.Delete.LifetimeDays.Lognormal.Sigma)
	}

	// Noise
	if cfg.Noise.PHead < 0 || cfg.Noise.PHead > 1.0 {
		return fmt.Errorf("noise.p_head must be in [0, 1], got %v", cfg.Noise.PHead)
	}
	if cfg.Noise.PFail < 0 || cfg.Noise.PFail > 1.0 {
		return fmt.Errorf("noise.p_fail must be in [0, 1], got %v", cfg.Noise.PFail)
	}
	if cfg.Noise.ListPerDay < 0 {
		return fmt.Errorf("noise.list_per_day must be >= 0, got %d", cfg.Noise.ListPerDay)
	}

	// Create op weights
	if len(cfg.CreateOpWeights) == 0 {
		return fmt.Errorf("create_op_weights cannot be empty")
	}
	allowedCreateOps := map[string]bool{"PUT": true, "COPY_DEST": true, "COMPLETE_MPU": true}
	opSum := 0.0
	for k, w := range cfg.CreateOpWeights {
		if !allowedCreateOps[k] {
			return fmt.Errorf("unknown create_op_weights key %q", k)
		}
		if w < 0 {
			return fmt.Errorf("create_op_weights[%s] cannot be negative (%v)", k, w)
		}
		opSum += w
	}
	if opSum <= 0 {
		return fmt.Errorf("create_op_weights total sum must be > 0")
	}

	return nil
}

type weightedItem struct {
	name   string
	weight float64
}

func pickWeighted(items []weightedItem, rng *rand.Rand) string {
	if len(items) == 0 {
		panic("pickWeighted called with empty slice")
	}
	total := 0.0
	for _, it := range items {
		total += it.weight
	}
	if total <= 0 {
		panic("pickWeighted called with non-positive total weight")
	}
	r := rng.Float64() * total
	running := 0.0
	for _, it := range items {
		running += it.weight
		if r <= running {
			return it.name
		}
	}
	return items[len(items)-1].name
}

func sampleSize(cfg SizeConfig, rng *rand.Rand) int64 {
	if len(cfg.Mix) == 0 {
		return cfg.Min
	}
	var items []weightedItem
	for i, c := range cfg.Mix {
		items = append(items, weightedItem{name: fmt.Sprintf("%d", i), weight: c.Weight})
	}
	idxStr := pickWeighted(items, rng)
	var idx int
	fmt.Sscanf(idxStr, "%d", &idx)
	comp := cfg.Mix[idx]

	var s float64
	if comp.Lognormal != nil {
		s = SampleLognormal(comp.Lognormal.Mu, comp.Lognormal.Sigma, rng)
	} else {
		s = SamplePareto(comp.Pareto.Xm, comp.Pareto.Alpha, rng)
	}

	val := int64(math.Round(s))
	if val < cfg.Min {
		val = cfg.Min
	}
	if val > cfg.Max {
		val = cfg.Max
	}
	return val
}

// Generate executes seeded synthetic trace generation producing trace.csv.gz, labels.csv, and trace.meta.json.
// Invariant: A9: Same input config and seed produces byte-identical trace output.
func Generate(cfg Config, cfgSHA256 string, outDir string) (trace.Meta, error) {
	if err := os.MkdirAll(outDir, 0755); err != nil {
		return trace.Meta{}, fmt.Errorf("create outDir: %w", err)
	}

	var allEvents []trace.Event
	var labels []string // "object_id,class"

	// 1. Calculate Zipf base access rates
	baseAccessRates := make([]float64, cfg.NObjects)
	normConst := 0.0
	for i := 1; i <= cfg.NObjects; i++ {
		normConst += 1.0 / math.Pow(float64(i), cfg.ZipfS)
	}
	for i := 1; i <= cfg.NObjects; i++ {
		p_i := (1.0 / math.Pow(float64(i), cfg.ZipfS)) / normConst
		baseAccessRates[i-1] = cfg.TotalReadsPerDay * p_i
	}

	// 2. Generate Object Lifecycles and Accesses
	for i := 0; i < cfg.NObjects; i++ {
		objID := fmt.Sprintf("obj_%07d", i)
		objRNG := rand.New(rand.NewPCG(uint64(cfg.Seed), uint64(i)))

		// Determine preexisting or created
		isPreexisting := objRNG.Float64() < cfg.PreexistingFraction
		var createDay int64
		var initialAge float64
		if isPreexisting {
			createDay = cfg.StartDay
			initialAge = SampleLognormal(cfg.PreexistingAgeDays.Lognormal.Mu, cfg.PreexistingAgeDays.Lognormal.Sigma, objRNG)
		} else {
			offset := objRNG.Int64N(cfg.NDays)
			createDay = cfg.StartDay + offset
			initialAge = 0
		}

		// Pick access class
		var classItems []weightedItem
		for k, w := range cfg.ClassWeights {
			classItems = append(classItems, weightedItem{name: k, weight: w})
		}
		sort.Slice(classItems, func(a, b int) bool { return classItems[a].name < classItems[b].name })
		className := pickWeighted(classItems, objRNG)
		labels = append(labels, fmt.Sprintf("%s,%s", objID, className))

		// Class specific parameters
		var tau float64
		switch className {
		case "decay":
			tau = SampleLognormal(cfg.Decay.TauDays.Lognormal.Mu, cfg.Decay.TauDays.Lognormal.Sigma, objRNG)
		case "write_once":
			tau = SampleLognormal(cfg.WriteOnce.TauDays.Lognormal.Mu, cfg.WriteOnce.TauDays.Lognormal.Sigma, objRNG)
		}

		var period int64
		var phase int64
		if className == "periodic" {
			pIdx := objRNG.IntN(len(cfg.Periodic.Periods))
			period = cfg.Periodic.Periods[pIdx]
			phase = objRNG.Int64N(period)
		}

		// Fixed size at creation
		currSize := sampleSize(cfg.Size, objRNG)

		// Deletion planning
		willDelete := objRNG.Float64() < cfg.Delete.DeleteFraction
		var deleteDay int64 = -1
		if willDelete {
			life := SampleLognormal(cfg.Delete.LifetimeDays.Lognormal.Mu, cfg.Delete.LifetimeDays.Lognormal.Sigma, objRNG)
			dDay := createDay + int64(math.Round(life))
			if dDay < cfg.StartDay+cfg.NDays {
				deleteDay = dDay
			}
		}

		// Creation event
		var createItems []weightedItem
		for k, w := range cfg.CreateOpWeights {
			createItems = append(createItems, weightedItem{name: k, weight: w})
		}
		sort.Slice(createItems, func(a, b int) bool { return createItems[a].name < createItems[b].name })
		createOpStr := pickWeighted(createItems, objRNG)
		createOp, _ := trace.ParseOp(createOpStr)

		createTs := createDay * cfg.DaySeconds * 1000
		allEvents = append(allEvents, trace.Event{
			TsUnixMs:  createTs,
			ObjectID:  objID,
			Op:        createOp,
			Status:    200,
			SizeBytes: currSize,
		})

		// Daily timeline
		lastDay := cfg.StartDay + cfg.NDays - 1
		if deleteDay >= 0 && deleteDay <= lastDay {
			lastDay = deleteDay
		}

		burstRemaining := int64(0)
		for d := createDay; d <= lastDay; d++ {
			// Burst state
			if burstRemaining <= 0 {
				if cfg.Burst.PBurst > 0 && objRNG.Float64() < cfg.Burst.PBurst {
					burstRemaining = SampleGeometric(cfg.Burst.BurstLenMean, objRNG)
				}
			}

			burstMult := 1.0
			if burstRemaining > 0 {
				burstMult = cfg.Burst.BurstMult
				burstRemaining--
			}

			// Shape factor
			age := float64(d-createDay) + initialAge
			shape := 1.0
			switch className {
			case "decay", "write_once":
				if tau > 0 {
					shape = math.Exp(-age / tau)
				}
			case "steady":
				shape = 1.0
			case "periodic":
				if (d-phase)%period == 0 {
					shape = cfg.Periodic.PeakMult
				} else {
					shape = cfg.Periodic.OffMult
				}
			}

			lam := baseAccessRates[i] * shape * burstMult
			yRead := SamplePoisson(lam, objRNG)

			for r := int64(0); r < yRead; r++ {
				var getOffset int64
				if d == createDay {
					getOffset = 1 + objRNG.Int64N(cfg.DaySeconds*1000-1)
				} else {
					getOffset = objRNG.Int64N(cfg.DaySeconds * 1000)
				}
				getTs := d*cfg.DaySeconds*1000 + getOffset

				status := 200
				if cfg.Noise.PFail > 0 && objRNG.Float64() < cfg.Noise.PFail {
					status = 404
				}

				allEvents = append(allEvents, trace.Event{
					TsUnixMs:  getTs,
					ObjectID:  objID,
					Op:        trace.OpGet,
					Status:    status,
					SizeBytes: currSize,
				})

				// Noise HEAD
				if cfg.Noise.PHead > 0 && objRNG.Float64() < cfg.Noise.PHead {
					var headOffset int64
					if d == createDay {
						headOffset = 1 + objRNG.Int64N(cfg.DaySeconds*1000-1)
					} else {
						headOffset = objRNG.Int64N(cfg.DaySeconds * 1000)
					}
					allEvents = append(allEvents, trace.Event{
						TsUnixMs:  d*cfg.DaySeconds*1000 + headOffset,
						ObjectID:  objID,
						Op:        trace.OpHead,
						Status:    200,
						SizeBytes: currSize,
					})
				}
			}
		}

		// Delete event
		if deleteDay >= 0 {
			delOffset := objRNG.Int64N(cfg.DaySeconds * 1000)
			allEvents = append(allEvents, trace.Event{
				TsUnixMs:  deleteDay*cfg.DaySeconds*1000 + delOffset,
				ObjectID:  objID,
				Op:        trace.OpDelete,
				Status:    204,
				SizeBytes: currSize,
			})
		}
	}

	// 3. Noise LIST events
	if cfg.Noise.ListPerDay > 0 {
		listRNG := rand.New(rand.NewPCG(uint64(cfg.Seed), 0xFFFFFFFF))
		for d := cfg.StartDay; d < cfg.StartDay+cfg.NDays; d++ {
			for l := int64(0); l < cfg.Noise.ListPerDay; l++ {
				listOffset := listRNG.Int64N(cfg.DaySeconds * 1000)
				allEvents = append(allEvents, trace.Event{
					TsUnixMs:  d*cfg.DaySeconds*1000 + listOffset,
					ObjectID:  "bucket_root",
					Op:        trace.OpList,
					Status:    200,
					SizeBytes: -1,
				})
			}
		}
	}

	// 4. Deterministic Sort: (ts, object_id, op)
	sort.Slice(allEvents, func(i, j int) bool {
		if allEvents[i].TsUnixMs != allEvents[j].TsUnixMs {
			return allEvents[i].TsUnixMs < allEvents[j].TsUnixMs
		}
		if allEvents[i].ObjectID != allEvents[j].ObjectID {
			return allEvents[i].ObjectID < allEvents[j].ObjectID
		}
		return allEvents[i].Op < allEvents[j].Op
	})

	// 5. Write trace.csv.gz with deterministic gzip header
	traceGzPath := filepath.Join(outDir, "trace.csv.gz")
	gzFile, err := os.Create(traceGzPath)
	if err != nil {
		return trace.Meta{}, fmt.Errorf("create trace file: %w", err)
	}

	gw := gzip.NewWriter(gzFile)
	gw.Header.Comment = ""
	gw.Header.Extra = nil
	gw.Header.ModTime = time.Time{} // zero time for byte-identical determinism
	gw.Header.Name = ""
	gw.Header.OS = 255

	bw := bufio.NewWriter(gw)
	bw.WriteString(trace.ExpectedHeader + "\n")
	for _, e := range allEvents {
		fmt.Fprintf(bw, "%d,%s,%s,%d,%d\n", e.TsUnixMs, e.ObjectID, e.Op.String(), e.Status, e.SizeBytes)
	}
	if err := bw.Flush(); err != nil {
		gzFile.Close()
		return trace.Meta{}, fmt.Errorf("flush gzip buffer: %w", err)
	}
	if err := gw.Close(); err != nil {
		gzFile.Close()
		return trace.Meta{}, fmt.Errorf("close gzip writer: %w", err)
	}
	if err := gzFile.Close(); err != nil {
		return trace.Meta{}, fmt.Errorf("close trace file: %w", err)
	}

	traceSHA, err := trace.FileSHA256(traceGzPath)
	if err != nil {
		return trace.Meta{}, fmt.Errorf("hash trace file: %w", err)
	}

	// 6. Write labels.csv
	labelsPath := filepath.Join(outDir, "labels.csv")
	lf, err := os.Create(labelsPath)
	if err != nil {
		return trace.Meta{}, fmt.Errorf("create labels.csv: %w", err)
	}
	lbw := bufio.NewWriter(lf)
	lbw.WriteString("object_id,class\n")
	for _, l := range labels {
		lbw.WriteString(l + "\n")
	}
	lbw.Flush()
	lf.Close()

	// 7. Write trace.meta.json
	meta := trace.Meta{
		Schema:                "rgw-tiering-algo/trace/v1",
		Source:                "synthetic",
		GeneratorConfigSHA256: cfgSHA256,
		Seed:                  cfg.Seed,
		DaySeconds:            cfg.DaySeconds,
		StartDay:              cfg.StartDay,
		NDays:                 cfg.NDays,
		InitialStorageClass:   cfg.InitialStorageClass,
		TraceSHA256:           traceSHA,
		LabelsFile:            "labels.csv",
	}

	metaData, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return trace.Meta{}, fmt.Errorf("marshal meta: %w", err)
	}
	metaPath := filepath.Join(outDir, "trace.meta.json")
	if err := os.WriteFile(metaPath, metaData, 0644); err != nil {
		return trace.Meta{}, fmt.Errorf("write trace.meta.json: %w", err)
	}

	return meta, nil
}
