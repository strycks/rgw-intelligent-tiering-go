// Package gen implements synthetic access trace generation with seeded determinism.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §7
// Key Invariant: A9: Same input config and seed produces byte-identical trace output.
// Boundary: Offline synthetic trace generator creating canonical CSV and metadata files.

package gen

import (
	"bufio"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/strycks/rgw-tiering-algo/internal/trace"
)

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
	POverwrite          float64            `json:"p_overwrite"`
	Delete              DeleteConfig       `json:"delete"`
	Noise               NoiseConfig        `json:"noise"`
	CreateOpWeights     map[string]float64 `json:"create_op_weights"`
}

// LoadConfig loads and unmarshals synthetic generator configuration from JSON.
func LoadConfig(path string) (Config, string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, "", fmt.Errorf("read generator config: %w", err)
	}
	h := sha256.Sum256(data)
	shaHex := hex.EncodeToString(h[:])

	var cfg Config
	if err := json.Unmarshal(data, &cfg); err != nil {
		return Config{}, "", fmt.Errorf("parse generator config: %w", err)
	}
	if cfg.DaySeconds <= 0 {
		cfg.DaySeconds = 86400
	}
	if cfg.InitialStorageClass == "" {
		cfg.InitialStorageClass = "STANDARD"
	}
	return cfg, shaHex, nil
}

type weightedItem struct {
	name   string
	weight float64
}

func pickWeighted(items []weightedItem, rng *rand.Rand) string {
	total := 0.0
	for _, it := range items {
		total += it.weight
	}
	if total <= 0 {
		return items[0].name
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

	var val float64
	if comp.Lognormal != nil {
		val = SampleLognormal(comp.Lognormal.Mu, comp.Lognormal.Sigma, rng)
	} else if comp.Pareto != nil {
		val = SamplePareto(comp.Pareto.Xm, comp.Pareto.Alpha, rng)
	} else {
		val = float64(cfg.Min)
	}

	sizeInt := int64(math.Round(val))
	if cfg.Min > 0 && sizeInt < cfg.Min {
		sizeInt = cfg.Min
	}
	if cfg.Max > 0 && sizeInt > cfg.Max {
		sizeInt = cfg.Max
	}
	return sizeInt
}

// Generate runs the seeded synthetic generator and writes output files.
// Invariant: A9: Same input config and seed produces byte-identical trace output.
func Generate(cfg Config, cfgSHA256 string, outDir string) (trace.Meta, error) {
	if err := os.MkdirAll(outDir, 0755); err != nil {
		return trace.Meta{}, fmt.Errorf("create outDir %s: %w", outDir, err)
	}

	// 1. Setup Zipf harmonic sum and random rank permutation
	hSum := 0.0
	for k := 1; k <= cfg.NObjects; k++ {
		hSum += math.Pow(float64(k), -cfg.ZipfS)
	}

	permRNG := rand.New(rand.NewPCG(uint64(cfg.Seed), 0))
	ranks := permRNG.Perm(cfg.NObjects) // 0..N-1

	// Prepare class choices
	var classItems []weightedItem
	for k, v := range cfg.ClassWeights {
		classItems = append(classItems, weightedItem{name: k, weight: v})
	}
	sort.Slice(classItems, func(i, j int) bool { return classItems[i].name < classItems[j].name })

	// Prepare create op choices
	var opItems []weightedItem
	for k, v := range cfg.CreateOpWeights {
		opItems = append(opItems, weightedItem{name: k, weight: v})
	}
	sort.Slice(opItems, func(i, j int) bool { return opItems[i].name < opItems[j].name })
	if len(opItems) == 0 {
		opItems = []weightedItem{{name: "PUT", weight: 1.0}}
	}

	labels := make([]string, cfg.NObjects)
	var allEvents []trace.Event

	// 2. Generate each object with independent per-object RNG
	for i := 0; i < cfg.NObjects; i++ {
		objID := fmt.Sprintf("obj_%06d", i)
		objRNG := rand.New(rand.NewPCG(uint64(cfg.Seed), uint64(i+1)))

		// Class assignment
		className := pickWeighted(classItems, objRNG)
		labels[i] = fmt.Sprintf("%s,%s", objID, className)

		// Create op assignment
		createOpStr := pickWeighted(opItems, objRNG)
		createOp, _ := trace.ParseOp(createOpStr)

		// Initial size
		currSize := sampleSize(cfg.Size, objRNG)

		// Creation day & initial age
		isPreexisting := objRNG.Float64() < cfg.PreexistingFraction
		var createDay int64
		var initialAge float64
		if isPreexisting {
			createDay = cfg.StartDay
			initialAge = SampleLognormal(cfg.PreexistingAgeDays.Lognormal.Mu, cfg.PreexistingAgeDays.Lognormal.Sigma, objRNG)
		} else {
			createDay = cfg.StartDay + objRNG.Int64N(cfg.NDays)
			initialAge = 0.0
		}

		// Popularity base_i
		rank := ranks[i] + 1
		baseI := cfg.TotalReadsPerDay * math.Pow(float64(rank), -cfg.ZipfS) / hSum

		// Class parameters
		var tau float64
		if className == "decay" {
			tau = SampleLognormal(cfg.Decay.TauDays.Lognormal.Mu, cfg.Decay.TauDays.Lognormal.Sigma, objRNG)
		} else if className == "write_once" {
			tau = SampleLognormal(cfg.WriteOnce.TauDays.Lognormal.Mu, cfg.WriteOnce.TauDays.Lognormal.Sigma, objRNG)
		}

		var period int64 = 7
		var phase int64 = 0
		if className == "periodic" {
			if len(cfg.Periodic.Periods) > 0 {
				period = cfg.Periodic.Periods[objRNG.IntN(len(cfg.Periodic.Periods))]
			}
			phase = objRNG.Int64N(period)
		}

		// Delete lifetime
		deleteDay := int64(-1)
		if objRNG.Float64() < cfg.Delete.DeleteFraction {
			lifetime := SampleLognormal(cfg.Delete.LifetimeDays.Lognormal.Mu, cfg.Delete.LifetimeDays.Lognormal.Sigma, objRNG)
			dDay := createDay + int64(math.Round(lifetime))
			if dDay < cfg.StartDay+cfg.NDays {
				deleteDay = dDay
			}
		}

		lastDay := cfg.StartDay + cfg.NDays - 1
		if deleteDay >= 0 && deleteDay-1 < lastDay {
			lastDay = deleteDay - 1
		}

		// Creation event at createDay (offset 0 ms ensures it precedes any read/noise on createDay)
		createTs := createDay * cfg.DaySeconds * 1000
		allEvents = append(allEvents, trace.Event{
			TsUnixMs:  createTs,
			ObjectID:  objID,
			Op:        createOp,
			Status:    200,
			SizeBytes: currSize,
		})

		// Daily timeline
		burstRemaining := int64(0)
		for d := createDay; d <= lastDay; d++ {
			// Overwrite check (d > createDay)
			if d > createDay && cfg.POverwrite > 0 && objRNG.Float64() < cfg.POverwrite {
				currSize = sampleSize(cfg.Size, objRNG)
				putOffset := 1 + objRNG.Int64N(cfg.DaySeconds*1000-1)
				allEvents = append(allEvents, trace.Event{
					TsUnixMs:  d*cfg.DaySeconds*1000 + putOffset,
					ObjectID:  objID,
					Op:        trace.OpPut,
					Status:    200,
					SizeBytes: currSize,
				})
			}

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

			lam := baseI * shape * burstMult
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
