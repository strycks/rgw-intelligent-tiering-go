// SPDX-License-Identifier: LGPL-2.1-or-later

// Package gen implements synthetic access trace generation with seeded determinism.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §7, docs/PLANS/algo/FIX_v1.md §5.5, docs/PLANS/algo/FIX_v2.md §5.4
// Key Invariant: A9: Same input config and seed produces byte-identical trace output.
// Boundary: Offline synthetic trace generator creating daily count matrices and metadata.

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

const ExpectedSchema = "rgw-tiering-algo/synthetic/v3"

// LogNormalConfig defines mu and sigma parameters for lognormal distribution.
type LogNormalConfig struct {
	Mu    float64 `json:"mu"`
	Sigma float64 `json:"sigma"`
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

// Config represents the complete synthetic generator v3 configuration.
type Config struct {
	Schema           string             `json:"schema"`
	Note             string             `json:"note,omitempty"`
	Seed             int64              `json:"seed"`
	NObjects         int                `json:"n_objects"`
	NDays            int64              `json:"n_days"`
	ZipfS            float64            `json:"zipf_s"`
	TotalReadsPerDay float64            `json:"total_reads_per_day"`
	ClassWeights     map[string]float64 `json:"class_weights"`
	Decay            *DecayConfig       `json:"decay,omitempty"`
	Periodic         *PeriodicConfig    `json:"periodic,omitempty"`
	WriteOnce        *WriteOnceConfig   `json:"write_once,omitempty"`
	Burst            BurstConfig        `json:"burst"`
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

// LoadConfig loads and strictly validates synthetic generator configuration per FIX_v2 §5.4.
func LoadConfig(path string) (Config, string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, "", fmt.Errorf("read generator config %s: %w", path, err)
	}
	h := sha256.Sum256(data)
	shaHex := hex.EncodeToString(h[:])

	// 1. Raw check: UseNumber, checkNoNulls, check trailing data
	decRaw := json.NewDecoder(bytes.NewReader(data))
	decRaw.UseNumber()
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

	// 2. Validate recursive schema presence per table §5.4
	if err := validateRawPresence(raw); err != nil {
		return Config{}, "", err
	}

	// 3. Strict struct decode
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var cfg Config
	if err := dec.Decode(&cfg); err != nil {
		return Config{}, "", fmt.Errorf("schema decode error: %w", err)
	}

	// 4. Validate values
	if err := cfg.Validate(); err != nil {
		return Config{}, "", err
	}

	return cfg, shaHex, nil
}

func validateRawPresence(raw map[string]any) error {
	allowedRoot := map[string]bool{
		"schema": true, "note": true, "seed": true, "n_objects": true, "n_days": true,
		"zipf_s": true, "total_reads_per_day": true, "class_weights": true,
		"decay": true, "periodic": true, "write_once": true, "burst": true,
	}
	for k := range raw {
		if !allowedRoot[k] {
			return fmt.Errorf("field %s: unknown", k)
		}
	}

	reqRoot := []string{"schema", "seed", "n_objects", "n_days", "zipf_s", "total_reads_per_day", "class_weights", "burst"}
	for _, req := range reqRoot {
		if _, ok := raw[req]; !ok {
			return fmt.Errorf("field %s: missing", req)
		}
	}

	// Check class weights presence and active class requirement
	cwRaw, ok := raw["class_weights"].(map[string]any)
	if !ok {
		return fmt.Errorf("field class_weights: must be an object")
	}
	if len(cwRaw) == 0 {
		return fmt.Errorf("field class_weights: cannot be empty")
	}

	getClassWeight := func(name string) float64 {
		v, exists := cwRaw[name]
		if !exists {
			return 0
		}
		if num, ok := v.(json.Number); ok {
			f, _ := num.Float64()
			return f
		}
		if f, ok := v.(float64); ok {
			return f
		}
		return 0
	}

	decayWeight := getClassWeight("decay")
	if decayWeight > 0 {
		if _, ok := raw["decay"]; !ok {
			return fmt.Errorf("field decay: missing")
		}
	}
	if decayRaw, ok := raw["decay"]; ok {
		if err := validateDecayRaw(decayRaw, "decay"); err != nil {
			return err
		}
	}

	woWeight := getClassWeight("write_once")
	if woWeight > 0 {
		if _, ok := raw["write_once"]; !ok {
			return fmt.Errorf("field write_once: missing")
		}
	}
	if woRaw, ok := raw["write_once"]; ok {
		if err := validateDecayRaw(woRaw, "write_once"); err != nil {
			return err
		}
	}

	pWeight := getClassWeight("periodic")
	if pWeight > 0 {
		if _, ok := raw["periodic"]; !ok {
			return fmt.Errorf("field periodic: missing")
		}
	}
	if pRaw, ok := raw["periodic"]; ok {
		if err := validatePeriodicRaw(pRaw, "periodic"); err != nil {
			return err
		}
	}

	if bRaw, ok := raw["burst"]; ok {
		if err := validateBurstRaw(bRaw, "burst"); err != nil {
			return err
		}
	}

	return nil
}

func validateDecayRaw(v any, path string) error {
	m, ok := v.(map[string]any)
	if !ok {
		return fmt.Errorf("field %s: must be an object", path)
	}
	allowed := map[string]bool{"tau_days": true}
	for k := range m {
		if !allowed[k] {
			return fmt.Errorf("field %s.%s: unknown", path, k)
		}
	}
	tdRaw, ok := m["tau_days"]
	if !ok {
		return fmt.Errorf("field %s.tau_days: missing", path)
	}
	tdMap, ok := tdRaw.(map[string]any)
	if !ok {
		return fmt.Errorf("field %s.tau_days: must be an object", path)
	}
	allowedTd := map[string]bool{"lognormal": true}
	for k := range tdMap {
		if !allowedTd[k] {
			return fmt.Errorf("field %s.tau_days.%s: unknown", path, k)
		}
	}
	lnRaw, ok := tdMap["lognormal"]
	if !ok {
		return fmt.Errorf("field %s.tau_days.lognormal: missing", path)
	}
	lnMap, ok := lnRaw.(map[string]any)
	if !ok {
		return fmt.Errorf("field %s.tau_days.lognormal: must be an object", path)
	}
	allowedLn := map[string]bool{"mu": true, "sigma": true}
	for k := range lnMap {
		if !allowedLn[k] {
			return fmt.Errorf("field %s.tau_days.lognormal.%s: unknown", path, k)
		}
	}
	if _, ok := lnMap["mu"]; !ok {
		return fmt.Errorf("field %s.tau_days.lognormal.mu: missing", path)
	}
	if _, ok := lnMap["sigma"]; !ok {
		return fmt.Errorf("field %s.tau_days.lognormal.sigma: missing", path)
	}
	return nil
}

func validatePeriodicRaw(v any, path string) error {
	m, ok := v.(map[string]any)
	if !ok {
		return fmt.Errorf("field %s: must be an object", path)
	}
	allowed := map[string]bool{"periods": true, "peak_mult": true, "off_mult": true}
	for k := range m {
		if !allowed[k] {
			return fmt.Errorf("field %s.%s: unknown", path, k)
		}
	}
	for _, req := range []string{"periods", "peak_mult", "off_mult"} {
		if _, ok := m[req]; !ok {
			return fmt.Errorf("field %s.%s: missing", path, req)
		}
	}
	return nil
}

func validateBurstRaw(v any, path string) error {
	m, ok := v.(map[string]any)
	if !ok {
		return fmt.Errorf("field %s: must be an object", path)
	}
	allowed := map[string]bool{"p_burst": true, "burst_len_mean": true, "burst_mult": true}
	for k := range m {
		if !allowed[k] {
			return fmt.Errorf("field %s.%s: unknown", path, k)
		}
	}
	for _, req := range []string{"p_burst", "burst_len_mean", "burst_mult"} {
		if _, ok := m[req]; !ok {
			return fmt.Errorf("field %s.%s: missing", path, req)
		}
	}
	return nil
}

// Validate checks generator configuration constraints per FIX_v2 §5.4.
func (cfg *Config) Validate() error {
	if cfg.Schema != ExpectedSchema {
		return fmt.Errorf("invalid schema %q, expected %q", cfg.Schema, ExpectedSchema)
	}
	if cfg.NObjects < 1 || cfg.NObjects > 10000000 {
		return fmt.Errorf("n_objects must be in [1, 10000000], got %d", cfg.NObjects)
	}
	if cfg.NDays < 1 || cfg.NDays > 100000 {
		return fmt.Errorf("n_days must be in [1, 100000], got %d", cfg.NDays)
	}
	if math.IsNaN(cfg.ZipfS) || math.IsInf(cfg.ZipfS, 0) || cfg.ZipfS < 0 {
		return fmt.Errorf("zipf_s must be >= 0, got %v", cfg.ZipfS)
	}
	if math.IsNaN(cfg.TotalReadsPerDay) || math.IsInf(cfg.TotalReadsPerDay, 0) || cfg.TotalReadsPerDay < 0 {
		return fmt.Errorf("total_reads_per_day must be >= 0, got %v", cfg.TotalReadsPerDay)
	}

	if len(cfg.ClassWeights) == 0 {
		return fmt.Errorf("class_weights cannot be empty")
	}
	allowedClasses := map[string]bool{"decay": true, "steady": true, "periodic": true, "write_once": true}
	classSum := 0.0
	for k, w := range cfg.ClassWeights {
		if !allowedClasses[k] {
			return fmt.Errorf("unknown class_weights key %q", k)
		}
		if math.IsNaN(w) || math.IsInf(w, 0) || w < 0 {
			return fmt.Errorf("class_weights[%s] must be finite >= 0, got %v", k, w)
		}
		classSum += w
	}
	if classSum <= 0 {
		return fmt.Errorf("class_weights total sum must be > 0")
	}

	if cfg.ClassWeights["decay"] > 0 {
		if cfg.Decay == nil {
			return fmt.Errorf("decay block required when class_weights.decay > 0")
		}
	}
	if cfg.Decay != nil {
		if math.IsNaN(cfg.Decay.TauDays.Lognormal.Mu) || math.IsInf(cfg.Decay.TauDays.Lognormal.Mu, 0) {
			return fmt.Errorf("decay.tau_days.lognormal.mu must be finite")
		}
		if math.IsNaN(cfg.Decay.TauDays.Lognormal.Sigma) || math.IsInf(cfg.Decay.TauDays.Lognormal.Sigma, 0) || cfg.Decay.TauDays.Lognormal.Sigma < 0 {
			return fmt.Errorf("decay.tau_days.lognormal.sigma must be >= 0, got %v", cfg.Decay.TauDays.Lognormal.Sigma)
		}
	}

	if cfg.ClassWeights["write_once"] > 0 {
		if cfg.WriteOnce == nil {
			return fmt.Errorf("write_once block required when class_weights.write_once > 0")
		}
	}
	if cfg.WriteOnce != nil {
		if math.IsNaN(cfg.WriteOnce.TauDays.Lognormal.Mu) || math.IsInf(cfg.WriteOnce.TauDays.Lognormal.Mu, 0) {
			return fmt.Errorf("write_once.tau_days.lognormal.mu must be finite")
		}
		if math.IsNaN(cfg.WriteOnce.TauDays.Lognormal.Sigma) || math.IsInf(cfg.WriteOnce.TauDays.Lognormal.Sigma, 0) || cfg.WriteOnce.TauDays.Lognormal.Sigma < 0 {
			return fmt.Errorf("write_once.tau_days.lognormal.sigma must be >= 0, got %v", cfg.WriteOnce.TauDays.Lognormal.Sigma)
		}
	}

	if cfg.ClassWeights["periodic"] > 0 {
		if cfg.Periodic == nil {
			return fmt.Errorf("periodic block required when class_weights.periodic > 0")
		}
	}
	if cfg.Periodic != nil {
		if len(cfg.Periodic.Periods) == 0 {
			return fmt.Errorf("periodic.periods cannot be empty")
		}
		for _, p := range cfg.Periodic.Periods {
			if p < 1 {
				return fmt.Errorf("periodic.periods must all be >= 1, got %d", p)
			}
		}
		if math.IsNaN(cfg.Periodic.PeakMult) || math.IsInf(cfg.Periodic.PeakMult, 0) || cfg.Periodic.PeakMult < 0 {
			return fmt.Errorf("periodic.peak_mult must be >= 0, got %v", cfg.Periodic.PeakMult)
		}
		if math.IsNaN(cfg.Periodic.OffMult) || math.IsInf(cfg.Periodic.OffMult, 0) || cfg.Periodic.OffMult < 0 {
			return fmt.Errorf("periodic.off_mult must be >= 0, got %v", cfg.Periodic.OffMult)
		}
	}

	// Burst
	if math.IsNaN(cfg.Burst.PBurst) || math.IsInf(cfg.Burst.PBurst, 0) || cfg.Burst.PBurst < 0 || cfg.Burst.PBurst > 1.0 {
		return fmt.Errorf("burst.p_burst must be in [0, 1], got %v", cfg.Burst.PBurst)
	}
	if math.IsNaN(cfg.Burst.BurstLenMean) || math.IsInf(cfg.Burst.BurstLenMean, 0) || cfg.Burst.BurstLenMean < 1.0 {
		return fmt.Errorf("burst.burst_len_mean must be >= 1, got %v", cfg.Burst.BurstLenMean)
	}
	if math.IsNaN(cfg.Burst.BurstMult) || math.IsInf(cfg.Burst.BurstMult, 0) || cfg.Burst.BurstMult < 0 {
		return fmt.Errorf("burst.burst_mult must be >= 0, got %v", cfg.Burst.BurstMult)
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

// FileWriter abstracts file writing for fault injection in tests.
type FileWriter interface {
	io.Writer
	Flush() error
	Close() error
}

type osFileWriter struct {
	f  *os.File
	bw *bufio.Writer
}

func (w *osFileWriter) Write(p []byte) (int, error) {
	return w.bw.Write(p)
}

func (w *osFileWriter) Flush() error {
	return w.bw.Flush()
}

func (w *osFileWriter) Close() error {
	flushErr := w.bw.Flush()
	closeErr := w.f.Close()
	if flushErr != nil {
		return flushErr
	}
	return closeErr
}

// FileWriterOpener is a hook for tests to inject custom writers.
var FileWriterOpener func(path string) (FileWriter, error)

func openFileWriter(path string) (FileWriter, error) {
	if FileWriterOpener != nil {
		return FileWriterOpener(path)
	}
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	return &osFileWriter{f: f, bw: bufio.NewWriter(f)}, nil
}

// Generate executes seeded synthetic trace generation producing trace.csv.gz and trace.meta.json per FIX_v2 §5.4.
// Invariant: A9: Same input config and seed produces byte-identical trace output.
func Generate(cfg Config, cfgSHA256 string, outDir string) (trace.Meta, error) {
	if err := os.MkdirAll(outDir, 0755); err != nil {
		return trace.Meta{}, fmt.Errorf("create outDir %s: %w", outDir, err)
	}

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

	// Class items sorted by name
	var classItems []weightedItem
	for k, w := range cfg.ClassWeights {
		classItems = append(classItems, weightedItem{name: k, weight: w})
	}
	sort.Slice(classItems, func(a, b int) bool { return classItems[a].name < classItems[b].name })

	traceGzPath := filepath.Join(outDir, "trace.csv.gz")
	gzFile, err := openFileWriter(traceGzPath)
	if err != nil {
		return trace.Meta{}, fmt.Errorf("create %s: %w", filepath.Base(traceGzPath), err)
	}

	gw := gzip.NewWriter(gzFile)
	gw.Header.Comment = ""
	gw.Header.Extra = nil
	gw.Header.ModTime = time.Time{} // zero time for byte-identical determinism
	gw.Header.Name = ""
	gw.Header.OS = 255

	bw := bufio.NewWriter(gw)

	// Write header: object_id,class,y_0,...,y_{n-1}
	var sb strings.Builder
	sb.WriteString("object_id,class")
	for d := int64(0); d < cfg.NDays; d++ {
		fmt.Fprintf(&sb, ",y_%d", d)
	}
	sb.WriteString("\n")
	if _, err := bw.WriteString(sb.String()); err != nil {
		gzFile.Close()
		return trace.Meta{}, fmt.Errorf("write %s: %w", filepath.Base(traceGzPath), err)
	}

	// 2. Generate per object
	for i := 0; i < cfg.NObjects; i++ {
		objID := fmt.Sprintf("obj_%07d", i)
		rng := rand.New(rand.NewPCG(uint64(cfg.Seed), uint64(i)))
		baseI := baseAccessRates[i]
		className := pickWeighted(classItems, rng)

		var tau float64
		switch className {
		case "decay":
			tau = SampleLognormal(cfg.Decay.TauDays.Lognormal.Mu, cfg.Decay.TauDays.Lognormal.Sigma, rng)
		case "write_once":
			tau = SampleLognormal(cfg.WriteOnce.TauDays.Lognormal.Mu, cfg.WriteOnce.TauDays.Lognormal.Sigma, rng)
		}

		var period int64
		var phase int64
		if className == "periodic" {
			pIdx := rng.IntN(len(cfg.Periodic.Periods))
			period = cfg.Periodic.Periods[pIdx]
			phase = rng.Int64N(period)
		}

		var rowSb strings.Builder
		fmt.Fprintf(&rowSb, "%s,%s", objID, className)

		burstRemaining := int64(0)
		for d := int64(0); d < cfg.NDays; d++ {
			if burstRemaining <= 0 {
				if cfg.Burst.PBurst > 0 && rng.Float64() < cfg.Burst.PBurst {
					burstRemaining = SampleGeometric(cfg.Burst.BurstLenMean, rng)
				}
			}

			burstMult := 1.0
			if burstRemaining > 0 {
				burstMult = cfg.Burst.BurstMult
				burstRemaining--
			}

			age := float64(d)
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
			reads := SamplePoisson(lam, rng)
			var put uint64
			if d == 0 {
				put = 1 // Invariant: L2 (FIX_v2 §2): PUT at day 0
			}
			yD := uint64(reads) + put
			if yD > 4294967295 {
				gzFile.Close()
				return trace.Meta{}, fmt.Errorf("daily count %d on day %d exceeds uint32 max", yD, d)
			}
			fmt.Fprintf(&rowSb, ",%d", yD)
		}
		rowSb.WriteString("\n")

		if _, err := bw.WriteString(rowSb.String()); err != nil {
			gzFile.Close()
			return trace.Meta{}, fmt.Errorf("write %s: %w", filepath.Base(traceGzPath), err)
		}
	}

	if err := bw.Flush(); err != nil {
		gzFile.Close()
		return trace.Meta{}, fmt.Errorf("flush %s: %w", filepath.Base(traceGzPath), err)
	}
	if err := gw.Close(); err != nil {
		gzFile.Close()
		return trace.Meta{}, fmt.Errorf("close %s: %w", filepath.Base(traceGzPath), err)
	}
	if err := gzFile.Flush(); err != nil {
		gzFile.Close()
		return trace.Meta{}, fmt.Errorf("flush %s: %w", filepath.Base(traceGzPath), err)
	}
	if err := gzFile.Close(); err != nil {
		return trace.Meta{}, fmt.Errorf("close %s: %w", filepath.Base(traceGzPath), err)
	}

	traceSHA, err := trace.FileSHA256(traceGzPath)
	if err != nil {
		return trace.Meta{}, fmt.Errorf("hash %s: %w", filepath.Base(traceGzPath), err)
	}

	// 3. Write trace.meta.json
	meta := trace.Meta{
		Schema:                "rgw-tiering-algo/trace/v2",
		Source:                "synthetic",
		GeneratorConfigSHA256: &cfgSHA256,
		Seed:                  &cfg.Seed,
		NDays:                 cfg.NDays,
		NObjects:              int64(cfg.NObjects),
		TraceSHA256:           traceSHA,
	}

	metaData, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return trace.Meta{}, fmt.Errorf("marshal meta: %w", err)
	}

	metaPath := filepath.Join(outDir, "trace.meta.json")
	metaFile, err := openFileWriter(metaPath)
	if err != nil {
		return trace.Meta{}, fmt.Errorf("create %s: %w", filepath.Base(metaPath), err)
	}
	if _, err := metaFile.Write(metaData); err != nil {
		metaFile.Close()
		return trace.Meta{}, fmt.Errorf("write %s: %w", filepath.Base(metaPath), err)
	}
	if _, err := metaFile.Write([]byte("\n")); err != nil {
		metaFile.Close()
		return trace.Meta{}, fmt.Errorf("write %s: %w", filepath.Base(metaPath), err)
	}
	if err := metaFile.Flush(); err != nil {
		metaFile.Close()
		return trace.Meta{}, fmt.Errorf("flush %s: %w", filepath.Base(metaPath), err)
	}
	if err := metaFile.Close(); err != nil {
		return trace.Meta{}, fmt.Errorf("close %s: %w", filepath.Base(metaPath), err)
	}

	return meta, nil
}
