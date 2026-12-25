// SPDX-License-Identifier: LGPL-2.1-or-later

// Package gen tests synthetic trace generator properties, statistical models, and invariants.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §14.2, docs/PLANS/algo/FIX_v2.md §5.4, §10.2
// Key Invariant: A9: Byte-identical determinism; statistical adherence of Poisson, Zipf, periodic, and burst models.
// Boundary: Verification of synthetic trace generation logic and output canonical format.

package gen_test

import (
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/strycks/rgw-tiering-algo/internal/gen"
	"github.com/strycks/rgw-tiering-algo/internal/trace"
)

func findAlgoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("failed to find algo root")
		}
		dir = parent
	}
}

// TestU_GEN_01 verifies that running tiny.json twice yields byte-identical trace and meta.
func TestU_GEN_01(t *testing.T) {
	root := findAlgoRoot(t)
	cfgPath := filepath.Join(root, "examples", "synthetic", "tiny.json")
	cfg, shaHex, err := gen.LoadConfig(cfgPath)
	if err != nil {
		t.Fatalf("load tiny.json: %v", err)
	}

	dir1 := filepath.Join(t.TempDir(), "run1")
	dir2 := filepath.Join(t.TempDir(), "run2")

	meta1, err := gen.Generate(cfg, shaHex, dir1)
	if err != nil {
		t.Fatalf("run1 generate: %v", err)
	}
	meta2, err := gen.Generate(cfg, shaHex, dir2)
	if err != nil {
		t.Fatalf("run2 generate: %v", err)
	}

	if meta1.TraceSHA256 != meta2.TraceSHA256 {
		t.Errorf("trace SHA mismatch: %s vs %s", meta1.TraceSHA256, meta2.TraceSHA256)
	}

	// Compare trace.csv.gz, trace.meta.json byte-for-byte
	for _, fname := range []string{"trace.csv.gz", "trace.meta.json"} {
		b1, err := os.ReadFile(filepath.Join(dir1, fname))
		if err != nil {
			t.Fatal(err)
		}
		b2, err := os.ReadFile(filepath.Join(dir2, fname))
		if err != nil {
			t.Fatal(err)
		}
		if string(b1) != string(b2) {
			t.Errorf("file %s is not byte-identical across identical runs", fname)
		}
	}
}

// TestU_GEN_02 verifies that altering the seed changes the trace.
func TestU_GEN_02(t *testing.T) {
	root := findAlgoRoot(t)
	cfgPath := filepath.Join(root, "examples", "synthetic", "tiny.json")
	cfg, shaHex, err := gen.LoadConfig(cfgPath)
	if err != nil {
		t.Fatalf("load tiny.json: %v", err)
	}

	dir1 := filepath.Join(t.TempDir(), "seed1")
	dir2 := filepath.Join(t.TempDir(), "seed2")

	meta1, err := gen.Generate(cfg, shaHex, dir1)
	if err != nil {
		t.Fatalf("run1 generate: %v", err)
	}

	cfg.Seed += 999
	meta2, err := gen.Generate(cfg, shaHex, dir2)
	if err != nil {
		t.Fatalf("run2 generate: %v", err)
	}

	if meta1.TraceSHA256 == meta2.TraceSHA256 {
		t.Errorf("expected different trace SHA for different seeds, got identical %s", meta1.TraceSHA256)
	}
}

// TestU_GEN_03 verifies Poisson sampling across lambda in {0.5, 5, 50, 500} over 200k samples (mean, var within +-2%).
func TestU_GEN_03(t *testing.T) {
	lambdas := []float64{0.5, 5.0, 50.0, 500.0}
	N := 200000

	for _, lam := range lambdas {
		rng := rand.New(rand.NewPCG(42, uint64(lam*10)))
		var sum float64
		var sumSq float64

		for i := 0; i < N; i++ {
			x := float64(gen.SamplePoisson(lam, rng))
			sum += x
			sumSq += x * x
		}

		mean := sum / float64(N)
		variance := (sumSq - float64(N)*mean*mean) / float64(N-1)

		meanErr := math.Abs(mean-lam) / lam
		varErr := math.Abs(variance-lam) / lam

		if meanErr > 0.02 {
			t.Errorf("lambda %.1f mean %.4f relative error %.2f%% exceeds +-2%%", lam, mean, meanErr*100)
		}
		if varErr > 0.02 {
			t.Errorf("lambda %.1f variance %.4f relative error %.2f%% exceeds +-2%%", lam, variance, varErr*100)
		}
	}
}

// TestU_GEN_04 verifies Zipf popularity for steady class: regression slope of log(reads) vs log(rank) in -1 +- 0.1 per FIX_v2 §10.2.
func TestU_GEN_04(t *testing.T) {
	cfg := gen.Config{
		Schema:           "rgw-tiering-algo/synthetic/v3",
		Seed:             12345,
		NObjects:         1000,
		NDays:            200,
		ZipfS:            1.0,
		TotalReadsPerDay: 5000,
		ClassWeights:     map[string]float64{"steady": 1.0},
		Burst: gen.BurstConfig{
			PBurst:       0,
			BurstLenMean: 1,
			BurstMult:    1,
		},
	}

	outDir := filepath.Join(t.TempDir(), "zipf_trace")
	validSHA := strings.Repeat("a", 64)
	_, err := gen.Generate(cfg, validSHA, outDir)
	if err != nil {
		t.Fatalf("generate: %v", err)
	}

	tr, err := trace.Load(filepath.Join(outDir, "trace.csv.gz"), 2000)
	if err != nil {
		t.Fatalf("load: %v", err)
	}

	var readCounts []float64
	for _, row := range tr.Rows {
		reads := int64(0)
		for d, c := range row.Counts {
			if d == 0 {
				if c > 1 {
					reads += int64(c - 1)
				}
			} else {
				reads += int64(c)
			}
		}
		readCounts = append(readCounts, float64(reads))
	}

	sort.Slice(readCounts, func(i, j int) bool { return readCounts[i] > readCounts[j] })

	// Fit log(reads) ~ a + b * log(rank)
	var sumX, sumY, sumXY, sumXX float64
	n := 0.0
	limit := 500
	if len(readCounts) < limit {
		limit = len(readCounts)
	}

	for r := 1; r <= limit; r++ {
		if readCounts[r-1] <= 0 {
			continue
		}
		x := math.Log(float64(r))
		y := math.Log(readCounts[r-1])
		sumX += x
		sumY += y
		sumXY += x * y
		sumXX += x * x
		n++
	}

	slope := (n*sumXY - sumX*sumY) / (n*sumXX - sumX*sumX)
	if slope < -1.1 || slope > -0.9 {
		t.Errorf("Zipf regression slope %.4f outside expected range [-1.1, -0.9]", slope)
	}
}

// TestU_GEN_05 verifies periodic class with off_mult=0 has reads strictly on (d - phase) mod period == 0 per FIX_v2 §10.2.
func TestU_GEN_05(t *testing.T) {
	cfg := gen.Config{
		Schema:           "rgw-tiering-algo/synthetic/v3",
		Seed:             555,
		NObjects:         5,
		NDays:            30,
		ZipfS:            1.0,
		TotalReadsPerDay: 1000,
		ClassWeights:     map[string]float64{"periodic": 1.0},
		Periodic:         &gen.PeriodicConfig{Periods: []int64{7}, PeakMult: 5.0, OffMult: 0.0},
		Burst:            gen.BurstConfig{PBurst: 0, BurstLenMean: 1, BurstMult: 1},
	}

	outDir := filepath.Join(t.TempDir(), "periodic_trace")
	validSHA := strings.Repeat("a", 64)
	_, err := gen.Generate(cfg, validSHA, outDir)
	if err != nil {
		t.Fatalf("generate: %v", err)
	}

	tr, err := trace.Load(filepath.Join(outDir, "trace.csv.gz"), 10)
	if err != nil {
		t.Fatalf("load: %v", err)
	}

	for _, row := range tr.Rows {
		var readDays []int64
		for d, count := range row.Counts {
			if d == 0 {
				if count > 1 {
					readDays = append(readDays, int64(d))
				}
			} else {
				if count > 0 {
					readDays = append(readDays, int64(d))
				}
			}
		}

		if len(readDays) == 0 {
			continue
		}
		phase := readDays[0] % 7
		for _, d := range readDays {
			if d%7 != phase {
				t.Errorf("object %s read on day %d (mod 7 = %d); expected phase %d with off_mult=0", row.ID, d, d%7, phase)
			}
		}
	}
}

// TestU_GEN_06 verifies burst p_burst=1 increases mean reads by approx burst_mult (+-10%).
func TestU_GEN_06(t *testing.T) {
	baseCfg := gen.Config{
		Schema:           "rgw-tiering-algo/synthetic/v3",
		Seed:             777,
		NObjects:         200,
		NDays:            50,
		ZipfS:            1.0,
		TotalReadsPerDay: 2000,
		ClassWeights:     map[string]float64{"steady": 1.0},
		Burst:            gen.BurstConfig{PBurst: 0, BurstLenMean: 1, BurstMult: 1},
	}

	// 1. Without burst
	validSHA := strings.Repeat("a", 64)
	outNoBurst := filepath.Join(t.TempDir(), "no_burst")
	_, err := gen.Generate(baseCfg, validSHA, outNoBurst)
	if err != nil {
		t.Fatal(err)
	}

	// 2. With 100% burst and mult=10.0
	burstCfg := baseCfg
	burstCfg.Burst = gen.BurstConfig{
		PBurst:       1.0,
		BurstLenMean: 100.0,
		BurstMult:    10.0,
	}
	outBurst := filepath.Join(t.TempDir(), "with_burst")
	_, err = gen.Generate(burstCfg, validSHA, outBurst)
	if err != nil {
		t.Fatal(err)
	}

	countReads := func(dir string) int64 {
		tr, err := trace.Load(filepath.Join(dir, "trace.csv.gz"), 500)
		if err != nil {
			t.Fatal(err)
		}
		var cnt int64
		for _, row := range tr.Rows {
			for d, c := range row.Counts {
				if d == 0 {
					if c > 1 {
						cnt += int64(c - 1)
					}
				} else {
					cnt += int64(c)
				}
			}
		}
		return cnt
	}

	nNoBurst := countReads(outNoBurst)
	nBurst := countReads(outBurst)

	ratio := float64(nBurst) / float64(nNoBurst)
	if ratio < 9.0 || ratio > 11.0 {
		t.Errorf("burst ratio %.3f outside expected [9.0, 11.0]", ratio)
	}
}

// TestU_GEN_08 verifies generated trace can be read by trace.Load reader, all y_0 >= 1, sorted IDs, class in weights per FIX_v2 §10.2.
func TestU_GEN_08(t *testing.T) {
	root := findAlgoRoot(t)
	cfgPath := filepath.Join(root, "examples", "synthetic", "tiny.json")
	cfg, shaHex, err := gen.LoadConfig(cfgPath)
	if err != nil {
		t.Fatal(err)
	}

	outDir := filepath.Join(t.TempDir(), "gen08")
	_, err = gen.Generate(cfg, shaHex, outDir)
	if err != nil {
		t.Fatal(err)
	}

	tr, err := trace.Load(filepath.Join(outDir, "trace.csv.gz"), 100)
	if err != nil {
		t.Fatalf("trace.Load failed: %v", err)
	}

	if len(tr.Rows) != cfg.NObjects {
		t.Fatalf("expected %d rows, got %d", cfg.NObjects, len(tr.Rows))
	}

	for i, row := range tr.Rows {
		// All y_0 >= 1
		if row.Counts[0] < 1 {
			t.Errorf("row %d object %s has y_0 = %d, want >= 1", i, row.ID, row.Counts[0])
		}
		// Strictly increasing IDs
		if i > 0 {
			prevID := tr.Rows[i-1].ID
			if row.ID <= prevID {
				t.Errorf("row %d object %s not strictly greater than prev %s", i, row.ID, prevID)
			}
		}
		// Class in class_weights with weight > 0
		w := cfg.ClassWeights[row.Class]
		if w <= 0 {
			t.Errorf("object %s has inactive or unknown class %q", row.ID, row.Class)
		}
	}
}

type faultyWriter struct {
	failOn string
}

func (f *faultyWriter) Write(p []byte) (int, error) {
	if f.failOn == "write" {
		return 0, fmt.Errorf("injected write error")
	}
	return len(p), nil
}

func (f *faultyWriter) Flush() error {
	if f.failOn == "flush" {
		return fmt.Errorf("injected flush error")
	}
	return nil
}

func (f *faultyWriter) Close() error {
	if f.failOn == "close" {
		return fmt.Errorf("injected close error")
	}
	return nil
}

// TestU_GEN_09 tests configuration validation and fault injection per FIX_v2 §5.4 and §10.2.
func TestU_GEN_09(t *testing.T) {
	root := findAlgoRoot(t)
	validData, err := os.ReadFile(filepath.Join(root, "examples", "synthetic", "tiny.json"))
	if err != nil {
		t.Fatal(err)
	}

	mutate := func(fn func(m map[string]any)) string {
		var m map[string]any
		if err := json.Unmarshal(validData, &m); err != nil {
			t.Fatal(err)
		}
		fn(m)
		out, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		return string(out)
	}

	testErr := func(name, jsonContent string) {
		t.Run("config_"+name, func(t *testing.T) {
			tmpDir := t.TempDir()
			cfgPath := filepath.Join(tmpDir, "config.json")
			if err := os.WriteFile(cfgPath, []byte(jsonContent), 0644); err != nil {
				t.Fatal(err)
			}
			_, _, err := gen.LoadConfig(cfgPath)
			if err == nil {
				t.Fatalf("case %s: expected error, got nil", name)
			}
		})
	}

	// 1. Missing required root fields
	reqFields := []string{"schema", "seed", "n_objects", "n_days", "zipf_s", "total_reads_per_day", "class_weights", "burst"}
	for _, f := range reqFields {
		testErr("missing_"+f, mutate(func(m map[string]any) { delete(m, f) }))
	}

	// 2. Null on required fields
	for _, f := range reqFields {
		testErr("null_"+f, mutate(func(m map[string]any) { m[f] = nil }))
	}

	// 3. Removed obsolete keys
	removedKeys := []string{
		"start_day", "size", "delete", "noise", "create_op_weights",
		"p_overwrite", "day_seconds", "initial_storage_class", "preexisting_fraction",
	}
	for _, k := range removedKeys {
		testErr("removed_key_"+k, mutate(func(m map[string]any) { m[k] = 1 }))
	}

	// 4. Class active missing block
	testErr("active_decay_missing_block", mutate(func(m map[string]any) {
		m["class_weights"] = map[string]float64{"decay": 1.0}
		delete(m, "decay")
	}))

	// 5. Class weight 0 missing block -> OK
	t.Run("class_weight_0_missing_block_ok", func(t *testing.T) {
		content := mutate(func(m map[string]any) {
			m["class_weights"] = map[string]float64{"steady": 1.0}
			delete(m, "decay")
			delete(m, "write_once")
			delete(m, "periodic")
		})
		tmpDir := t.TempDir()
		cfgPath := filepath.Join(tmpDir, "config.json")
		if err := os.WriteFile(cfgPath, []byte(content), 0644); err != nil {
			t.Fatal(err)
		}
		cfg, _, err := gen.LoadConfig(cfgPath)
		if err != nil {
			t.Fatalf("expected success when inactive class block missing, got: %v", err)
		}
		if cfg.ClassWeights["steady"] != 1.0 {
			t.Fatalf("unexpected steady weight: %v", cfg.ClassWeights["steady"])
		}
	})

	// 6. Class weight 0 with invalid block -> error
	testErr("class_weight_0_invalid_block", mutate(func(m map[string]any) {
		m["class_weights"] = map[string]float64{"steady": 1.0}
		delete(m, "write_once")
		delete(m, "periodic")
		m["decay"] = map[string]any{"wrong_key": 123}
	}))

	// 7. Fault injection on file writing: write, flush, close
	cfg, sha, err := gen.LoadConfig(filepath.Join(root, "examples", "synthetic", "tiny.json"))
	if err != nil {
		t.Fatal(err)
	}

	for _, failStage := range []string{"write", "flush", "close"} {
		t.Run("fault_"+failStage, func(t *testing.T) {
			gen.FileWriterOpener = func(path string) (gen.FileWriter, error) {
				return &faultyWriter{failOn: failStage}, nil
			}
			defer func() { gen.FileWriterOpener = nil }()

			outDir := t.TempDir()
			_, err := gen.Generate(cfg, sha, outDir)
			if err == nil {
				t.Fatalf("expected error on fault stage %s, got nil", failStage)
			}
			// Must include filename
			if !strings.Contains(err.Error(), "trace.csv.gz") && !strings.Contains(err.Error(), "trace.meta.json") {
				t.Errorf("error %q does not contain file name", err.Error())
			}
		})
	}
}
