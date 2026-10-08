// Package gen tests synthetic trace generator properties, statistical models, and invariants.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §14.2
// Key Invariant: A9: Byte-identical determinism; statistical adherence of Poisson, Zipf, periodic, and burst models.
// Boundary: Verification of synthetic trace generation logic and output canonical format.

package gen_test

import (
	"bufio"
	"encoding/json"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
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

// TestU_GEN_01 verifies that running tiny.json twice yields byte-identical trace, meta, and labels.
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

	// Compare trace.csv.gz, trace.meta.json, labels.csv byte-for-byte
	for _, fname := range []string{"trace.csv.gz", "trace.meta.json", "labels.csv"} {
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

// TestU_GEN_04 verifies Zipf popularity for steady class: regression slope of log(reads) vs log(rank) in -1 +- 0.1.
func TestU_GEN_04(t *testing.T) {
	cfg := gen.Config{
		Schema:              "rgw-tiering-algo/synthetic/v2",
		Seed:                12345,
		NObjects:            1000,
		StartDay:            1000,
		NDays:               200,
		DaySeconds:          86400,
		InitialStorageClass: "STANDARD",
		PreexistingFraction: 1.0,
		ZipfS:               1.0,
		TotalReadsPerDay:    5000,
		ClassWeights:        map[string]float64{"steady": 1.0},
		Size:                gen.SizeConfig{Min: 1024, Max: 1024},
		CreateOpWeights:     map[string]float64{"PUT": 1.0},
	}

	outDir := filepath.Join(t.TempDir(), "zipf_trace")
	meta, err := gen.Generate(cfg, "fake_sha", outDir)
	if err != nil {
		t.Fatalf("generate: %v", err)
	}

	reader, err := trace.OpenCanonical(filepath.Join(outDir, "trace.csv.gz"), filepath.Join(outDir, "trace.meta.json"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer reader.Close()

	counts := make(map[string]int64)
	for {
		e, err := reader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if e.Op == trace.OpGet && e.Status == 200 {
			counts[e.ObjectID]++
		}
	}

	if len(counts) == 0 {
		t.Fatal("no get events counted")
	}

	// Sort objects by access count descending to infer rank
	var readCounts []float64
	for _, c := range counts {
		readCounts = append(readCounts, float64(c))
	}
	sort.Slice(readCounts, func(i, j int) bool { return readCounts[i] > readCounts[j] })

	// Fit log(reads) ~ a + b * log(rank)
	var sumX, sumY, sumXY, sumXX float64
	n := 0.0
	// Sample ranks from 1 to 500 to avoid tail noise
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
	_ = meta
}

// TestU_GEN_05 verifies periodic class with off_mult=0 has reads strictly on (d - phase) mod period == 0.
func TestU_GEN_05(t *testing.T) {
	cfg := gen.Config{
		Schema:              "rgw-tiering-algo/synthetic/v2",
		Seed:                555,
		NObjects:            5,
		StartDay:            100,
		NDays:               30,
		DaySeconds:          86400,
		InitialStorageClass: "STANDARD",
		PreexistingFraction: 1.0,
		ZipfS:               1.0,
		TotalReadsPerDay:    1000,
		ClassWeights:        map[string]float64{"periodic": 1.0},
		Periodic:            gen.PeriodicConfig{Periods: []int64{7}, PeakMult: 5.0, OffMult: 0.0},
		Size:                gen.SizeConfig{Min: 1024, Max: 1024},
		CreateOpWeights:     map[string]float64{"PUT": 1.0},
	}

	outDir := filepath.Join(t.TempDir(), "periodic_trace")
	_, err := gen.Generate(cfg, "fake_sha", outDir)
	if err != nil {
		t.Fatalf("generate: %v", err)
	}

	reader, err := trace.OpenCanonical(filepath.Join(outDir, "trace.csv.gz"), filepath.Join(outDir, "trace.meta.json"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer reader.Close()

	// Per-object access days
	objDays := make(map[string][]int64)
	for {
		e, err := reader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if e.Op == trace.OpGet && e.Status == 200 {
			day := trace.DayOf(e.TsUnixMs, 86400)
			objDays[e.ObjectID] = append(objDays[e.ObjectID], day)
		}
	}

	for obj, days := range objDays {
		if len(days) == 0 {
			continue
		}
		// All days for this object must have the same (day mod 7)
		phase := days[0] % 7
		for _, d := range days {
			if d%7 != phase {
				t.Errorf("object %s read event on day %d (mod 7 = %d); expected phase %d with off_mult=0", obj, d, d%7, phase)
			}
		}
	}
}

// TestU_GEN_06 verifies burst p_burst=1 increases mean reads by approx burst_mult (+-10%).
func TestU_GEN_06(t *testing.T) {
	baseCfg := gen.Config{
		Schema:              "rgw-tiering-algo/synthetic/v2",
		Seed:                777,
		NObjects:            200,
		StartDay:            100,
		NDays:               50,
		DaySeconds:          86400,
		InitialStorageClass: "STANDARD",
		PreexistingFraction: 1.0,
		ZipfS:               1.0,
		TotalReadsPerDay:    2000,
		ClassWeights:        map[string]float64{"steady": 1.0},
		Size:                gen.SizeConfig{Min: 1024, Max: 1024},
		CreateOpWeights:     map[string]float64{"PUT": 1.0},
	}

	// 1. Without burst
	outNoBurst := filepath.Join(t.TempDir(), "no_burst")
	_, err := gen.Generate(baseCfg, "fake", outNoBurst)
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
	_, err = gen.Generate(burstCfg, "fake", outBurst)
	if err != nil {
		t.Fatal(err)
	}

	countReads := func(dir string) int64 {
		r, err := trace.OpenCanonical(filepath.Join(dir, "trace.csv.gz"), filepath.Join(dir, "trace.meta.json"))
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()
		var cnt int64
		for {
			e, err := r.Next()
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			if e.Op == trace.OpGet && e.Status == 200 {
				cnt++
			}
		}
		return cnt
	}

	nNoBurst := countReads(outNoBurst)
	nBurst := countReads(outBurst)

	ratio := float64(nBurst) / float64(nNoBurst)
	// Expected ratio ~ 10.0 (+-10%) => [9.0, 11.0]
	if ratio < 9.0 || ratio > 11.0 {
		t.Errorf("burst ratio %.3f outside expected [9.0, 11.0]", ratio)
	}
}

// TestU_GEN_07 verifies size clamps in [min, max] and lognormal-only median approx e^mu (+-5%).
func TestU_GEN_07(t *testing.T) {
	mu := 12.0
	minSize := int64(100)
	maxSize := int64(10_000_000)

	cfg := gen.Config{
		Schema:              "rgw-tiering-algo/synthetic/v2",
		Seed:                888,
		NObjects:            2000,
		StartDay:            100,
		NDays:               1,
		DaySeconds:          86400,
		InitialStorageClass: "STANDARD",
		PreexistingFraction: 1.0,
		ZipfS:               1.0,
		TotalReadsPerDay:    100,
		ClassWeights:        map[string]float64{"steady": 1.0},
		Size: gen.SizeConfig{
			Mix: []gen.SizeComponent{
				{Weight: 1.0, Lognormal: &gen.LogNormalConfig{Mu: mu, Sigma: 1.0}},
			},
			Min: minSize,
			Max: maxSize,
		},
		CreateOpWeights: map[string]float64{"PUT": 1.0},
	}

	outDir := filepath.Join(t.TempDir(), "size_trace")
	_, err := gen.Generate(cfg, "fake", outDir)
	if err != nil {
		t.Fatal(err)
	}

	r, err := trace.OpenCanonical(filepath.Join(outDir, "trace.csv.gz"), filepath.Join(outDir, "trace.meta.json"))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	var sizes []float64
	for {
		e, err := r.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if e.Op == trace.OpPut {
			if e.SizeBytes < minSize || e.SizeBytes > maxSize {
				t.Fatalf("size %d outside [%d, %d]", e.SizeBytes, minSize, maxSize)
			}
			sizes = append(sizes, float64(e.SizeBytes))
		}
	}

	sort.Float64s(sizes)
	median := sizes[len(sizes)/2]
	expectedMedian := math.Exp(mu)

	relErr := math.Abs(median-expectedMedian) / expectedMedian
	if relErr > 0.05 {
		t.Errorf("median size %.1f deviates by %.2f%% from expected %.1f (limit +-5%%)", median, relErr*100, expectedMedian)
	}
}

// TestU_GEN_08 verifies generated trace can be read by canonical reader, is sorted, and first event is counted creation op.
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

	reader, err := trace.OpenCanonical(filepath.Join(outDir, "trace.csv.gz"), filepath.Join(outDir, "trace.meta.json"))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()

	seenObjects := make(map[string]bool)
	creationOpCounts := make(map[string]int)
	var prevTs int64 = -1

	for {
		e, err := reader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("unexpected read error: %v", err)
		}

		if prevTs >= 0 && e.TsUnixMs < prevTs {
			t.Fatalf("trace out of order: ts %d < %d", e.TsUnixMs, prevTs)
		}
		prevTs = e.TsUnixMs

		if e.Status == 200 && (e.Op == trace.OpPut || e.Op == trace.OpCopyDest || e.Op == trace.OpCompleteMPU) {
			creationOpCounts[e.ObjectID]++
		}

		if !seenObjects[e.ObjectID] {
			seenObjects[e.ObjectID] = true
			if e.ObjectID == "bucket_root" {
				// LIST noise
				continue
			}
			// First event must be counted creation op
			if !trace.Counted(e.Op, e.Status) {
				t.Errorf("first event for %s was uncounted op %v status %d", e.ObjectID, e.Op, e.Status)
			}
			if e.Op != trace.OpPut && e.Op != trace.OpCopyDest && e.Op != trace.OpCompleteMPU {
				t.Errorf("first event for %s was not creation op: %v", e.ObjectID, e.Op)
			}
		}
	}

	if len(creationOpCounts) == 0 {
		t.Fatal("no creation events found in trace")
	}
	for objID, count := range creationOpCounts {
		if objID != "bucket_root" && count != 1 {
			t.Errorf("object %s had %d creation events, want exactly 1", objID, count)
		}
	}

	// Verify labels.csv exists and is readable
	labelsFile := filepath.Join(outDir, "labels.csv")
	lf, err := os.Open(labelsFile)
	if err != nil {
		t.Fatal(err)
	}
	defer lf.Close()

	scanner := bufio.NewScanner(lf)
	lineCount := 0
	for scanner.Scan() {
		line := scanner.Text()
		if lineCount == 0 && line != "object_id,class" {
			t.Errorf("labels header mismatch: %s", line)
		}
		lineCount++
	}
	if lineCount != cfg.NObjects+1 {
		t.Errorf("expected %d lines in labels.csv, got %d", cfg.NObjects+1, lineCount)
	}
}

// TestU_GEN_09 tests fail-closed validation of generator v2 configuration.
// Spec: FIX_v1 §5.5, §11.2.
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

	runCase := func(name string, jsonStr string) {
		t.Run(name, func(t *testing.T) {
			tmpDir := t.TempDir()
			cfgPath := filepath.Join(tmpDir, "config.json")
			if err := os.WriteFile(cfgPath, []byte(jsonStr), 0644); err != nil {
				t.Fatal(err)
			}
			_, _, err := gen.LoadConfig(cfgPath)
			if err == nil {
				t.Fatalf("case %s: expected error, got nil", name)
			}
		})
	}

	// Table §5.5 constraints
	runCase("n_objects_zero", mutate(func(m map[string]any) { m["n_objects"] = 0 }))
	runCase("n_days_zero", mutate(func(m map[string]any) { m["n_days"] = 0 }))
	runCase("start_day_negative", mutate(func(m map[string]any) { m["start_day"] = -1 }))
	runCase("day_seconds_zero", mutate(func(m map[string]any) { m["day_seconds"] = 0 }))
	runCase("missing_day_seconds", mutate(func(m map[string]any) { delete(m, "day_seconds") }))
	runCase("empty_initial_storage_class", mutate(func(m map[string]any) { m["initial_storage_class"] = "" }))
	runCase("preexisting_fraction_greater_one", mutate(func(m map[string]any) { m["preexisting_fraction"] = 1.5 }))
	runCase("preexisting_age_negative_sigma", mutate(func(m map[string]any) {
		m["preexisting_fraction"] = 0.5
		m["preexisting_age_days"] = map[string]any{"lognormal": map[string]any{"mu": 1.0, "sigma": -1.0}}
	}))
	runCase("zipf_s_negative", mutate(func(m map[string]any) { m["zipf_s"] = -0.5 }))
	runCase("total_reads_negative", mutate(func(m map[string]any) { m["total_reads_per_day"] = -10 }))
	runCase("class_weights_empty", mutate(func(m map[string]any) { m["class_weights"] = map[string]any{} }))
	runCase("class_weights_unknown", mutate(func(m map[string]any) { m["class_weights"] = map[string]any{"unknown": 1.0} }))
	runCase("class_weights_negative", mutate(func(m map[string]any) { m["class_weights"] = map[string]any{"steady": -1.0} }))
	runCase("class_weights_sum_zero", mutate(func(m map[string]any) { m["class_weights"] = map[string]any{"steady": 0.0} }))
	runCase("decay_negative_sigma", mutate(func(m map[string]any) {
		m["class_weights"] = map[string]any{"decay": 1.0}
		m["decay"] = map[string]any{"tau_days": map[string]any{"lognormal": map[string]any{"mu": 1.0, "sigma": -1.0}}}
	}))
	runCase("write_once_negative_sigma", mutate(func(m map[string]any) {
		m["class_weights"] = map[string]any{"write_once": 1.0}
		m["write_once"] = map[string]any{"tau_days": map[string]any{"lognormal": map[string]any{"mu": 1.0, "sigma": -1.0}}}
	}))
	runCase("periodic_empty_periods", mutate(func(m map[string]any) {
		m["class_weights"] = map[string]any{"periodic": 1.0}
		m["periodic"] = map[string]any{"periods": []any{}, "peak_mult": 2.0, "off_mult": 0.0}
	}))
	runCase("periodic_zero_period", mutate(func(m map[string]any) {
		m["class_weights"] = map[string]any{"periodic": 1.0}
		m["periodic"] = map[string]any{"periods": []any{0}, "peak_mult": 2.0, "off_mult": 0.0}
	}))
	runCase("periodic_negative_peak", mutate(func(m map[string]any) {
		m["class_weights"] = map[string]any{"periodic": 1.0}
		m["periodic"] = map[string]any{"periods": []any{7}, "peak_mult": -1.0, "off_mult": 0.0}
	}))
	runCase("burst_p_negative", mutate(func(m map[string]any) {
		m["burst"] = map[string]any{"p_burst": -0.1, "burst_len_mean": 2.0, "burst_mult": 2.0}
	}))
	runCase("burst_len_less_one", mutate(func(m map[string]any) {
		m["burst"] = map[string]any{"p_burst": 0.1, "burst_len_mean": 0.5, "burst_mult": 2.0}
	}))
	runCase("burst_mult_negative", mutate(func(m map[string]any) {
		m["burst"] = map[string]any{"p_burst": 0.1, "burst_len_mean": 2.0, "burst_mult": -1.0}
	}))
	runCase("size_empty_mix", mutate(func(m map[string]any) {
		m["size"] = map[string]any{"mix": []any{}, "min": 1, "max": 100}
	}))
	runCase("size_min_gt_max", mutate(func(m map[string]any) {
		sz := m["size"].(map[string]any)
		sz["min"] = 100
		sz["max"] = 10
	}))
	runCase("size_min_negative", mutate(func(m map[string]any) {
		sz := m["size"].(map[string]any)
		sz["min"] = -1
	}))
	runCase("delete_fraction_invalid", mutate(func(m map[string]any) {
		del := m["delete"].(map[string]any)
		del["delete_fraction"] = 1.2
	}))
	runCase("noise_p_head_invalid", mutate(func(m map[string]any) {
		ns := m["noise"].(map[string]any)
		ns["p_head"] = 1.5
	}))
	runCase("create_op_unknown", mutate(func(m map[string]any) {
		m["create_op_weights"] = map[string]any{"UNKNOWN_OP": 1.0}
	}))
	runCase("forbidden_p_overwrite", mutate(func(m map[string]any) {
		m["p_overwrite"] = 0.05
	}))
	runCase("unknown_root_key", mutate(func(m map[string]any) {
		m["random_bogus_key"] = "hello"
	}))
}
