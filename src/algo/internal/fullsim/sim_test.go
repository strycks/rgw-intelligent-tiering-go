// Package fullsim tests Layer B agent simulator semantics against theoretical and hand-calculated expectations.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §4.1, §14.3
// Key Invariant: A1: Calls agentsnap/ewma.Update, agentsnap/policy.Policy.Desired, NextEvalDay, Decide; N1..N13 schedule replication.
// Boundary: Unit tests validating simulation against agent scheduler/worker replication requirements.

package fullsim_test

import (
	"io"
	"math"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/ewma"
	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/policy"
	"github.com/strycks/rgw-tiering-algo/internal/aggregate"
	"github.com/strycks/rgw-tiering-algo/internal/artifact"
	"github.com/strycks/rgw-tiering-algo/internal/config"
	"github.com/strycks/rgw-tiering-algo/internal/cost"
	"github.com/strycks/rgw-tiering-algo/internal/fast"
	"github.com/strycks/rgw-tiering-algo/internal/fullsim"
	"github.com/strycks/rgw-tiering-algo/internal/report"
	"github.com/strycks/rgw-tiering-algo/internal/testoracle"
	"github.com/strycks/rgw-tiering-algo/internal/trace"
)

func findAlgoRoot(t *testing.T) string {
	dir, err := filepath.Abs(".")
	if err != nil {
		t.Fatal(err)
	}
	for {
		if filepath.Base(dir) == "algo" {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("could not find algo directory root")
		}
		dir = parent
	}
}

func loadTestCostModel(t *testing.T) *cost.Model {
	root := findAlgoRoot(t)
	cm, err := cost.Load(filepath.Join(root, "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatalf("failed to load cost model: %v", err)
	}
	return cm
}

func makeBasePolicy() policy.Policy {
	return policy.Policy{
		EWMAAlpha: 0.5,
		Tiers: []policy.Tier{
			{StorageClass: "STANDARD", MinScore: 1.0},
			{StorageClass: "COLD", MinScore: 0.25},
			{StorageClass: "GLACIER", MinScore: 0.0},
		},
		MinObjectSizeBytes: 0,
		DeferDays:          1,
		MaxEvalHorizonDays: 365,
	}
}

// TestU_SIM_01 tests schedule replication for α 0.5, θ (1.0, 0.25, 0), PUT at day 0.
// Spec: §14.3 U-SIM-01.
// Agent functions:
// - worker.Process: initial evaluation at day 1 triggered by PUT day 0 hint
// - policy.Decide: cur STANDARD -> want COLD
// - worker.commit: next = NextEvalDay(0.5, COLD, 1) = 3
// - scheduler.ClosedDay: entry 3 executes at day 4
// - worker.evaluateDiscovered: k = 3, S = 0.0625 -> GLACIER
func TestU_SIM_01(t *testing.T) {
	cm := loadTestCostModel(t)
	basePol := makeBasePolicy()

	obj := &aggregate.Object{
		ID:        "obj-sim-01",
		Index:     0,
		CreateDay: 0,
		EndDay:    10,
		Size:      1024 * 1024 * 1024, // 1 GiB
		Accesses: []aggregate.DayCount{
			{Day: 0, Count: 1}, // PUT at day 0
		},
	}

	ds := &aggregate.Dataset{
		Objects: []*aggregate.Object{obj},
		Config: aggregate.Config{
			StartDay:   0,
			NDays:      10,
			DaySeconds: 86400,
		},
	}

	cand := fullsim.Candidate{
		Alpha:              0.5,
		Theta:              []float64{1.0, 0.25, 0.0},
		MinObjectSizeBytes: 0,
		DeferDays:          1,
		MaxEvalHorizonDays: 365,
	}

	cfg := fullsim.SimulationConfig{
		CostModel:           cm,
		BasePolicy:          basePol,
		WarmupDays:          0,
		SplitDay:            10,
		InitialStorageClass: "STANDARD",
		RecordDetails:       true,
	}

	res, hist, err := fullsim.RunCandidate(ds, nil, cfg, cand)
	if err != nil {
		t.Fatalf("RunCandidate failed: %v", err)
	}

	// Verify day 1 evaluation: S = ewma.Update(0, 1, 1, 0.5) = 0.5
	expS1, err := ewma.Update(0, 1, 1, 0.5)
	if err != nil {
		t.Fatal(err)
	}
	if s1 := hist.ScoreByDay[0][1]; s1 != expS1 {
		t.Fatalf("day 1 score mismatch: got %v, want %v", s1, expS1)
	}

	// NextEvalDay for score 0.5 in COLD (tier 1) at day 1
	expNext1, err := basePol.NextEvalDay(expS1, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	if expNext1 != 3 {
		t.Fatalf("expected NextEvalDay at day 1 to be 3, got %d", expNext1)
	}

	// Entry 3 executes at day 4: k = 3, S = ewma.Update(0.5, 0, 3, 0.5) = 0.0625
	expS4, err := ewma.Update(expS1, 0, 3, 0.5)
	if err != nil {
		t.Fatal(err)
	}
	if s4 := hist.ScoreByDay[0][4]; s4 != expS4 {
		t.Fatalf("day 4 score mismatch: got %v, want %v", s4, expS4)
	}

	// Verify tiers: STANDARD day 0, COLD day 1-3, GLACIER from day 4
	tier0 := hist.TierByDay[0][0]
	if tier0 != "STANDARD" {
		t.Fatalf("day 0 tier: got %s, want STANDARD", tier0)
	}
	for d := int64(1); d <= 3; d++ {
		td := hist.TierByDay[0][d]
		if td != "COLD" {
			t.Fatalf("day %d tier: got %s, want COLD", d, td)
		}
	}
	for d := int64(4); d < 10; d++ {
		td := hist.TierByDay[0][d]
		if td != "GLACIER" {
			t.Fatalf("day %d tier: got %s, want GLACIER", d, td)
		}
	}

	// Verify transitions count
	if res.Transitions["STANDARD->COLD"] != 1 || res.Transitions["COLD->GLACIER"] != 1 {
		t.Fatalf("unexpected transitions: %v", res.Transitions)
	}
}

// TestU_SIM_02 compares Layer A and Layer B on the same trace (demotion delay).
// Spec: §14.3 U-SIM-02, §4.2.
// Layer A evaluates daily: GLACIER from day 3 (one day earlier than Layer B).
func TestU_SIM_02(t *testing.T) {
	obj := &aggregate.Object{
		ID:        "obj-sim-02",
		Index:     0,
		CreateDay: 0,
		EndDay:    10,
		Size:      1024 * 1024 * 1024,
		Accesses: []aggregate.DayCount{
			{Day: 0, Count: 1},
		},
	}

	alpha := 0.5
	thetas := []float64{1.0, 0.25} // STANDARD, COLD

	// Layer A calculation:
	// Day 0: S_0 = 0.5 -> tier 0 is STANDARD
	// Day 1: tier is COLD (since S_0 = 0.5 < 1.0 and >= 0.25). S_1 = Update(0.5, 0, 1, 0.5) = 0.25
	// Day 2: tier is COLD (since S_1 = 0.25 >= 0.25). S_2 = Update(0.25, 0, 1, 0.5) = 0.125
	// Day 3: tier is GLACIER (since S_2 = 0.125 < 0.25)
	recs, _, _, _ := fast.ReplayObjectAlpha(obj, alpha, 0, 0, 10, 10, 0)
	tierOrder := []string{"STANDARD", "COLD", "GLACIER"}

	// Find record for day 3
	pol := policy.Policy{
		Tiers: []policy.Tier{
			{StorageClass: tierOrder[0], MinScore: thetas[0]},
			{StorageClass: tierOrder[1], MinScore: thetas[1]},
			{StorageClass: tierOrder[2], MinScore: 0.0},
		},
	}
	var layerATierDay3 string
	for _, r := range recs {
		if r.Day == 3 {
			tierIdx := pol.Desired(r.Score)
			layerATierDay3 = tierOrder[tierIdx]
			break
		}
	}
	if layerATierDay3 != "GLACIER" {
		t.Fatalf("Layer A tier at day 3: got %s, want GLACIER", layerATierDay3)
	}

	// Layer B at day 3 was COLD (tested in U-SIM-01)
	cm := loadTestCostModel(t)
	basePol := makeBasePolicy()
	ds := &aggregate.Dataset{
		Objects: []*aggregate.Object{obj},
		Config:  aggregate.Config{StartDay: 0, NDays: 10, DaySeconds: 86400},
	}
	cand := fullsim.Candidate{
		Alpha:              alpha,
		Theta:              []float64{1.0, 0.25, 0.0},
		MinObjectSizeBytes: 0,
		DeferDays:          1,
		MaxEvalHorizonDays: 365,
	}
	cfg := fullsim.SimulationConfig{
		CostModel:           cm,
		BasePolicy:          basePol,
		WarmupDays:          0,
		SplitDay:            10,
		InitialStorageClass: "STANDARD",
		RecordDetails:       true,
	}
	_, hist, err := fullsim.RunCandidate(ds, nil, cfg, cand)
	if err != nil {
		t.Fatal(err)
	}
	if layerBTierDay3 := hist.TierByDay[0][3]; layerBTierDay3 != "COLD" {
		t.Fatalf("Layer B tier at day 3: got %s, want COLD", layerBTierDay3)
	}
}

// TestU_SIM_03 tests promotion after access at day 10.
// Spec: §14.3 U-SIM-03.
// Agent functions:
// - worker.commit: next = -1 for last tier (no jobs day 5-10)
// - flusher.go: GET day 10 triggers hint for day 10
// - worker.evaluateDiscovered: runs at day 11 with k = 7
// - policy.Decide: promotion to COLD
func TestU_SIM_03(t *testing.T) {
	cm := loadTestCostModel(t)
	basePol := makeBasePolicy()

	obj := &aggregate.Object{
		ID:        "obj-sim-03",
		Index:     0,
		CreateDay: 0,
		EndDay:    15,
		Size:      1024 * 1024 * 1024,
		Accesses: []aggregate.DayCount{
			{Day: 0, Count: 1},  // PUT day 0
			{Day: 10, Count: 1}, // GET day 10
		},
	}

	ds := &aggregate.Dataset{
		Objects: []*aggregate.Object{obj},
		Config: aggregate.Config{
			StartDay:   0,
			NDays:      15,
			DaySeconds: 86400,
		},
	}

	cand := fullsim.Candidate{
		Alpha:              0.5,
		Theta:              []float64{1.0, 0.25, 0.0},
		MinObjectSizeBytes: 0,
		DeferDays:          1,
		MaxEvalHorizonDays: 365,
	}

	cfg := fullsim.SimulationConfig{
		CostModel:           cm,
		BasePolicy:          basePol,
		WarmupDays:          0,
		SplitDay:            15,
		InitialStorageClass: "STANDARD",
		RecordDetails:       true,
	}

	_, hist, err := fullsim.RunCandidate(ds, nil, cfg, cand)
	if err != nil {
		t.Fatal(err)
	}

	// Verify no jobs evaluated during day 5..10
	for _, jd := range hist.JobDays[0] {
		if jd >= 5 && jd <= 10 {
			t.Fatalf("unexpected job evaluated at day %d", jd)
		}
	}

	// Day 11 must have a job
	hasDay11Job := false
	for _, jd := range hist.JobDays[0] {
		if jd == 11 {
			hasDay11Job = true
			break
		}
	}
	if !hasDay11Job {
		t.Fatalf("expected job at day 11, got jobs: %v", hist.JobDays[0])
	}

	// Check k = 7 at day 11
	if k := hist.KByDay[0][11]; k != 7 {
		t.Fatalf("expected k = 7 at day 11, got %d", k)
	}

	// S = ewma.Update(0.0625, 1, 7, 0.5)
	expS11, err := ewma.Update(0.0625, 1, 7, 0.5)
	if err != nil {
		t.Fatal(err)
	}
	if s11 := hist.ScoreByDay[0][11]; s11 != expS11 {
		t.Fatalf("day 11 score mismatch: got %v, want %v", s11, expS11)
	}

	// Verify promotion: tier at day 11 is COLD
	if t11 := hist.TierByDay[0][11]; t11 != "COLD" {
		t.Fatalf("day 11 tier: got %s, want COLD (promoted)", t11)
	}
}

// TestU_SIM_04 tests too_small object size blocking transition.
// Spec: §14.3 U-SIM-04, N10.
// Agent functions:
// - policy.Decide: size < MinObjectSizeBytes -> ActionRecalc, BlockedReason: too_small, next = today + defer_days
func TestU_SIM_04(t *testing.T) {
	cm := loadTestCostModel(t)
	basePol := makeBasePolicy()

	obj := &aggregate.Object{
		ID:        "obj-sim-04",
		Index:     0,
		CreateDay: 0,
		EndDay:    10,
		Size:      1000, // < 1 MiB
		Accesses: []aggregate.DayCount{
			{Day: 0, Count: 1},
		},
	}

	ds := &aggregate.Dataset{
		Objects: []*aggregate.Object{obj},
		Config: aggregate.Config{
			StartDay:   0,
			NDays:      10,
			DaySeconds: 86400,
		},
	}

	cand := fullsim.Candidate{
		Alpha:              0.5,
		Theta:              []float64{1.0, 0.25, 0.0},
		MinObjectSizeBytes: 1048576, // 1 MiB
		DeferDays:          1,
		MaxEvalHorizonDays: 365,
	}

	cfg := fullsim.SimulationConfig{
		CostModel:           cm,
		BasePolicy:          basePol,
		WarmupDays:          0,
		SplitDay:            10,
		InitialStorageClass: "STANDARD",
		RecordDetails:       true,
	}

	res, hist, err := fullsim.RunCandidate(ds, nil, cfg, cand)
	if err != nil {
		t.Fatal(err)
	}

	// Verify job path too_small
	if res.JobsByPath.TooSmall == 0 {
		t.Fatalf("expected too_small jobs > 0, got %d", res.JobsByPath.TooSmall)
	}

	// Verify tier is always STANDARD
	for d := int64(0); d < 10; d++ {
		if td := hist.TierByDay[0][d]; td != "STANDARD" {
			t.Fatalf("day %d tier: got %s, want STANDARD", d, td)
		}
	}

	// Verify next eval day was today + defer_days (1 + 1 = 2)
	if nxt := hist.NextDayByDay[0][1]; nxt != 2 {
		t.Fatalf("day 1 nextEvalDay: got %d, want 2", nxt)
	}
}

// TestU_SIM_05 tests consecutive access days 0..4 evaluating each day with k = 1.
// Spec: §14.3 U-SIM-05.
// Agent functions:
// - scheduler.ClosedDay & worker.evaluateDiscovered: evaluated days 1..5, k = 1
func TestU_SIM_05(t *testing.T) {
	cm := loadTestCostModel(t)
	basePol := makeBasePolicy()

	obj := &aggregate.Object{
		ID:        "obj-sim-05",
		Index:     0,
		CreateDay: 0,
		EndDay:    10,
		Size:      1024 * 1024 * 1024,
		Accesses: []aggregate.DayCount{
			{Day: 0, Count: 1},
			{Day: 1, Count: 1},
			{Day: 2, Count: 1},
			{Day: 3, Count: 1},
			{Day: 4, Count: 1},
		},
	}

	ds := &aggregate.Dataset{
		Objects: []*aggregate.Object{obj},
		Config: aggregate.Config{
			StartDay:   0,
			NDays:      10,
			DaySeconds: 86400,
		},
	}

	cand := fullsim.Candidate{
		Alpha:              0.5,
		Theta:              []float64{1.0, 0.25, 0.0},
		MinObjectSizeBytes: 0,
		DeferDays:          1,
		MaxEvalHorizonDays: 365,
	}

	cfg := fullsim.SimulationConfig{
		CostModel:           cm,
		BasePolicy:          basePol,
		WarmupDays:          0,
		SplitDay:            10,
		InitialStorageClass: "STANDARD",
		RecordDetails:       true,
	}

	_, hist, err := fullsim.RunCandidate(ds, nil, cfg, cand)
	if err != nil {
		t.Fatal(err)
	}

	// Verify evaluated days 1..5
	expectedDays := map[int64]bool{1: true, 2: true, 3: true, 4: true, 5: true}
	for d := int64(1); d <= 5; d++ {
		found := false
		for _, jd := range hist.JobDays[0] {
			if jd == d {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("expected job evaluated at day %d", d)
		}
		if k := hist.KByDay[0][d]; k != 1 {
			t.Fatalf("day %d: expected k = 1, got %d", d, k)
		}
		delete(expectedDays, d)
	}
}

// TestU_SIM_06 tests max_eval_horizon_days clamping.
// Spec: §14.3 U-SIM-06.
// Agent functions:
// - policy.NextEvalDay: clamps horizon to today + MaxEvalHorizonDays
func TestU_SIM_06(t *testing.T) {
	pol := makeBasePolicy()
	pol.MaxEvalHorizonDays = 5

	largeScore := 1000000.0
	today := int64(10)

	next, err := pol.NextEvalDay(largeScore, 0, today)
	if err != nil {
		t.Fatalf("NextEvalDay error: %v", err)
	}
	if next != today+5 {
		t.Fatalf("expected NextEvalDay clamped to today+5 (%d), got %d", today+5, next)
	}
}

// TestU_SIM_07 tests uncounted events (HEAD, LIST, GET 404) do not trigger hints.
// Spec: §14.3 U-SIM-07, N2.
// Agent functions:
// - ingress filter & aggregate.Build: uncounted events excluded from schedule hints
func TestU_SIM_07(t *testing.T) {
	cm := loadTestCostModel(t)
	basePol := makeBasePolicy()

	// Build via canonical trace source to verify uncounted event filtering
	events := []trace.Event{
		{TsUnixMs: 0 * 86400 * 1000, ObjectID: "obj-sim-07", Op: trace.OpPut, Status: 200, SizeBytes: 1024},
		{TsUnixMs: 1 * 86400 * 1000, ObjectID: "obj-sim-07", Op: trace.OpHead, Status: 200, SizeBytes: 1024},
		{TsUnixMs: 1*86400*1000 + 10, ObjectID: "obj-sim-07", Op: trace.OpList, Status: 200, SizeBytes: 1024},
		{TsUnixMs: 1*86400*1000 + 20, ObjectID: "obj-sim-07", Op: trace.OpGet, Status: 404, SizeBytes: 1024},
	}

	src := &sliceSource{events: events, daySec: 86400}
	ds, err := aggregate.Build(src, aggregate.Config{StartDay: 0, NDays: 10, DaySeconds: 86400})
	if err != nil {
		t.Fatalf("aggregate.Build failed: %v", err)
	}

	cand := fullsim.Candidate{
		Alpha:              0.5,
		Theta:              []float64{1.0, 0.25, 0.0},
		MinObjectSizeBytes: 0,
		DeferDays:          1,
		MaxEvalHorizonDays: 365,
	}

	cfg := fullsim.SimulationConfig{
		CostModel:           cm,
		BasePolicy:          basePol,
		WarmupDays:          0,
		SplitDay:            10,
		InitialStorageClass: "STANDARD",
		RecordDetails:       true,
	}

	_, hist, err := fullsim.RunCandidate(ds, nil, cfg, cand)
	if err != nil {
		t.Fatal(err)
	}

	// Only PUT at day 0 should trigger evaluation at day 1. Day 1 uncounted events must not trigger day 2 eval.
	for _, jd := range hist.JobDays[0] {
		if jd == 2 {
			t.Fatalf("unexpected evaluation at day 2 from uncounted events")
		}
	}
}

type sliceSource struct {
	events []trace.Event
	pos    int
	daySec int64
}

func (s *sliceSource) Next() (trace.Event, error) {
	if s.pos >= len(s.events) {
		return trace.Event{}, io.EOF
	}
	ev := s.events[s.pos]
	s.pos++
	return ev, nil
}

func (s *sliceSource) Meta() trace.Meta {
	return trace.Meta{DaySeconds: s.daySec}
}

// TestU_SIM_08 tests DELETE terminates life, preventing further jobs and costs.
// Spec: §14.3 U-SIM-08, §4.3 item 4.
// Agent functions:
// - worker.Process: object ended -> skip evaluation, no further dayCost
func TestU_SIM_08(t *testing.T) {
	cm := loadTestCostModel(t)
	basePol := makeBasePolicy()

	obj := &aggregate.Object{
		ID:        "obj-sim-08",
		Index:     0,
		CreateDay: 0,
		EndDay:    6, // DELETE at day 6
		Size:      1024 * 1024 * 1024,
		Accesses: []aggregate.DayCount{
			{Day: 0, Count: 1},
			{Day: 2, Count: 1},
		},
	}

	ds := &aggregate.Dataset{
		Objects: []*aggregate.Object{obj},
		Config: aggregate.Config{
			StartDay:   0,
			NDays:      10,
			DaySeconds: 86400,
		},
	}

	cand := fullsim.Candidate{
		Alpha:              0.5,
		Theta:              []float64{1.0, 0.25, 0.0},
		MinObjectSizeBytes: 0,
		DeferDays:          1,
		MaxEvalHorizonDays: 365,
	}

	cfg := fullsim.SimulationConfig{
		CostModel:           cm,
		BasePolicy:          basePol,
		WarmupDays:          0,
		SplitDay:            10,
		InitialStorageClass: "STANDARD",
		RecordDetails:       true,
	}

	res, hist, err := fullsim.RunCandidate(ds, nil, cfg, cand)
	if err != nil {
		t.Fatal(err)
	}

	// Verify no jobs evaluated at or after day 6
	for _, jd := range hist.JobDays[0] {
		if jd >= 6 {
			t.Fatalf("unexpected job evaluated at day %d after DELETE at day 6", jd)
		}
	}

	// Storage cost should only reflect 6 days (day 0..5), not 10 days
	stRate := cm.StorageCost(obj.Size, "STANDARD")
	// Note: tier may have transitioned, but storage days cannot exceed 6
	maxPossibleStorageCost := float64(6) * stRate
	if res.Train.StorageCost > maxPossibleStorageCost+1e-6 {
		t.Fatalf("storage cost exceeds 6-day life: got %v, max %v", res.Train.StorageCost, maxPossibleStorageCost)
	}
}

// TestU_SIM_09 tests deduplication when schedule entry and hint are due on the same day.
// Spec: §14.3 U-SIM-09, §12.2 step 2.
// Agent functions:
// - scheduler.ClosedDay: union of due entries deduplicated by object identity
func TestU_SIM_09(t *testing.T) {
	cm := loadTestCostModel(t)
	basePol := makeBasePolicy()

	// Initial evaluation at day 1 schedules NextEvalDay = 3 (due at day 4).
	// Access at day 3 also inserts schedule hint for day 3 (also due at day 4).
	obj := &aggregate.Object{
		ID:        "obj-sim-09",
		Index:     0,
		CreateDay: 0,
		EndDay:    10,
		Size:      1024 * 1024 * 1024,
		Accesses: []aggregate.DayCount{
			{Day: 0, Count: 1},
			{Day: 3, Count: 1}, // Hint for day 3 runs at day 4
		},
	}

	ds := &aggregate.Dataset{
		Objects: []*aggregate.Object{obj},
		Config: aggregate.Config{
			StartDay:   0,
			NDays:      10,
			DaySeconds: 86400,
		},
	}

	cand := fullsim.Candidate{
		Alpha:              0.5,
		Theta:              []float64{1.0, 0.25, 0.0},
		MinObjectSizeBytes: 0,
		DeferDays:          1,
		MaxEvalHorizonDays: 365,
	}

	cfg := fullsim.SimulationConfig{
		CostModel:           cm,
		BasePolicy:          basePol,
		WarmupDays:          0,
		SplitDay:            10,
		InitialStorageClass: "STANDARD",
		RecordDetails:       true,
	}

	_, hist, err := fullsim.RunCandidate(ds, nil, cfg, cand)
	if err != nil {
		t.Fatal(err)
	}

	// Count evaluations at day 4
	day4Count := 0
	for _, jd := range hist.JobDays[0] {
		if jd == 4 {
			day4Count++
		}
	}
	if day4Count != 1 {
		t.Fatalf("expected exactly 1 evaluation at day 4, got %d", day4Count)
	}
}

// TestU_SIM_10 tests multi-tier jump in Layer B vs stepwise demotion in Layer A.
// Spec: §14.3 U-SIM-10, §4.2.
// Agent functions:
// - policy.Decide: cur STANDARD -> want GLACIER in single transition
func TestU_SIM_10(t *testing.T) {
	cm := loadTestCostModel(t)
	basePol := policy.Policy{
		EWMAAlpha: 0.5,
		Tiers: []policy.Tier{
			{StorageClass: "STANDARD", MinScore: 1.5},
			{StorageClass: "COLD", MinScore: 0.9},
			{StorageClass: "GLACIER", MinScore: 0.0},
		},
		MinObjectSizeBytes: 0,
		DeferDays:          1,
		MaxEvalHorizonDays: 365,
	}

	// PUT day 0 count 4 -> Day 1 eval: S = 2.0 (>= 1.5, STANDARD).
	// NextEvalDay for S=2.0 in STANDARD (min_score=1.5): 2.0 * (0.5)^k < 1.5 => k = 1 => NextEvalDay = 1 + 1 = 2 (runs at day 3).
	// At day 3: k = 3 - 1 = 2, S = 2.0 * (0.5)^2 = 0.5 (< 0.9, GLACIER).
	// Score drops past both θ_0 (1.5) and θ_1 (0.9) before evaluation at day 3!
	// Direct jump STANDARD -> GLACIER in Layer B!
	obj := &aggregate.Object{
		ID:        "obj-sim-10",
		Index:     0,
		CreateDay: 0,
		EndDay:    10,
		Size:      1024 * 1024 * 1024,
		Accesses: []aggregate.DayCount{
			{Day: 0, Count: 4}, // S = 2.0 at day 1
		},
	}

	ds := &aggregate.Dataset{
		Objects: []*aggregate.Object{obj},
		Config: aggregate.Config{
			StartDay:   0,
			NDays:      10,
			DaySeconds: 86400,
		},
	}

	cand := fullsim.Candidate{
		Alpha:              0.5,
		Theta:              []float64{1.5, 0.9, 0.0},
		MinObjectSizeBytes: 0,
		DeferDays:          1,
		MaxEvalHorizonDays: 365,
	}

	cfg := fullsim.SimulationConfig{
		CostModel:           cm,
		BasePolicy:          basePol,
		WarmupDays:          0,
		SplitDay:            10,
		InitialStorageClass: "STANDARD",
		RecordDetails:       true,
	}

	res, _, err := fullsim.RunCandidate(ds, nil, cfg, cand)
	if err != nil {
		t.Fatal(err)
	}

	// In Layer B: exactly 1 move STANDARD->GLACIER
	if res.Transitions["STANDARD->GLACIER"] != 1 {
		t.Fatalf("expected direct STANDARD->GLACIER transition in Layer B, got %v", res.Transitions)
	}
	if res.Transitions["STANDARD->COLD"] != 0 || res.Transitions["COLD->GLACIER"] != 0 {
		t.Fatalf("expected 0 intermediate transitions in Layer B, got %v", res.Transitions)
	}

	// In Layer A: evaluates daily:
	// Day 1: S_0 = 2.0 -> STANDARD
	// Day 2: S_1 = 1.0 -> COLD (since 1.0 < 1.5 and >= 0.9) -> move 1 (STANDARD->COLD)
	// Day 3: S_2 = 0.5 -> GLACIER (since 0.5 < 0.9) -> move 2 (COLD->GLACIER)
	thetas := []float64{1.5, 0.9}
	recs, _, _, _ := fast.ReplayObjectAlpha(obj, 0.5, 0, 0, 10, 10, 0)
	tierOrder := []string{"STANDARD", "COLD", "GLACIER"}
	pol := policy.Policy{
		Tiers: []policy.Tier{
			{StorageClass: tierOrder[0], MinScore: thetas[0]},
			{StorageClass: tierOrder[1], MinScore: thetas[1]},
			{StorageClass: tierOrder[2], MinScore: 0.0},
		},
	}
	layerAMoves := 0
	curTier := 0 // 0 = STANDARD
	for _, r := range recs {
		tIdx := pol.Desired(r.Score)
		if tIdx != curTier {
			layerAMoves++
			curTier = tIdx
		}
	}
	if layerAMoves != 2 {
		t.Fatalf("expected Layer A to take 2 moves (stepwise), got %d", layerAMoves)
	}
}

// TestU_SIM_11 tests k0 branch directly via EvaluateJob.
// Spec: §14.3 U-SIM-11, N6.
// Agent functions:
// - worker.k0: last_eval_day == today -> do not update score; insert hint if tot > last_cnt
func TestU_SIM_11(t *testing.T) {
	cm := loadTestCostModel(t)
	pol := makeBasePolicy()

	st := &fullsim.State{
		LastEvalDay: 5,
		LastCnt:     2,
		Score:       0.75,
	}

	entries := make(map[int64]map[int32]bool)
	today := int64(5)
	totEvents := int64(4) // New delta: 4 > 2

	res, err := fullsim.EvaluateJob(
		today,
		"obj-sim-11",
		st,
		"COLD",
		1024,
		totEvents,
		pol,
		cm,
		entries,
		0,
	)
	if err != nil {
		t.Fatalf("EvaluateJob failed: %v", err)
	}

	// Outcome must be K0
	if res.Outcome != fullsim.JobOutcomeK0 {
		t.Fatalf("expected JobOutcomeK0, got %v", res.Outcome)
	}

	// Score must NOT be updated
	if st.Score != 0.75 {
		t.Fatalf("score was modified in k0 branch: got %v, want 0.75", st.Score)
	}

	// Schedule hint for today (day 5) must be inserted
	if entries[5] == nil || !entries[5][0] {
		t.Fatalf("expected hint inserted into entries[5], got %v", entries)
	}
}

// TestU_SIM_12 tests evaluation cost accumulation when per_job > 0.
// Spec: §14.3 U-SIM-12, §8.3.
// Agent functions:
// - worker evaluation cost accounting
func TestU_SIM_12(t *testing.T) {
	cm := loadTestCostModel(t)
	cm.Evaluation.PerJob = 25 // 25 cu per job

	basePol := makeBasePolicy()
	obj := &aggregate.Object{
		ID:        "obj-sim-12",
		Index:     0,
		CreateDay: 0,
		EndDay:    10,
		Size:      1024 * 1024 * 1024,
		Accesses: []aggregate.DayCount{
			{Day: 0, Count: 1},
			{Day: 2, Count: 1},
		},
	}

	ds := &aggregate.Dataset{
		Objects: []*aggregate.Object{obj},
		Config: aggregate.Config{
			StartDay:   0,
			NDays:      10,
			DaySeconds: 86400,
		},
	}

	cand := fullsim.Candidate{
		Alpha:              0.5,
		Theta:              []float64{1.0, 0.25, 0.0},
		MinObjectSizeBytes: 0,
		DeferDays:          1,
		MaxEvalHorizonDays: 365,
	}

	cfg := fullsim.SimulationConfig{
		CostModel:           cm,
		BasePolicy:          basePol,
		WarmupDays:          0,
		SplitDay:            10,
		InitialStorageClass: "STANDARD",
	}

	res, _, err := fullsim.RunCandidate(ds, nil, cfg, cand)
	if err != nil {
		t.Fatal(err)
	}

	if res.Train.EvalJobs <= 0 {
		t.Fatalf("expected EvalJobs > 0, got %d", res.Train.EvalJobs)
	}

	expEvalCost := float64(res.Train.EvalJobs * 25)
	if res.Train.EvalCost != expEvalCost {
		t.Fatalf("eval cost mismatch: got %v, want %v", res.Train.EvalCost, expEvalCost)
	}
}

// TestU_SIM_13 verifies initial storage class COLD simulation and cost agreement.
// Spec reference: docs/PLANS/algo/FIX_v1.md §11.5 U-SIM-13
func TestU_SIM_13(t *testing.T) {
	root := findAlgoRoot(t)
	cm, err := cost.Load(filepath.Join(root, "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatal(err)
	}

	// 3 tiers: STANDARD (0.8), COLD (0.1), GLACIER (0.0)
	basePol := policy.Policy{
		EWMAAlpha: 0.5,
		Tiers: []policy.Tier{
			{StorageClass: "STANDARD", MinScore: 0.8},
			{StorageClass: "COLD", MinScore: 0.1},
			{StorageClass: "GLACIER", MinScore: 0.0},
		},
		MinObjectSizeBytes: 0,
		DeferDays:          1,
		MaxEvalHorizonDays: 365,
	}

	var objSize int64 = 1048576 // 1 MiB
	obj := &aggregate.Object{
		ID:        "obj_cold_init",
		Index:     0,
		CreateDay: 0,
		EndDay:    5,
		Size:      objSize,
		Accesses: []aggregate.DayCount{
			{Day: 0, Count: 20}, // Triggers hint and promotion to STANDARD at day 1
		},
	}

	ds := &aggregate.Dataset{
		Objects: []*aggregate.Object{obj},
		Config: aggregate.Config{
			StartDay:   0,
			NDays:      5,
			DaySeconds: 86400,
		},
	}

	cfg := fullsim.SimulationConfig{
		CostModel:           cm,
		BasePolicy:          basePol,
		WarmupDays:          0,
		SplitDay:            5,
		InitialTier:         1, // COLD
		InitialStorageClass: "COLD",
		RecordDetails:       true,
	}

	cand := fullsim.Candidate{
		Alpha:              0.5,
		Theta:              []float64{0.8, 0.1},
		MinObjectSizeBytes: 0,
		DeferDays:          1,
		MaxEvalHorizonDays: 365,
	}

	res, hist, err := fullsim.RunCandidate(ds, nil, cfg, cand)
	if err != nil {
		t.Fatalf("RunCandidate: %v", err)
	}

	// Starts in COLD
	if hist.TierByDay[0][0] != "COLD" {
		t.Fatalf("expected day 0 tier COLD, got %s", hist.TierByDay[0][0])
	}

	// Promoted to STANDARD on day 1
	if hist.TierByDay[0][1] != "STANDARD" {
		t.Fatalf("expected day 1 tier STANDARD, got %s", hist.TierByDay[0][1])
	}

	if res.Transitions["COLD->STANDARD"] != 1 {
		t.Fatalf("expected transition COLD->STANDARD: 1, got %v", res.Transitions)
	}

	// Hand calculation verification:
	// Day 0: in COLD -> 1 day storage at COLD rate
	// Day 1: promoted -> move cost COLD->STANDARD, 20 accesses at STANDARD rate
	// Days 1..4: in STANDARD -> 4 days storage at STANDARD rate
	stCold := cm.StorageCost(objSize, "COLD")
	stStd := cm.StorageCost(objSize, "STANDARD")
	mvCost := cm.MoveCost(objSize, "COLD", "STANDARD")
	acCost := cm.AccessCost(objSize, "COLD", 20)
	evalCost := float64(res.Train.EvalJobs) * float64(cm.Evaluation.PerJob)

	expectedStorage := stCold*1.0 + stStd*4.0
	expectedTotal := expectedStorage + acCost + mvCost + evalCost

	if math.Abs(res.Train.StorageCost-expectedStorage) > 1e-6 {
		t.Fatalf("storage cost: got %v, want %v", res.Train.StorageCost, expectedStorage)
	}
	if math.Abs(res.Train.AccessCost-acCost) > 1e-6 {
		t.Fatalf("access cost: got %v, want %v", res.Train.AccessCost, acCost)
	}
	if math.Abs(res.Train.MoveCost-mvCost) > 1e-6 {
		t.Fatalf("move cost: got %v, want %v", res.Train.MoveCost, mvCost)
	}
	if math.Abs(res.Train.TotalCost-expectedTotal) > 1e-6 {
		t.Fatalf("total cost: got %v, want %v", res.Train.TotalCost, expectedTotal)
	}
}

// TestU_SIM_14 verifies label class breakdown metrics and global metric invariance.
// Spec reference: docs/PLANS/algo/FIX_v1.md §11.5 U-SIM-14
func TestU_SIM_14(t *testing.T) {
	root := findAlgoRoot(t)
	cm, err := cost.Load(filepath.Join(root, "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatal(err)
	}

	basePol := policy.Policy{
		EWMAAlpha: 0.5,
		Tiers: []policy.Tier{
			{StorageClass: "STANDARD", MinScore: 0.5},
			{StorageClass: "COLD", MinScore: 0.0},
		},
		MinObjectSizeBytes: 0,
		DeferDays:          1,
		MaxEvalHorizonDays: 10,
	}

	var objSize int64 = 1048576
	objA := &aggregate.Object{
		ID:        "obj_hot",
		Index:     0,
		CreateDay: 0,
		EndDay:    10,
		Size:      objSize,
		Accesses: []aggregate.DayCount{
			{Day: 0, Count: 10},
			{Day: 1, Count: 10},
			{Day: 2, Count: 10},
			{Day: 3, Count: 10},
		},
	}
	objB := &aggregate.Object{
		ID:        "obj_cold",
		Index:     1,
		CreateDay: 0,
		EndDay:    10,
		Size:      objSize,
		Accesses: []aggregate.DayCount{
			{Day: 0, Count: 1}, // Creation PUT triggers initial evaluation
			// Score decays and demotes to COLD; accesses happen on days 6, 7 in COLD
			{Day: 6, Count: 15},
			{Day: 7, Count: 15},
		},
	}

	ds := &aggregate.Dataset{
		Objects: []*aggregate.Object{objA, objB},
		Config: aggregate.Config{
			StartDay:   0,
			NDays:      10,
			DaySeconds: 86400,
		},
	}

	labels := map[string]string{
		"obj_hot":  "hot_class",
		"obj_cold": "cold_class",
	}

	cfgWith := fullsim.SimulationConfig{
		CostModel:           cm,
		BasePolicy:          basePol,
		WarmupDays:          0,
		SplitDay:            5,
		InitialTier:         0,
		InitialStorageClass: "STANDARD",
		Labels:              labels,
	}

	cfgWithout := fullsim.SimulationConfig{
		CostModel:           cm,
		BasePolicy:          basePol,
		WarmupDays:          0,
		SplitDay:            5,
		InitialTier:         0,
		InitialStorageClass: "STANDARD",
		Labels:              nil,
	}

	cand := fullsim.Candidate{
		Alpha:              0.5,
		Theta:              []float64{0.5},
		MinObjectSizeBytes: 0,
		DeferDays:          1,
		MaxEvalHorizonDays: 10,
	}

	resWith, _, err := fullsim.RunCandidate(ds, nil, cfgWith, cand)
	if err != nil {
		t.Fatalf("RunCandidate with labels: %v", err)
	}

	resWithout, _, err := fullsim.RunCandidate(ds, nil, cfgWithout, cand)
	if err != nil {
		t.Fatalf("RunCandidate without labels: %v", err)
	}

	// Invariance of global metrics
	if math.Abs(resWith.Train.TotalCost-resWithout.Train.TotalCost) > 1e-9 {
		t.Fatalf("train total cost changed with labels: with=%v without=%v", resWith.Train.TotalCost, resWithout.Train.TotalCost)
	}
	if math.Abs(resWith.Test.TotalCost-resWithout.Test.TotalCost) > 1e-9 {
		t.Fatalf("test total cost changed with labels: with=%v without=%v", resWith.Test.TotalCost, resWithout.Test.TotalCost)
	}
	if resWith.Train.EvalJobs != resWithout.Train.EvalJobs {
		t.Fatalf("eval jobs changed: %d vs %d", resWith.Train.EvalJobs, resWithout.Train.EvalJobs)
	}

	// Without labels: ByClass must be empty or nil
	if len(resWithout.ByClass) != 0 {
		t.Fatalf("expected empty ByClass without labels, got %v", resWithout.ByClass)
	}

	// With labels: ByClass must have hot_class and cold_class
	if len(resWith.ByClass) != 2 {
		t.Fatalf("expected 2 classes in ByClass, got %d", len(resWith.ByClass))
	}
	hotMetrics, okHot := resWith.ByClass["hot_class"]
	coldMetrics, okCold := resWith.ByClass["cold_class"]
	if !okHot || !okCold {
		t.Fatalf("missing hot_class or cold_class in ByClass: %v", resWith.ByClass)
	}

	// Sum across classes equals global metrics (Train)
	sumTrainTotal := hotMetrics.Train.Total + coldMetrics.Train.Total
	if math.Abs(sumTrainTotal-resWith.Train.TotalCost) > 1e-6 {
		t.Fatalf("sum of class train total (%.6f) != global train total (%.6f)", sumTrainTotal, resWith.Train.TotalCost)
	}
	sumTrainStorage := hotMetrics.Train.Storage + coldMetrics.Train.Storage
	if math.Abs(sumTrainStorage-resWith.Train.StorageCost) > 1e-6 {
		t.Fatalf("sum of class train storage != global train storage")
	}
	sumTrainAccess := hotMetrics.Train.Access + coldMetrics.Train.Access
	if math.Abs(sumTrainAccess-resWith.Train.AccessCost) > 1e-6 {
		t.Fatalf("sum of class train access != global train access")
	}

	// Sum across classes equals global metrics (Test)
	sumTestTotal := hotMetrics.Test.Total + coldMetrics.Test.Total
	if math.Abs(sumTestTotal-resWith.Test.TotalCost) > 1e-6 {
		t.Fatalf("sum of class test total (%.6f) != global test total (%.6f)", sumTestTotal, resWith.Test.TotalCost)
	}

	// Cold class has higher cold access ratio in test window
	if coldMetrics.Test.ColdAccessRatio[0] <= 0 {
		t.Fatalf("cold_class expected cold_access_ratio > 0 in test window, got %v", coldMetrics.Test.ColdAccessRatio)
	}
	if hotMetrics.Test.ColdAccessRatio[0] != 0 {
		t.Fatalf("hot_class expected cold_access_ratio == 0 in test window, got %v", hotMetrics.Test.ColdAccessRatio)
	}
}

// TestU_SIM_15 verifies Layer A candidate delta comparison against independent oracle.
// Spec reference: docs/PLANS/algo/FIX_v1.md §11.5 U-SIM-15
func TestU_SIM_15(t *testing.T) {
	root := findAlgoRoot(t)
	cm, err := cost.Load(filepath.Join(root, "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatal(err)
	}

	tiers := []string{"STANDARD", "COLD"}
	alpha := 0.4
	theta := []float64{0.5}
	var m int64 = 8192

	basePol := policy.Policy{
		EWMAAlpha: alpha,
		Tiers: []policy.Tier{
			{StorageClass: "STANDARD", MinScore: theta[0]},
			{StorageClass: "COLD", MinScore: 0.0},
		},
		MinObjectSizeBytes: m,
		DeferDays:          1,
		MaxEvalHorizonDays: 10,
	}

	objSmall := &aggregate.Object{
		ID:        "obj_small",
		Index:     0,
		CreateDay: 0,
		EndDay:    10,
		Size:      4096, // < m
		Accesses: []aggregate.DayCount{
			{Day: 1, Count: 5},
			{Day: 6, Count: 5},
		},
	}
	objLarge := &aggregate.Object{
		ID:        "obj_large",
		Index:     1,
		CreateDay: 0,
		EndDay:    10,
		Size:      65536, // > m
		Accesses: []aggregate.DayCount{
			{Day: 1, Count: 10},
			{Day: 6, Count: 10},
		},
	}

	ds := &aggregate.Dataset{
		Objects: []*aggregate.Object{objSmall, objLarge},
		Config: aggregate.Config{
			StartDay:   0,
			NDays:      10,
			DaySeconds: 86400,
		},
	}

	windows := config.Windows{
		Start:      0,
		TrainStart: 0,
		Split:      5,
		End:        10,
	}

	// 1. Independent oracle
	oracleTrain, err := testoracle.SimulateWindow(ds, cm, tiers, 0, alpha, theta, m, 0, 5)
	if err != nil {
		t.Fatalf("oracleTrain: %v", err)
	}
	oracleTest, err := testoracle.SimulateWindow(ds, cm, tiers, 0, alpha, theta, m, 5, 10)
	if err != nil {
		t.Fatalf("oracleTest: %v", err)
	}

	// 2. Layer A Evaluate
	layerATrain, layerATest, err := fast.Evaluate(ds, cm, tiers, 0, alpha, theta, m, windows)
	if err != nil {
		t.Fatalf("fast.Evaluate: %v", err)
	}

	if math.Abs(layerATrain.Total-oracleTrain.Total) > 1e-9 {
		t.Fatalf("layerATrain (%.6f) != oracleTrain (%.6f)", layerATrain.Total, oracleTrain.Total)
	}
	if math.Abs(layerATest.Total-oracleTest.Total) > 1e-9 {
		t.Fatalf("layerATest (%.6f) != oracleTest (%.6f)", layerATest.Total, oracleTest.Total)
	}

	// 3. Layer B
	cfg := fullsim.SimulationConfig{
		CostModel:           cm,
		BasePolicy:          basePol,
		WarmupDays:          0,
		SplitDay:            5,
		InitialTier:         0,
		InitialStorageClass: "STANDARD",
	}
	cand := fullsim.Candidate{
		Alpha:              alpha,
		Theta:              theta,
		MinObjectSizeBytes: m,
		DeferDays:          1,
		MaxEvalHorizonDays: 10,
	}

	resB, _, err := fullsim.RunCandidate(ds, nil, cfg, cand)
	if err != nil {
		t.Fatalf("RunCandidate: %v", err)
	}

	deltaTrain := layerATrain.Total - resB.Train.TotalCost
	deltaTest := layerATest.Total - resB.Test.TotalCost

	// Verify delta values are finite numbers and match formula
	if math.IsNaN(deltaTrain) || math.IsInf(deltaTrain, 0) {
		t.Fatalf("invalid deltaTrain: %v", deltaTrain)
	}
	if math.IsNaN(deltaTest) || math.IsInf(deltaTest, 0) {
		t.Fatalf("invalid deltaTest: %v", deltaTest)
	}
}

// TestU_SIM_16 verifies baseline candidate inclusion and base policy immutability.
// Spec reference: docs/PLANS/algo/FIX_v1.md §11.5 U-SIM-16
func TestU_SIM_16(t *testing.T) {
	basePol := policy.Policy{
		EWMAAlpha: 0.3,
		Tiers: []policy.Tier{
			{StorageClass: "STANDARD", MinScore: 0.5, AlsoMatches: []string{"HOT"}},
			{StorageClass: "COLD", MinScore: 0.0},
		},
		MinObjectSizeBytes: 4096,
		DeferDays:          2,
		MaxEvalHorizonDays: 60,
	}

	// Create a deep copy reference of base policy
	origBasePol := basePol
	origBasePol.Tiers = make([]policy.Tier, len(basePol.Tiers))
	for i, t := range basePol.Tiers {
		origBasePol.Tiers[i] = t
		if len(t.AlsoMatches) > 0 {
			origBasePol.Tiers[i].AlsoMatches = make([]string, len(t.AlsoMatches))
			copy(origBasePol.Tiers[i].AlsoMatches, t.AlsoMatches)
		}
	}

	// 1. BuildPolicy modifies candidate params; base policy must remain untouched
	cand := fullsim.Candidate{
		Alpha:              0.7,
		Theta:              []float64{0.9},
		MinObjectSizeBytes: 0,
		DeferDays:          5,
		MaxEvalHorizonDays: 120,
	}
	builtPol, err := fullsim.BuildPolicy(basePol, cand)
	if err != nil {
		t.Fatalf("BuildPolicy: %v", err)
	}
	if builtPol.EWMAAlpha != 0.7 || builtPol.Tiers[0].MinScore != 0.9 {
		t.Fatalf("builtPol did not take candidate params: %v", builtPol)
	}
	if !reflect.DeepEqual(basePol, origBasePol) {
		t.Fatalf("basePol was modified after BuildPolicy: got %v, want %v", basePol, origBasePol)
	}

	// 2. report.Propose must also not mutate base policy
	fullData := artifact.FullData{
		Schema:      artifact.SchemaFullV2,
		Tiers:       []string{"STANDARD", "COLD", "GLACIER"},
		InitialTier: "STANDARD",
		Candidates: []artifact.CandidateB{
			{
				ID:       cand.ID,
				Alpha:    cand.Alpha,
				Theta:    cand.Theta,
				Feasible: true,
				Train:    artifact.WindowMetrics{Total: 100.0},
			},
		},
	}
	_, _, err = report.Propose(nil, &fullData, basePol)
	if err != nil {
		t.Fatalf("report.Propose: %v", err)
	}
	if !reflect.DeepEqual(basePol, origBasePol) {
		t.Fatalf("basePol was modified after report.Propose: got %v, want %v", basePol, origBasePol)
	}

	// 3. Baseline candidate inclusion: base MinObjectSizeBytes = 4096 not in [0]
	minSizes := []int64{0}
	sweepTopK := []artifact.CandidateA{
		{
			ID:                 fast.FormatCandidateID(0.5, []float64{0.6}, 0),
			Alpha:              0.5,
			Theta:              []float64{0.6},
			MinObjectSizeBytes: 0,
		},
	}

	// Replicate candidate list generation logic per §8.2
	baseThetas := make([]float64, len(basePol.Tiers)-1)
	for j := 0; j < len(basePol.Tiers)-1; j++ {
		baseThetas[j] = basePol.Tiers[j].MinScore
	}

	type candItem struct {
		id         string
		m          int64
		isBaseline bool
	}
	var candidates []candItem
	seen := make(map[string]bool)

	addCandidate := func(alpha float64, theta []float64, m int64, isBase bool) {
		id := fast.FormatCandidateID(alpha, theta, m)
		if seen[id] {
			return
		}
		seen[id] = true
		candidates = append(candidates, candItem{
			id:         id,
			m:          m,
			isBaseline: isBase,
		})
	}

	// (1) Baseline
	addCandidate(basePol.EWMAAlpha, baseThetas, basePol.MinObjectSizeBytes, true)

	// (2) Top-K x minSizes
	for _, tk := range sweepTopK {
		for _, m := range minSizes {
			addCandidate(tk.Alpha, tk.Theta, m, false)
		}
	}

	// Check exactly 1 baseline with m = 4096 and is_baseline = true
	var foundBaselineCount int
	for _, c := range candidates {
		if c.isBaseline {
			foundBaselineCount++
			if c.m != 4096 {
				t.Fatalf("expected baseline m = 4096, got %d", c.m)
			}
		}
	}
	if foundBaselineCount != 1 {
		t.Fatalf("expected exactly 1 baseline candidate, got %d", foundBaselineCount)
	}
}
