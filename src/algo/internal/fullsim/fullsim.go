// SPDX-License-Identifier: LGPL-2.1-or-later

// Package fullsim simulates the intelligent tiering agent with full schedule and event semantics.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §4.1, §12, docs/PLANS/algo/FIX_v2.md §6.2
// Key Invariant: A1: Calls agentsnap/ewma.Update, agentsnap/policy.Policy.Desired, NextEvalDay, Decide; N1..N13 schedule replication.
// Boundary: Pure simulation over aggregate.Dataset; does not alter RADOS state or issue RPCs.

package fullsim

import (
	"fmt"
	"sort"

	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/ewma"
	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/policy"
	"github.com/strycks/rgw-tiering-algo/internal/aggregate"
	"github.com/strycks/rgw-tiering-algo/internal/artifact"
	"github.com/strycks/rgw-tiering-algo/internal/config"
	"github.com/strycks/rgw-tiering-algo/internal/cost"
	"github.com/strycks/rgw-tiering-algo/internal/fast"
	tp "github.com/strycks/rgw-tiering-transition/protocol"
)

// JobOutcome represents the result path of policy evaluation.
type JobOutcome int

const (
	JobOutcomeRecalc JobOutcome = iota
	JobOutcomeTransition
	JobOutcomeK0
	JobOutcomeTooSmall
	JobOutcomeNoData
)

func (o JobOutcome) String() string {
	switch o {
	case JobOutcomeRecalc:
		return "recalc"
	case JobOutcomeTransition:
		return "transition"
	case JobOutcomeK0:
		return "k0"
	case JobOutcomeTooSmall:
		return "too_small"
	case JobOutcomeNoData:
		return "no_data"
	default:
		return "unknown"
	}
}

// State represents the durable RADOS tiering state for an individual object.
type State struct {
	LastEvalDay int64
	LastCnt     int64
	Score       float64
}

// JobResult details the outcome of an individual worker evaluation job.
type JobResult struct {
	Outcome      JobOutcome
	NewTier      string
	MovePair     string
	MoveCost     float64
	NextEvalDay  int64
	EvaluatedDay int64
	K            int64
	Score        float64
}

// Candidate represents a policy parameter configuration to evaluate in Layer B.
type Candidate struct {
	ID                 string    `json:"id,omitempty"`
	Alpha              float64   `json:"alpha"`
	Theta              []float64 `json:"theta"`
	MinObjectSizeBytes int64     `json:"min_object_size_bytes"`
	DeferDays          int64     `json:"defer_days"`
	MaxEvalHorizonDays int64     `json:"max_eval_horizon_days"`
	IsBaseline         bool      `json:"is_baseline,omitempty"`
}

// SimulationConfig specifies the execution environment and dataset parameters.
type SimulationConfig struct {
	CostModel           *cost.Model
	BasePolicy          policy.Policy
	WarmupDays          int64
	SplitDay            int64 // Train is [start+warmup, split), Test is [split, end)
	InitialTier         int
	InitialStorageClass string
	Labels              map[string]string // ObjectID -> class
	RecordDetails       bool              // If true, records fine-grained history for inspection
}

// WindowMetrics captures cost and operational metrics for an evaluation window.
type WindowMetrics struct {
	TotalCost       float64          `json:"total_cost"`
	StorageCost     float64          `json:"storage_cost"`
	AccessCost      float64          `json:"access_cost"`
	MoveCost        float64          `json:"move_cost"`
	EvalCost        float64          `json:"eval_cost"`
	ColdAccessRatio []float64        `json:"cold_access_ratio"` // [j-1] for tier >= j, j = 1..T-1
	MeanLatencyMs   float64          `json:"mean_latency_ms"`
	Transitions     map[string]int64 `json:"transitions"`
	EvalJobs        int64            `json:"eval_jobs"`
	RatioToOPT      float64          `json:"ratio_to_opt"`
}

// JobPathCounts counts jobs by their execution path.
type JobPathCounts struct {
	Recalc     int64 `json:"recalc"`
	Transition int64 `json:"transition"`
	K0         int64 `json:"k0"`
	TooSmall   int64 `json:"too_small"`
}

// ClassMetrics captures performance broken down by synthetic class.
type ClassMetrics struct {
	TotalCost       float64          `json:"total_cost"`
	StorageCost     float64          `json:"storage_cost"`
	AccessCost      float64          `json:"access_cost"`
	MoveCost        float64          `json:"move_cost"`
	EvalCost        float64          `json:"eval_cost"`
	ColdAccessRatio []float64        `json:"cold_access_ratio"`
	MeanLatencyMs   float64          `json:"mean_latency_ms"`
	Transitions     map[string]int64 `json:"transitions"`
	EvalJobs        int64            `json:"eval_jobs"`
	TotalY          int64            `json:"-"`
	LatSum          float64          `json:"-"`
	ColdY           []int64          `json:"-"`
}

// CandidateResult records full evaluation metrics for a candidate.
type CandidateResult struct {
	Candidate         Candidate                              `json:"candidate"`
	Train             WindowMetrics                          `json:"train"`
	Test              WindowMetrics                          `json:"test"`
	JobsByPath        JobPathCounts                          `json:"jobs_by_path"`
	Transitions       map[string]int64                       `json:"transitions"`
	FinalTierFraction []float64                              `json:"final_tier_fraction"`
	ByClass           map[string]artifact.ClassWindowMetrics `json:"by_class,omitempty"`
}

func (w WindowMetrics) ToArtifact(ratioToOpt *float64) artifact.WindowMetrics {
	return artifact.WindowMetrics{
		Total:           w.TotalCost,
		Storage:         w.StorageCost,
		Access:          w.AccessCost,
		Move:            w.MoveCost,
		Eval:            w.EvalCost,
		ColdAccessRatio: w.ColdAccessRatio,
		MeanLatencyMs:   w.MeanLatencyMs,
		Transitions:     w.Transitions,
		EvalJobs:        w.EvalJobs,
		TierFraction:    nil,
		RatioToOpt:      ratioToOpt,
	}
}

func (j JobPathCounts) ToMap() map[string]int64 {
	return map[string]int64{
		"recalc":     j.Recalc,
		"transition": j.Transition,
		"k0":         j.K0,
		"too_small":  j.TooSmall,
	}
}

// DetailedHistory holds day-by-day inspection state for testing.
type DetailedHistory struct {
	TierByDay    map[int32]map[int64]string  // objIndex -> day -> tier
	ScoreByDay   map[int32]map[int64]float64 // objIndex -> day -> evaluated score
	JobDays      map[int32][]int64           // objIndex -> days where job evaluated
	KByDay       map[int32]map[int64]int64   // objIndex -> day -> k
	NextDayByDay map[int32]map[int64]int64   // objIndex -> day -> nextEvalDay
}

// FullSimulationOutput represents the root JSON schema for full simulation.
type FullSimulationOutput struct {
	Schema     string            `json:"schema"`
	Candidates []CandidateResult `json:"candidates"`
}

// EvaluateJob evaluates an object evaluation job against agent policy rules.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §4.1 N5..N11
// Agent source check:
// - N5: agent worker.Process step 5 (noData)
// - N6: agent worker.k0
// - N7: agent worker.evaluateDiscovered
// - N8: agent policy.Decide
// - N9: agent policy.NextEvalDay
// - N10: agent policy.Decide (too_small block)
// - N11: agent worker.commit
func EvaluateJob(
	today int64,
	objID string,
	st *State,
	curTier string,
	curSize int64,
	totEvents int64,
	pol policy.Policy,
	cm *cost.Model,
	entries map[int64]map[int32]bool,
	objIdx int32,
) (JobResult, error) {
	// N6: today == last_eval_day -> k0 branch (worker.k0)
	if st != nil && st.LastEvalDay == today {
		if totEvents > st.LastCnt {
			// Insert hint for today (runs tomorrow at today + 1)
			if entries[today] == nil {
				entries[today] = make(map[int32]bool)
			}
			entries[today][objIdx] = true
		}
		return JobResult{
			Outcome:      JobOutcomeK0,
			NewTier:      curTier,
			EvaluatedDay: today,
			Score:        st.Score,
			NextEvalDay:  -1,
		}, nil
	}

	// N5: No state and tot == 0 -> noData (worker.Process step 5)
	if st == nil && totEvents == 0 {
		return JobResult{
			Outcome:      JobOutcomeNoData,
			NewTier:      curTier,
			EvaluatedDay: today,
			NextEvalDay:  -1,
		}, nil
	}

	// N7: k = today - last_eval_day (first time k = 1, base = 0); delta = tot - last_cnt
	var k int64
	var base float64
	var lastCnt int64
	if st == nil {
		k = 1
		base = 0
		lastCnt = 0
	} else {
		k = today - st.LastEvalDay
		if k < 1 {
			k = 1
		}
		base = st.Score
		lastCnt = st.LastCnt
	}

	delta := totEvents - lastCnt
	if delta < 0 {
		delta = 0
	}

	// Invariant: A1: Every EWMA operation calls agentsnap/ewma.Update
	score, err := ewma.Update(base, delta, k, pol.EWMAAlpha)
	if err != nil {
		return JobResult{}, fmt.Errorf("ewma update error: %w", err)
	}

	// N8: Decide(S, resp, key, today) (worker.evaluateDiscovered -> policy.Decide)
	resp := tp.Response{
		StorageClass:  curTier,
		Size:          uint64(curSize),
		SnapshotFlags: tp.SnapshotIsCurrent | tp.SnapshotIDTagReal,
	}

	// Invariant: A1: Every tier decision calls agentsnap/policy.Policy.Decide
	dec, err := pol.Decide(score, resp, objID, today)
	if err != nil {
		return JobResult{}, fmt.Errorf("policy decide error: %w", err)
	}

	var outcome JobOutcome
	var newTier = curTier
	var movePair string
	var moveCost float64
	var next int64

	if dec.Action == policy.ActionTransition {
		outcome = JobOutcomeTransition
		newTier = dec.Target
		movePair = fmt.Sprintf("%s->%s", curTier, newTier)
		moveCost = cm.MoveCost(curSize, curTier, newTier)

		// N11: Transition COMPLETED -> next = NextEvalDay(S, want, today) (worker.commit)
		// Invariant: A1: Every schedule calculation calls agentsnap/policy.Policy.NextEvalDay
		next, err = pol.NextEvalDay(score, dec.WantTier, today)
		if err != nil {
			return JobResult{}, fmt.Errorf("next eval day error: %w", err)
		}
	} else {
		next = dec.NextEvalDay
		if dec.BlockedReason == "too_small" {
			// N10: Blocked by too_small -> next = today + defer_days, no tier change
			outcome = JobOutcomeTooSmall
		} else {
			// N9: cur == want -> next = NextEvalDay
			outcome = JobOutcomeRecalc
		}
	}

	if st != nil {
		st.LastEvalDay = today
		st.LastCnt = totEvents
		st.Score = score
	}

	if next >= 0 {
		if entries[next] == nil {
			entries[next] = make(map[int32]bool)
		}
		entries[next][objIdx] = true
	}

	return JobResult{
		Outcome:      outcome,
		NewTier:      newTier,
		MovePair:     movePair,
		MoveCost:     moveCost,
		NextEvalDay:  next,
		EvaluatedDay: today,
		K:            k,
		Score:        score,
	}, nil
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func minInt64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}

func closeResidenceInterval(
	startDay, endDay int64,
	tier string,
	size int64,
	cm *cost.Model,
	trainStart, trainEnd int64,
	testStart, testEnd int64,
	trainMetrics *WindowMetrics,
	testMetrics *WindowMetrics,
	classTrainMetrics *ClassMetrics,
	classTestMetrics *ClassMetrics,
) {
	if endDay <= startDay {
		return
	}
	stRate := cm.StorageCost(size, tier)

	// Train window
	aTrain := maxInt64(startDay, trainStart)
	bTrain := minInt64(endDay, trainEnd)
	if bTrain > aTrain {
		days := bTrain - aTrain
		c := float64(days) * stRate
		trainMetrics.StorageCost += c
		trainMetrics.TotalCost += c
		if classTrainMetrics != nil {
			classTrainMetrics.StorageCost += c
			classTrainMetrics.TotalCost += c
		}
	}

	// Test window
	aTest := maxInt64(startDay, testStart)
	bTest := minInt64(endDay, testEnd)
	if bTest > aTest {
		days := bTest - aTest
		c := float64(days) * stRate
		testMetrics.StorageCost += c
		testMetrics.TotalCost += c
		if classTestMetrics != nil {
			classTestMetrics.StorageCost += c
			classTestMetrics.TotalCost += c
		}
	}
}

// BuildPolicy constructs a validated policy.Policy from BasePolicy and Candidate.
func BuildPolicy(base policy.Policy, cand Candidate) (policy.Policy, error) {
	p := base
	p.Tiers = make([]policy.Tier, len(base.Tiers))
	for i, t := range base.Tiers {
		p.Tiers[i] = t
		if len(t.AlsoMatches) > 0 {
			p.Tiers[i].AlsoMatches = make([]string, len(t.AlsoMatches))
			copy(p.Tiers[i].AlsoMatches, t.AlsoMatches)
		}
	}
	p.EWMAAlpha = cand.Alpha
	p.MinObjectSizeBytes = cand.MinObjectSizeBytes
	if cand.DeferDays > 0 {
		p.DeferDays = cand.DeferDays
	}
	if cand.MaxEvalHorizonDays > 0 {
		p.MaxEvalHorizonDays = cand.MaxEvalHorizonDays
	}

	nTiers := len(p.Tiers)
	if len(cand.Theta) == nTiers-1 {
		for i := 0; i < nTiers-1; i++ {
			p.Tiers[i].MinScore = cand.Theta[i]
		}
		p.Tiers[nTiers-1].MinScore = 0.0
	} else if len(cand.Theta) == nTiers {
		for i := 0; i < nTiers; i++ {
			p.Tiers[i].MinScore = cand.Theta[i]
		}
	} else {
		return policy.Policy{}, fmt.Errorf("cand theta length (%d) mismatch tier count (%d)", len(cand.Theta), nTiers)
	}

	if err := p.Validate(); err != nil {
		return policy.Policy{}, fmt.Errorf("candidate policy invalid: %w", err)
	}
	return p, nil
}

type dayAccessItem struct {
	objIdx int32
	count  uint32
}

// PreprocessedDataset indexes access events by day for efficient simulation.
type PreprocessedDataset struct {
	DayAccesses map[int64][]dayAccessItem
}

// Preprocess indexes the aggregate.Dataset by day.
func Preprocess(ds *aggregate.Dataset) *PreprocessedDataset {
	dayAccesses := make(map[int64][]dayAccessItem)

	for _, obj := range ds.Objects {
		for _, acc := range obj.Accesses {
			dayAccesses[acc.Day] = append(dayAccesses[acc.Day], dayAccessItem{
				objIdx: obj.Index,
				count:  acc.Count,
			})
		}
	}

	return &PreprocessedDataset{
		DayAccesses: dayAccesses,
	}
}

// RunCandidate executes Layer B simulation for a single candidate.
func RunCandidate(
	ds *aggregate.Dataset,
	pre *PreprocessedDataset,
	cfg SimulationConfig,
	cand Candidate,
) (*CandidateResult, *DetailedHistory, error) {
	pol, err := BuildPolicy(cfg.BasePolicy, cand)
	if err != nil {
		return nil, nil, err
	}

	nTiers := len(pol.Tiers)
	if cfg.InitialTier < 0 || cfg.InitialTier >= nTiers {
		if cfg.InitialStorageClass != "" {
			idx := pol.TierOf(cfg.InitialStorageClass)
			if idx >= 0 {
				cfg.InitialTier = idx
			} else {
				return nil, nil, fmt.Errorf("initial storage class %q not found in policy", cfg.InitialStorageClass)
			}
		} else {
			return nil, nil, fmt.Errorf("initial tier %d out of bounds [0, %d)", cfg.InitialTier, nTiers)
		}
	} else if cfg.InitialStorageClass != "" && cfg.InitialTier == 0 {
		idx := pol.TierOf(cfg.InitialStorageClass)
		if idx > 0 {
			cfg.InitialTier = idx
		}
	}
	initialStorageClass := pol.Tiers[cfg.InitialTier].StorageClass

	numObjects := len(ds.Objects)
	states := make([]*State, numObjects)
	curTier := make([]string, numObjects)
	resStart := make([]int64, numObjects)
	cumulativeCnt := make([]int64, numObjects)

	for i, obj := range ds.Objects {
		curTier[i] = initialStorageClass
		resStart[i] = obj.CreateDay
	}

	var history *DetailedHistory
	if cfg.RecordDetails {
		history = &DetailedHistory{
			TierByDay:    make(map[int32]map[int64]string),
			ScoreByDay:   make(map[int32]map[int64]float64),
			JobDays:      make(map[int32][]int64),
			KByDay:       make(map[int32]map[int64]int64),
			NextDayByDay: make(map[int32]map[int64]int64),
		}
		for i := int32(0); i < int32(numObjects); i++ {
			history.TierByDay[i] = make(map[int64]string)
			history.ScoreByDay[i] = make(map[int64]float64)
			history.KByDay[i] = make(map[int64]int64)
			history.NextDayByDay[i] = make(map[int64]int64)
		}
	}

	trainStart := ds.Config.StartDay + cfg.WarmupDays
	trainEnd := cfg.SplitDay
	testStart := cfg.SplitDay
	testEnd := ds.Config.StartDay + ds.Config.NDays

	trainMetrics := WindowMetrics{
		Transitions:     make(map[string]int64),
		ColdAccessRatio: make([]float64, nTiers-1),
	}
	testMetrics := WindowMetrics{
		Transitions:     make(map[string]int64),
		ColdAccessRatio: make([]float64, nTiers-1),
	}
	totalTransitions := make(map[string]int64)
	var jobsByPath JobPathCounts

	var totalYTrain, totalYTest int64
	var latSumTrain, latSumTest float64
	coldYTrain := make([]int64, nTiers)
	coldYTest := make([]int64, nTiers)

	byClassTrain := make(map[string]*ClassMetrics)
	byClassTest := make(map[string]*ClassMetrics)
	objClasses := make(map[string]string, len(ds.Objects))
	for _, obj := range ds.Objects {
		cls := obj.Class
		if cls == "" && len(cfg.Labels) > 0 {
			cls = cfg.Labels[obj.ID]
		}
		if cls == "" {
			cls = "unlabeled"
		}
		objClasses[obj.ID] = cls
		if _, exists := byClassTrain[cls]; !exists {
			byClassTrain[cls] = &ClassMetrics{
				Transitions:     make(map[string]int64),
				ColdAccessRatio: make([]float64, nTiers-1),
				ColdY:           make([]int64, nTiers),
			}
			byClassTest[cls] = &ClassMetrics{
				Transitions:     make(map[string]int64),
				ColdAccessRatio: make([]float64, nTiers-1),
				ColdY:           make([]int64, nTiers),
			}
		}
	}

	getClass := func(objID string) string {
		cls := objClasses[objID]
		if cls == "" {
			return "unlabeled"
		}
		return cls
	}

	entries := make(map[int64]map[int32]bool)
	evalCostPerJob := cfg.CostModel.Evaluation.PerJob

	startDay := ds.Config.StartDay
	endDay := ds.Config.StartDay + ds.Config.NDays

	if pre == nil {
		pre = Preprocess(ds)
	}

	for today := startDay; today < endDay; today++ {
		// 1. due = union entries[D] with D <= today - 1 (N4); delete those entries
		dueSet := make(map[int32]bool)
		for d, objSet := range entries {
			if d <= today-1 {
				for objIdx := range objSet {
					dueSet[objIdx] = true
				}
				delete(entries, d)
			}
		}

		// Sort due objects deterministically by object index
		var due []int32
		if len(dueSet) > 0 {
			due = make([]int32, 0, len(dueSet))
			for idx := range dueSet {
				due = append(due, idx)
			}
			sort.Slice(due, func(i, j int) bool { return due[i] < due[j] })
		}

		// 2. Evaluate each object in due
		for _, objIdx := range due {
			obj := ds.Objects[objIdx]
			if today >= obj.EndDay {
				continue // Object already deleted
			}

			st := states[objIdx]
			res, err := EvaluateJob(
				today,
				obj.ID,
				st,
				curTier[objIdx],
				obj.Size,
				cumulativeCnt[objIdx],
				pol,
				cfg.CostModel,
				entries,
				objIdx,
			)
			if err != nil {
				return nil, nil, err
			}

			if states[objIdx] == nil && res.Outcome != JobOutcomeNoData {
				states[objIdx] = &State{
					LastEvalDay: today,
					LastCnt:     cumulativeCnt[objIdx],
					Score:       res.Score,
				}
			}

			switch res.Outcome {
			case JobOutcomeRecalc:
				jobsByPath.Recalc++
			case JobOutcomeTransition:
				jobsByPath.Transition++
			case JobOutcomeK0:
				jobsByPath.K0++
			case JobOutcomeTooSmall:
				jobsByPath.TooSmall++
			}

			if history != nil && res.Outcome != JobOutcomeNoData {
				history.JobDays[objIdx] = append(history.JobDays[objIdx], today)
				history.ScoreByDay[objIdx][today] = res.Score
				history.KByDay[objIdx][today] = res.K
				history.NextDayByDay[objIdx][today] = res.NextEvalDay
			}

			// If transition occurred: close residence interval up to today, switch tier starting today
			if res.Outcome == JobOutcomeTransition {
				cls := getClass(obj.ID)
				closeResidenceInterval(
					resStart[objIdx],
					today,
					curTier[objIdx],
					obj.Size,
					cfg.CostModel,
					trainStart, trainEnd,
					testStart, testEnd,
					&trainMetrics, &testMetrics,
					byClassTrain[cls], byClassTest[cls],
				)
				resStart[objIdx] = today
				curTier[objIdx] = res.NewTier

				totalTransitions[res.MovePair]++
				if today >= trainStart && today < trainEnd {
					trainMetrics.MoveCost += res.MoveCost
					trainMetrics.TotalCost += res.MoveCost
					trainMetrics.Transitions[res.MovePair]++
					if byClassTrain[cls] != nil {
						byClassTrain[cls].MoveCost += res.MoveCost
						byClassTrain[cls].TotalCost += res.MoveCost
						byClassTrain[cls].Transitions[res.MovePair]++
					}
				}
				if today >= testStart && today < testEnd {
					testMetrics.MoveCost += res.MoveCost
					testMetrics.TotalCost += res.MoveCost
					testMetrics.Transitions[res.MovePair]++
					if byClassTest[cls] != nil {
						byClassTest[cls].MoveCost += res.MoveCost
						byClassTest[cls].TotalCost += res.MoveCost
						byClassTest[cls].Transitions[res.MovePair]++
					}
				}
			}

			// Accumulate evaluation job cost
			if res.Outcome != JobOutcomeNoData {
				cls := getClass(obj.ID)
				if today >= trainStart && today < trainEnd {
					trainMetrics.EvalJobs++
					trainMetrics.EvalCost += float64(evalCostPerJob)
					trainMetrics.TotalCost += float64(evalCostPerJob)
					if byClassTrain[cls] != nil {
						byClassTrain[cls].EvalJobs++
						byClassTrain[cls].EvalCost += float64(evalCostPerJob)
						byClassTrain[cls].TotalCost += float64(evalCostPerJob)
					}
				}
				if today >= testStart && today < testEnd {
					testMetrics.EvalJobs++
					testMetrics.EvalCost += float64(evalCostPerJob)
					testMetrics.TotalCost += float64(evalCostPerJob)
					if byClassTest[cls] != nil {
						byClassTest[cls].EvalJobs++
						byClassTest[cls].EvalCost += float64(evalCostPerJob)
						byClassTest[cls].TotalCost += float64(evalCostPerJob)
					}
				}
			}
		}

		// Record daily tier history if requested
		if history != nil {
			for i := int32(0); i < int32(numObjects); i++ {
				history.TierByDay[i][today] = curTier[i]
			}
		}

		// 4. Process access events on today: calculate access cost & trigger schedule hint (N3)
		if accessItems, ok := pre.DayAccesses[today]; ok {
			for _, item := range accessItems {
				obj := ds.Objects[item.objIdx]
				if today >= obj.CreateDay && today < obj.EndDay {
					cumulativeCnt[item.objIdx] += int64(item.count)

					// Access cost evaluated at today's active tier (post-transition)
					tName := curTier[item.objIdx]
					sBytes := obj.Size
					acCost := cfg.CostModel.AccessCost(sBytes, tName, item.count)
					tIdx := pol.TierOf(tName)
					cls := getClass(obj.ID)
					lat := float64(item.count) * float64(cfg.CostModel.Tiers[tName].LatencyMs)

					if today >= trainStart && today < trainEnd {
						trainMetrics.AccessCost += acCost
						trainMetrics.TotalCost += acCost
						totalYTrain += int64(item.count)
						latSumTrain += lat
						for j := 1; j < nTiers; j++ {
							if tIdx >= j {
								coldYTrain[j] += int64(item.count)
							}
						}
						if byClassTrain[cls] != nil {
							byClassTrain[cls].AccessCost += acCost
							byClassTrain[cls].TotalCost += acCost
							byClassTrain[cls].TotalY += int64(item.count)
							byClassTrain[cls].LatSum += lat
							for j := 1; j < nTiers; j++ {
								if tIdx >= j {
									byClassTrain[cls].ColdY[j] += int64(item.count)
								}
							}
						}
					}
					if today >= testStart && today < testEnd {
						testMetrics.AccessCost += acCost
						testMetrics.TotalCost += acCost
						totalYTest += int64(item.count)
						latSumTest += lat
						for j := 1; j < nTiers; j++ {
							if tIdx >= j {
								coldYTest[j] += int64(item.count)
							}
						}
						if byClassTest[cls] != nil {
							byClassTest[cls].AccessCost += acCost
							byClassTest[cls].TotalCost += acCost
							byClassTest[cls].TotalY += int64(item.count)
							byClassTest[cls].LatSum += lat
							for j := 1; j < nTiers; j++ {
								if tIdx >= j {
									byClassTest[cls].ColdY[j] += int64(item.count)
								}
							}
						}
					}

					// N3: Event of day d triggers schedule hint for day d
					if entries[today] == nil {
						entries[today] = make(map[int32]bool)
					}
					entries[today][item.objIdx] = true
				}
			}
		}
	}

	// Close final residence interval for all objects up to their EndDay
	for _, obj := range ds.Objects {
		cls := getClass(obj.ID)
		end := obj.EndDay
		if end > endDay {
			end = endDay
		}
		if end > resStart[obj.Index] {
			closeResidenceInterval(
				resStart[obj.Index],
				end,
				curTier[obj.Index],
				obj.Size,
				cfg.CostModel,
				trainStart, trainEnd,
				testStart, testEnd,
				&trainMetrics, &testMetrics,
				byClassTrain[cls], byClassTest[cls],
			)
		}
	}

	// Finalize summary metrics
	if totalYTrain > 0 {
		trainMetrics.MeanLatencyMs = latSumTrain / float64(totalYTrain)
		for j := 1; j < nTiers; j++ {
			trainMetrics.ColdAccessRatio[j-1] = float64(coldYTrain[j]) / float64(totalYTrain)
		}
	}
	if totalYTest > 0 {
		testMetrics.MeanLatencyMs = latSumTest / float64(totalYTest)
		for j := 1; j < nTiers; j++ {
			testMetrics.ColdAccessRatio[j-1] = float64(coldYTest[j]) / float64(totalYTest)
		}
	}

	// Final tier distribution among living objects at end of trace
	finalFraction := make([]float64, nTiers)
	var livingCount int64
	tierCounts := make([]int64, nTiers)
	for _, obj := range ds.Objects {
		if obj.EndDay >= endDay {
			livingCount++
			tIdx := pol.TierOf(curTier[obj.Index])
			if tIdx >= 0 && tIdx < nTiers {
				tierCounts[tIdx]++
			}
		}
	}
	if livingCount > 0 {
		for i := 0; i < nTiers; i++ {
			finalFraction[i] = float64(tierCounts[i]) / float64(livingCount)
		}
	}

	byClassMap := make(map[string]artifact.ClassWindowMetrics)
	for cls, ct := range byClassTrain {
		cs := byClassTest[cls]
		if ct.TotalY > 0 {
			ct.MeanLatencyMs = ct.LatSum / float64(ct.TotalY)
			for j := 1; j < nTiers; j++ {
				ct.ColdAccessRatio[j-1] = float64(ct.ColdY[j]) / float64(ct.TotalY)
			}
		}
		if cs.TotalY > 0 {
			cs.MeanLatencyMs = cs.LatSum / float64(cs.TotalY)
			for j := 1; j < nTiers; j++ {
				cs.ColdAccessRatio[j-1] = float64(cs.ColdY[j]) / float64(cs.TotalY)
			}
		}
		byClassMap[cls] = artifact.ClassWindowMetrics{
			Train: artifact.WindowMetrics{
				Total:           ct.TotalCost,
				Storage:         ct.StorageCost,
				Access:          ct.AccessCost,
				Move:            ct.MoveCost,
				Eval:            ct.EvalCost,
				ColdAccessRatio: ct.ColdAccessRatio,
				MeanLatencyMs:   ct.MeanLatencyMs,
				Transitions:     ct.Transitions,
				EvalJobs:        ct.EvalJobs,
			},
			Test: artifact.WindowMetrics{
				Total:           cs.TotalCost,
				Storage:         cs.StorageCost,
				Access:          cs.AccessCost,
				Move:            cs.MoveCost,
				Eval:            cs.EvalCost,
				ColdAccessRatio: cs.ColdAccessRatio,
				MeanLatencyMs:   cs.MeanLatencyMs,
				Transitions:     cs.Transitions,
				EvalJobs:        cs.EvalJobs,
			},
		}
	}

	res := &CandidateResult{
		Candidate:         cand,
		Train:             trainMetrics,
		Test:              testMetrics,
		JobsByPath:        jobsByPath,
		Transitions:       totalTransitions,
		FinalTierFraction: finalFraction,
		ByClass:           byClassMap,
	}

	return res, history, nil
}

// Run executes Layer B simulation for a batch of candidates.
func Run(
	ds *aggregate.Dataset,
	cfg SimulationConfig,
	candidates []Candidate,
) (*FullSimulationOutput, error) {
	pre := Preprocess(ds)
	results := make([]CandidateResult, 0, len(candidates))

	for _, cand := range candidates {
		res, _, err := RunCandidate(ds, pre, cfg, cand)
		if err != nil {
			return nil, fmt.Errorf("failed candidate (alpha=%.4f): %w", cand.Alpha, err)
		}
		results = append(results, *res)
	}

	return &FullSimulationOutput{
		Schema:     "rgw-tiering-algo/fullsim/v1",
		Candidates: results,
	}, nil
}

// BuildCandidateList constructs the Layer B candidate evaluation list per FIX_v2 §6.2.
func BuildCandidateList(base policy.Policy, topK []artifact.CandidateA) []Candidate {
	numTiers := len(base.Tiers)
	baseThetas := make([]float64, numTiers-1)
	for j := 0; j < numTiers-1; j++ {
		baseThetas[j] = base.Tiers[j].MinScore
	}

	baseID := artifact.FormatCandidateID(base.EWMAAlpha, baseThetas, base.MinObjectSizeBytes)
	res := []Candidate{
		{
			ID:                 baseID,
			Alpha:              base.EWMAAlpha,
			Theta:              baseThetas,
			MinObjectSizeBytes: base.MinObjectSizeBytes,
			DeferDays:          base.DeferDays,
			MaxEvalHorizonDays: base.MaxEvalHorizonDays,
			IsBaseline:         true,
		},
	}

	seen := map[string]bool{baseID: true}

	for _, cand := range topK {
		id := artifact.FormatCandidateID(cand.Alpha, cand.Theta, 0)
		if seen[id] {
			continue
		}
		seen[id] = true
		res = append(res, Candidate{
			ID:                 id,
			Alpha:              cand.Alpha,
			Theta:              cand.Theta,
			MinObjectSizeBytes: 0,
			DeferDays:          base.DeferDays,
			MaxEvalHorizonDays: base.MaxEvalHorizonDays,
			IsBaseline:         false,
		})
	}
	return res
}

// ExecuteSimulate executes full simulation over candidates, calculates layer_a and delta metrics, and writes full.json per FIX_v2 §6.1, §6.2, §7.2.
func ExecuteSimulate(
	exp *config.Experiment,
	ds *aggregate.Dataset,
	cm *cost.Model,
	basePol policy.Policy,
	windows config.Windows,
	sweepData *artifact.SweepData,
	optData *artifact.OPTData,
	labels map[string]string,
	cat config.SizeCategory,
	outPath string,
) (*artifact.FullData, error) {
	i0 := 0
	initialStorageClass := basePol.Tiers[0].StorageClass

	numTiers := len(basePol.Tiers)
	candidateList := BuildCandidateList(basePol, sweepData.TopK)

	pre := Preprocess(ds)
	simCfg := SimulationConfig{
		CostModel:   cm,
		BasePolicy:  basePol,
		WarmupDays:  exp.WarmupDays,
		SplitDay:    windows.Split,
		InitialTier: i0,
		Labels:      labels,
	}

	resolvedObj, err := config.ResolveObjective(exp, basePol)
	if err != nil {
		return nil, fmt.Errorf("resolve objective: %w", err)
	}

	tierNames := make([]string, numTiers)
	for t := 0; t < numTiers; t++ {
		tierNames[t] = basePol.Tiers[t].StorageClass
	}

	candidatesB := make([]artifact.CandidateB, 0, len(candidateList))
	for _, c := range candidateList {
		resB, _, err := RunCandidate(ds, pre, simCfg, c)
		if err != nil {
			return nil, fmt.Errorf("simulation failed for candidate %s: %w", c.ID, err)
		}

		var ratioTrain *float64
		if optData.Train.Total > 0 {
			r := resB.Train.TotalCost / optData.Train.Total
			ratioTrain = &r
		}
		var ratioTest *float64
		if optData.Test.Total > 0 {
			r := resB.Test.TotalCost / optData.Test.Total
			ratioTest = &r
		}

		trainWM := resB.Train.ToArtifact(ratioTrain)
		testWM := resB.Test.ToArtifact(ratioTest)

		feasible, violation := fast.CheckFeasibility(resolvedObj, trainWM)
		feasibleTest, _ := fast.CheckFeasibility(resolvedObj, testWM)

		layerATrain, layerATest, err := fast.Evaluate(ds, cm, tierNames, i0, c.Alpha, c.Theta, c.MinObjectSizeBytes, windows)
		if err != nil {
			return nil, fmt.Errorf("layer A evaluate failed for candidate %s: %w", c.ID, err)
		}

		var laRatioTrain *float64
		if optData.Train.Total > 0 {
			r := layerATrain.Total / optData.Train.Total
			laRatioTrain = &r
		}
		layerATrain.RatioToOpt = laRatioTrain

		var laRatioTest *float64
		if optData.Test.Total > 0 {
			r := layerATest.Total / optData.Test.Total
			laRatioTest = &r
		}
		layerATest.RatioToOpt = laRatioTest

		deltaTrain := layerATrain.Total - trainWM.Total
		deltaTest := layerATest.Total - testWM.Total

		candB := artifact.CandidateB{
			ID:                 c.ID,
			Alpha:              c.Alpha,
			Theta:              c.Theta,
			MinObjectSizeBytes: c.MinObjectSizeBytes,
			IsBaseline:         c.IsBaseline,
			Feasible:           feasible,
			Violation:          violation,
			FeasibleTest:       feasibleTest,
			Train:              trainWM,
			Test:               testWM,
			LayerA: artifact.LayerAMetrics{
				Train: layerATrain,
				Test:  layerATest,
			},
			DeltaTotalTrain:   deltaTrain,
			DeltaTotalTest:    deltaTest,
			JobsByPath:        resB.JobsByPath.ToMap(),
			FinalTierFraction: resB.FinalTierFraction,
			ByClass:           resB.ByClass,
		}
		candidatesB = append(candidatesB, candB)
	}

	fullData := artifact.FullData{
		Schema: artifact.SchemaFullV3,
		Category: artifact.Category{
			Name:      cat.Name,
			SizeBytes: cat.SizeBytes,
		},
		Tiers:       tierNames,
		InitialTier: initialStorageClass,
		Windows: artifact.OPTWindows{
			TrainStart: windows.TrainStart,
			Split:      windows.Split,
			End:        windows.End,
		},
		Candidates: candidatesB,
	}

	if outPath != "" {
		if err := artifact.WriteJSON(outPath, &fullData); err != nil {
			return nil, fmt.Errorf("write %s: %w", outPath, err)
		}
	}
	return &fullData, nil
}
