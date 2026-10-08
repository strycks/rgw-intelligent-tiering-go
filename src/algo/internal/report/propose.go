// Package report generates Markdown and interactive HTML simulation reports and proposed policies.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §9.2, §13.3, §13.4, §13.5
// Key Invariant: A7: All numbers derived from JSON output; A8: proposed_policy.json passes policy.Validate.
// Boundary: Report generation and agent policy proposal from simulation artifacts.

package report

import (
	"encoding/json"
	"fmt"
	"math"
	"sort"

	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/policy"
	"github.com/strycks/rgw-tiering-algo/internal/config"
	"github.com/strycks/rgw-tiering-algo/internal/fullsim"
)

type ViolatingCandidate struct {
	Candidate       fullsim.Candidate  `json:"candidate"`
	TotalCostTrain  float64            `json:"total_cost_train"`
	TotalViolation  float64            `json:"total_violation"`
	ConstraintDiffs map[string]float64 `json:"constraint_diffs"`
}

type ProposalResult struct {
	Status                 string                   `json:"status"` // "FEASIBLE" or "NO_FEASIBLE_CANDIDATE"
	ChosenCandidate        *fullsim.Candidate       `json:"chosen_candidate,omitempty"`
	ChosenCandidateResult  *fullsim.CandidateResult `json:"chosen_candidate_result,omitempty"`
	ProposedPolicy         *policy.Policy           `json:"proposed_policy,omitempty"`
	ProposedPolicyJSON     string                   `json:"proposed_policy_json,omitempty"`
	TopViolatingCandidates []ViolatingCandidate     `json:"top_violating_candidates,omitempty"`
}

// Propose selects the best feasible candidate based on train window total_cost and constraints.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §9.2
func Propose(
	candidates []fullsim.CandidateResult,
	basePol policy.Policy,
	objCfg config.ObjectiveConfig,
) (*ProposalResult, error) {
	if len(candidates) == 0 {
		return nil, fmt.Errorf("no candidates provided to propose")
	}

	tierIndices := make(map[string]int)
	for i, t := range basePol.Tiers {
		tierIndices[t.StorageClass] = i
	}

	var feasibleResults []fullsim.CandidateResult
	var violatingList []ViolatingCandidate

	for _, candRes := range candidates {
		isFeasible := true
		var totalViol float64
		diffs := make(map[string]float64)

		for _, c := range objCfg.Constraints {
			var val float64
			switch c.Metric {
			case "cold_access_ratio":
				idx, ok := tierIndices[c.TierFrom]
				if !ok || idx <= 0 || idx-1 >= len(candRes.Train.ColdAccessRatio) {
					isFeasible = false
					continue
				}
				val = candRes.Train.ColdAccessRatio[idx-1]
			case "mean_latency_ms":
				val = candRes.Train.MeanLatencyMs
			}

			if val > c.Max {
				isFeasible = false
				if c.Max > 0 {
					totalViol += (val / c.Max) - 1.0
				} else {
					totalViol += val
				}
				diffs[c.Metric] = val - c.Max
			}
		}

		if isFeasible {
			feasibleResults = append(feasibleResults, candRes)
		} else {
			violatingList = append(violatingList, ViolatingCandidate{
				Candidate:       candRes.Candidate,
				TotalCostTrain:  candRes.Train.TotalCost,
				TotalViolation:  totalViol,
				ConstraintDiffs: diffs,
			})
		}
	}

	if len(feasibleResults) > 0 {
		// Deterministic sort: total_cost ASC, then alpha DESC, then theta[0] DESC
		sort.Slice(feasibleResults, func(i, j int) bool {
			ci := feasibleResults[i]
			cj := feasibleResults[j]
			if math.Abs(ci.Train.TotalCost-cj.Train.TotalCost) > 1e-9 {
				return ci.Train.TotalCost < cj.Train.TotalCost
			}
			if math.Abs(ci.Candidate.Alpha-cj.Candidate.Alpha) > 1e-9 {
				return ci.Candidate.Alpha > cj.Candidate.Alpha
			}
			th0_i := 0.0
			if len(ci.Candidate.Theta) > 0 {
				th0_i = ci.Candidate.Theta[0]
			}
			th0_j := 0.0
			if len(cj.Candidate.Theta) > 0 {
				th0_j = cj.Candidate.Theta[0]
			}
			return th0_i > th0_j
		})

		best := feasibleResults[0]

		// Construct proposed policy matching agent config format
		propPol := basePol
		propPol.Tiers = make([]policy.Tier, len(basePol.Tiers))
		for i, t := range basePol.Tiers {
			propPol.Tiers[i] = t
			if len(t.AlsoMatches) > 0 {
				propPol.Tiers[i].AlsoMatches = make([]string, len(t.AlsoMatches))
				copy(propPol.Tiers[i].AlsoMatches, t.AlsoMatches)
			}
		}
		propPol.EWMAAlpha = best.Candidate.Alpha
		propPol.MinObjectSizeBytes = best.Candidate.MinObjectSizeBytes
		propPol.DeferDays = basePol.DeferDays
		propPol.MaxEvalHorizonDays = basePol.MaxEvalHorizonDays

		nTiers := len(propPol.Tiers)
		for i := 0; i < nTiers-1; i++ {
			propPol.Tiers[i].MinScore = best.Candidate.Theta[i]
		}
		propPol.Tiers[nTiers-1].MinScore = 0.0

		// Invariant: A8: proposed_policy.json always passes policy.Validate
		if err := propPol.Validate(); err != nil {
			return nil, fmt.Errorf("proposed policy failed validation: %w", err)
		}

		policyBytes, err := json.MarshalIndent(propPol, "", "  ")
		if err != nil {
			return nil, fmt.Errorf("failed to marshal proposed policy: %w", err)
		}

		return &ProposalResult{
			Status:                "FEASIBLE",
			ChosenCandidate:       &best.Candidate,
			ChosenCandidateResult: &best,
			ProposedPolicy:        &propPol,
			ProposedPolicyJSON:    string(policyBytes),
		}, nil
	}

	// No feasible candidates: return top 5 least violating
	sort.Slice(violatingList, func(i, j int) bool {
		return violatingList[i].TotalViolation < violatingList[j].TotalViolation
	})
	top5 := violatingList
	if len(top5) > 5 {
		top5 = top5[:5]
	}

	return &ProposalResult{
		Status:                 "NO_FEASIBLE_CANDIDATE",
		TopViolatingCandidates: top5,
	}, nil
}
