// SPDX-License-Identifier: LGPL-2.1-or-later

// Package report generates Markdown simulation reports and proposed policies.
// Spec reference: docs/PLANS/algo/FIX_v1.md §9.1, §9.3, docs/PLANS/algo/FIX_v2.md §7.2, §7.6, docs/PLANS/algo/FIX_v3.md §7.4
// Key Invariant: A7: All numbers derived from JSON output; A8: proposed_policy.json passes policy.Validate.
// Boundary: Report generation and agent policy proposal from typed simulation artifacts.

package report

import (
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"sort"

	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/policy"
	"github.com/strycks/rgw-tiering-algo/internal/artifact"
	"github.com/strycks/rgw-tiering-algo/internal/config"
)

// must stay identical to fast.Better
func candBetter(a, b artifact.CandidateB) bool {
	if a.Feasible != b.Feasible {
		return a.Feasible
	}
	if a.Feasible {
		if a.Train.Total != b.Train.Total {
			return a.Train.Total < b.Train.Total
		}
	} else {
		if a.Violation != b.Violation {
			return a.Violation < b.Violation
		}
		if a.Train.Total != b.Train.Total {
			return a.Train.Total < b.Train.Total
		}
	}
	if a.Alpha != b.Alpha {
		return a.Alpha < b.Alpha
	}
	for i := 0; i < len(a.Theta) && i < len(b.Theta); i++ {
		if a.Theta[i] != b.Theta[i] {
			return a.Theta[i] < b.Theta[i]
		}
	}
	return a.MinObjectSizeBytes < b.MinObjectSizeBytes
}

// Propose selects the best candidate configuration from FullData according to FIX_v1 §9.1.
func Propose(
	exp *config.Experiment,
	full *artifact.FullData,
	basePol policy.Policy,
) (*artifact.ProposalData, *policy.Policy, error) {
	if len(full.Candidates) == 0 {
		return nil, nil, fmt.Errorf("no candidates in full simulation output")
	}

	cands := make([]artifact.CandidateB, len(full.Candidates))
	copy(cands, full.Candidates)
	sort.SliceStable(cands, func(i, j int) bool {
		return candBetter(cands[i], cands[j])
	})

	baselineID := ""
	for _, c := range full.Candidates {
		if c.IsBaseline {
			baselineID = c.ID
			break
		}
	}
	if baselineID == "" && len(full.Candidates) > 0 {
		baselineID = full.Candidates[0].ID
	}

	var status string
	var chosenID *string
	var chosenCopy *artifact.CandidateB
	var chosenGap *artifact.ChosenGap
	var topViolators []artifact.ViolatorItem
	var propPol *policy.Policy

	if cands[0].Feasible {
		status = "FEASIBLE"
		topViolators = []artifact.ViolatorItem{}
		best := cands[0]
		idStr := best.ID
		chosenID = &idStr
		chosenCopy = &best
		chosenGap = &artifact.ChosenGap{
			TrainTotal: best.Train.Total,
			TestTotal:  best.Test.Total,
		}

		p := basePol
		p.Tiers = make([]policy.Tier, len(basePol.Tiers))
		for i, t := range basePol.Tiers {
			p.Tiers[i] = t
			if len(t.AlsoMatches) > 0 {
				p.Tiers[i].AlsoMatches = make([]string, len(t.AlsoMatches))
				copy(p.Tiers[i].AlsoMatches, t.AlsoMatches)
			}
		}
		p.EWMAAlpha = best.Alpha
		p.MinObjectSizeBytes = best.MinObjectSizeBytes
		p.DeferDays = basePol.DeferDays
		p.MaxEvalHorizonDays = basePol.MaxEvalHorizonDays

		nTiers := len(p.Tiers)
		for i := 0; i < nTiers-1 && i < len(best.Theta); i++ {
			p.Tiers[i].MinScore = best.Theta[i]
		}
		p.Tiers[nTiers-1].MinScore = 0.0

		if err := p.Validate(); err != nil {
			return nil, nil, fmt.Errorf("proposed policy failed validation: %w", err)
		}
		propPol = &p
	} else {
		status = "NO_FEASIBLE_CANDIDATE"
		count := 5
		if len(cands) < count {
			count = len(cands)
		}
		topViolators = make([]artifact.ViolatorItem, count)
		for i := 0; i < count; i++ {
			topViolators[i] = artifact.ViolatorItem{
				ID:        cands[i].ID,
				Violation: cands[i].Violation,
				Train:     cands[i].Train,
			}
		}
	}

	// Compute Pareto front on (train.total, train.cold_access_ratio[0])
	getCold0 := func(c artifact.CandidateB) float64 {
		if len(c.Train.ColdAccessRatio) > 0 {
			return c.Train.ColdAccessRatio[0]
		}
		return 0.0
	}

	var paretoCands []artifact.CandidateB
	for i, ci := range full.Candidates {
		dominated := false
		costI := ci.Train.Total
		coldI := getCold0(ci)
		for j, cj := range full.Candidates {
			if i == j {
				continue
			}
			costJ := cj.Train.Total
			coldJ := getCold0(cj)
			if costJ <= costI && coldJ <= coldI && (costJ < costI || coldJ < coldI) {
				dominated = true
				break
			}
		}
		if !dominated {
			paretoCands = append(paretoCands, ci)
		}
	}
	sort.SliceStable(paretoCands, func(i, j int) bool {
		if paretoCands[i].Train.Total != paretoCands[j].Train.Total {
			return paretoCands[i].Train.Total < paretoCands[j].Train.Total
		}
		return paretoCands[i].ID < paretoCands[j].ID
	})
	paretoIDs := make([]string, len(paretoCands))
	for i, c := range paretoCands {
		paretoIDs[i] = c.ID
	}

	// Compute Stability {k, spearman}
	topKLimit := 10
	if exp != nil && exp.TopK > 0 {
		topKLimit = exp.TopK
	}
	k := len(full.Candidates)
	if topKLimit < k {
		k = topKLimit
	}

	var stability *artifact.StabilityStats
	if k >= 1 {
		var spPtr *float64
		if k >= 2 {
			byTrainTotal := make([]artifact.CandidateB, len(full.Candidates))
			copy(byTrainTotal, full.Candidates)
			sort.SliceStable(byTrainTotal, func(i, j int) bool {
				if byTrainTotal[i].Train.Total != byTrainTotal[j].Train.Total {
					return byTrainTotal[i].Train.Total < byTrainTotal[j].Train.Total
				}
				return byTrainTotal[i].ID < byTrainTotal[j].ID
			})
			topKList := byTrainTotal[:k]

			trainRanks := computeRanks(topKList, func(c artifact.CandidateB) float64 { return c.Train.Total })
			testRanks := computeRanks(topKList, func(c artifact.CandidateB) float64 { return c.Test.Total })

			spearman, ok := computePearson(trainRanks, testRanks)
			if ok {
				spPtr = &spearman
			}
		}
		stability = &artifact.StabilityStats{
			K:        k,
			Spearman: spPtr,
		}
	}

	var trainTiesWithChosen *int
	if chosenCopy != nil {
		ties := 0
		for _, c := range full.Candidates {
			if c.ID != chosenCopy.ID && c.Train.Total == chosenCopy.Train.Total {
				ties++
			}
		}
		trainTiesWithChosen = &ties
	}

	propData := &artifact.ProposalData{
		Schema:              artifact.SchemaProposalV2,
		Category:            full.Category,
		Status:              status,
		ChosenID:            chosenID,
		Chosen:              chosenCopy,
		BaselineID:          baselineID,
		TopViolators:        topViolators,
		Pareto:              paretoIDs,
		Stability:           stability,
		ChosenGap:           chosenGap,
		TrainTiesWithChosen: trainTiesWithChosen,
	}

	return propData, propPol, nil
}

func computeRanks(items []artifact.CandidateB, valFn func(artifact.CandidateB) float64) []float64 {
	n := len(items)
	type pair struct {
		idx int
		val float64
	}
	pairs := make([]pair, n)
	for i := 0; i < n; i++ {
		pairs[i] = pair{idx: i, val: valFn(items[i])}
	}
	sort.SliceStable(pairs, func(i, j int) bool {
		return pairs[i].val < pairs[j].val
	})

	ranks := make([]float64, n)
	i := 0
	for i < n {
		j := i + 1
		for j < n && pairs[j].val == pairs[i].val {
			j++
		}
		// 1-based ranks from i+1 to j
		avgRank := float64(i+1+j) / 2.0
		for m := i; m < j; m++ {
			ranks[pairs[m].idx] = avgRank
		}
		i = j
	}
	return ranks
}

func computePearson(x, y []float64) (float64, bool) {
	n := float64(len(x))
	if n < 2 {
		return 0, false
	}
	var sumX, sumY float64
	for i := range x {
		sumX += x[i]
		sumY += y[i]
	}
	meanX := sumX / n
	meanY := sumY / n

	var cov, varX, varY float64
	for i := range x {
		dx := x[i] - meanX
		dy := y[i] - meanY
		cov += dx * dy
		varX += dx * dx
		varY += dy * dy
	}
	if varX <= 1e-12 || varY <= 1e-12 {
		return 0, false
	}
	return cov / math.Sqrt(varX*varY), true
}

// statOptional reports whether path exists; only fs.ErrNotExist means absent (FIX_v2 §7.1, FIX_v3 §7.4).
func statOptional(path string) (exists bool, err error) {
	if _, err := os.Stat(path); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// WriteProposal writes proposal.json and conditionally proposed_policy.json per FIX_v1 §9.1.
func WriteProposal(outDir string, propData *artifact.ProposalData, propPol *policy.Policy) error {
	polPath := filepath.Join(outDir, "proposed_policy.json")
	if propData.Status != "FEASIBLE" {
		exists, err := statOptional(polPath)
		if err != nil {
			return fmt.Errorf("stat proposed_policy.json: %w", err)
		}
		if exists {
			return fmt.Errorf("stale proposed_policy.json exists in %s", outDir)
		}
	}

	propPath := filepath.Join(outDir, "proposal.json")
	if err := artifact.WriteJSON(propPath, propData); err != nil {
		return fmt.Errorf("write proposal.json: %w", err)
	}

	if propData.Status == "FEASIBLE" {
		if propPol == nil {
			return fmt.Errorf("proposed policy is nil for FEASIBLE status")
		}
		if err := artifact.WriteJSON(polPath, propPol); err != nil {
			return fmt.Errorf("write proposed_policy.json: %w", err)
		}
	}
	return nil
}
