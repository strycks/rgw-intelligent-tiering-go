// SPDX-License-Identifier: LGPL-2.1-or-later

// Package testoracle provides a ground-truth reference implementation of Layer A simulation.
// Spec reference: docs/PLANS/algo/FIX_v1.md §6.1, §11.4
// Key Invariant: Independent daily simulation calling ewma.Update, policy.Desired, and cost directly.
// Boundary: Reference oracle for testing only; not imported by production simulation pipelines.

package testoracle

import (
	"fmt"

	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/ewma"
	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/policy"
	"github.com/strycks/rgw-tiering-algo/internal/aggregate"
	"github.com/strycks/rgw-tiering-algo/internal/artifact"
	"github.com/strycks/rgw-tiering-algo/internal/cost"
)

// SimulateWindow runs the exact daily causal simulation for an object set over [windowStart, windowEnd).
func SimulateWindow(
	ds *aggregate.Dataset,
	cm *cost.Model,
	tiers []string,
	i0 int,
	alpha float64,
	theta []float64,
	m int64,
	windowStart, windowEnd int64,
) (artifact.WindowMetrics, error) {
	numTiers := len(tiers)
	polTiers := make([]policy.Tier, numTiers)
	for t := 0; t < numTiers; t++ {
		minScore := 0.0
		if t < len(theta) {
			minScore = theta[t]
		}
		polTiers[t] = policy.Tier{
			StorageClass: tiers[t],
			MinScore:     minScore,
		}
	}
	pol := policy.Policy{
		EWMAAlpha: alpha,
		Tiers:     polTiers,
	}

	var storageTotal, accessTotal, moveTotal float64
	var totalAccesses uint64
	var totalLatency float64
	coldAccesses := make([]uint64, numTiers-1)
	recordCount := make([]int64, numTiers)
	var totalRecords int64
	transitions := make(map[string]int64)

	for _, obj := range ds.Objects {
		c := obj.CreateDay
		e := obj.EndDay
		z := obj.Size
		isSmall := z < m

		accessMap := make(map[int64]uint32, len(obj.Accesses))
		for _, acc := range obj.Accesses {
			accessMap[acc.Day] = acc.Count
		}

		sPrev := 0.0
		sPrevPrev := 0.0

		// Day c
		yC := accessMap[c]
		sCurr, err := ewma.Update(0, int64(yC), 1, alpha)
		if err != nil {
			return artifact.WindowMetrics{}, fmt.Errorf("oracle ewma day %d obj %s: %w", c, obj.ID, err)
		}

		if c >= windowStart && c < windowEnd {
			storageTotal += cm.StorageCost(z, tiers[i0])
			accessTotal += cm.AccessCost(z, tiers[i0], yC)
			totalAccesses += uint64(yC)
			totalLatency += float64(yC) * float64(cm.Tiers[tiers[i0]].LatencyMs)
			for j := 1; j < numTiers; j++ {
				if i0 >= j {
					coldAccesses[j-1] += uint64(yC)
				}
			}
		}

		sPrev = sCurr

		// Days c+1 .. e-1
		for d := c + 1; d < e; d++ {
			yD := accessMap[d]
			sNext, err := ewma.Update(sPrev, int64(yD), 1, alpha)
			if err != nil {
				return artifact.WindowMetrics{}, fmt.Errorf("oracle ewma day %d obj %s: %w", d, obj.ID, err)
			}
			sCurr = sNext

			curTier := i0
			if !isSmall {
				curTier = pol.Desired(sPrev)
			}

			prevTier := i0
			if d == c+1 {
				prevTier = i0
			} else {
				if !isSmall {
					prevTier = pol.Desired(sPrevPrev)
				}
			}

			if d >= windowStart && d < windowEnd {
				// Day cost
				storageTotal += cm.StorageCost(z, tiers[curTier])
				accessTotal += cm.AccessCost(z, tiers[curTier], yD)
				totalAccesses += uint64(yD)
				totalLatency += float64(yD) * float64(cm.Tiers[tiers[curTier]].LatencyMs)
				for j := 1; j < numTiers; j++ {
					if curTier >= j {
						coldAccesses[j-1] += uint64(yD)
					}
				}

				if !isSmall {
					recordCount[curTier]++
					totalRecords++
				}

				// Move cost
				if prevTier != curTier {
					mv := cm.MoveCost(z, tiers[prevTier], tiers[curTier])
					moveTotal += mv
					pairKey := fmt.Sprintf("%s->%s", tiers[prevTier], tiers[curTier])
					transitions[pairKey]++
				}
			}

			sPrevPrev = sPrev
			sPrev = sCurr
		}
	}

	coldRatio := make([]float64, numTiers-1)
	if totalAccesses > 0 {
		for j := 0; j < numTiers-1; j++ {
			coldRatio[j] = float64(coldAccesses[j]) / float64(totalAccesses)
		}
	}

	meanLatency := 0.0
	if totalAccesses > 0 {
		meanLatency = totalLatency / float64(totalAccesses)
	}

	tierFrac := make([]float64, numTiers)
	if totalRecords > 0 {
		for t := 0; t < numTiers; t++ {
			tierFrac[t] = float64(recordCount[t]) / float64(totalRecords)
		}
	}

	return artifact.WindowMetrics{
		Total:           storageTotal + accessTotal + moveTotal,
		Storage:         storageTotal,
		Access:          accessTotal,
		Move:            moveTotal,
		Eval:            0.0,
		ColdAccessRatio: coldRatio,
		MeanLatencyMs:   meanLatency,
		Transitions:     transitions,
		EvalJobs:        0,
		TierFraction:    tierFrac,
	}, nil
}
