// Package report generates Markdown simulation reports from typed artifacts.
// Spec reference: docs/PLANS/algo/FIX_v1.md §9.2
// Key Invariant: Payback data generated for 8 standard sizes across all demotion tier pairs.
// Boundary: Payback table generation for economic analysis.

package report

import (
	"github.com/strycks/rgw-tiering-algo/internal/artifact"
	"github.com/strycks/rgw-tiering-algo/internal/cost"
)

var PaybackSizes = []int64{
	4096,
	65536,
	131072,
	1048576,
	16777216,
	134217728,
	1073741824,
	17179869184,
}

// GeneratePaybackData creates payback/v1 artifact rows for all demotion pairs per FIX_v1 §9.2.
func GeneratePaybackData(cm *cost.Model, tiers []string) *artifact.PaybackData {
	var rows []artifact.PaybackRow
	gibBytes := float64(1024 * 1024 * 1024)

	for _, sz := range PaybackSizes {
		for a := 0; a < len(tiers); a++ {
			for b := a + 1; b < len(tiers); b++ {
				from := tiers[a]
				to := tiers[b]
				moveCost := cm.MoveCost(sz, from, to)
				moveCostPerGiB := moveCost / (float64(sz) / gibBytes)
				savingPerDay := cm.StorageCost(sz, from) - cm.StorageCost(sz, to)

				var paybackDays *float64
				if savingPerDay > 0 {
					days := moveCost / savingPerDay
					paybackDays = &days
				}

				rows = append(rows, artifact.PaybackRow{
					SizeBytes:      sz,
					From:           from,
					To:             to,
					MoveCost:       moveCost,
					MoveCostPerGiB: moveCostPerGiB,
					SavingPerDay:   savingPerDay,
					PaybackDays:    paybackDays,
				})
			}
		}
	}

	return &artifact.PaybackData{
		Schema: artifact.SchemaPaybackV1,
		Rows:   rows,
	}
}
