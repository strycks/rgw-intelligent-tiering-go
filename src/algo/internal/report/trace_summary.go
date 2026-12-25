// SPDX-License-Identifier: LGPL-2.1-or-later

// Package report generates simulation summaries and reports from typed artifacts.
// Spec reference: docs/PLANS/algo/FIX_v1.md §9.2, docs/PLANS/algo/FIX_v2.md §7.3
// Key Invariant: Exact count sum invariants: sum(class_counts)=n_objects, sum(accesses_by_class)=total_accesses=warmup+train+test.
// Boundary: Dataset summary metrics generation.

package report

import (
	"fmt"

	"github.com/strycks/rgw-tiering-algo/internal/aggregate"
	"github.com/strycks/rgw-tiering-algo/internal/artifact"
	"github.com/strycks/rgw-tiering-algo/internal/config"
)

// GenerateTraceSummary computes dataset summary metrics per FIX_v2 §7.3.
func GenerateTraceSummary(
	ds *aggregate.Dataset,
	windows config.Windows,
) (*artifact.TraceSummaryData, error) {
	nObjects := int64(len(ds.Objects))
	nDays := ds.Config.NDays

	classCounts := make(map[string]int64)
	accessesByClass := make(map[string]int64)
	var totalAccesses int64
	var warmupAccesses, trainAccesses, testAccesses int64
	var putOnlyObjects int64
	var maxDailyCount uint32

	for _, obj := range ds.Objects {
		cls := obj.Class
		if cls == "" {
			cls = "unlabeled"
		}
		classCounts[cls]++

		isPutOnly := false
		if len(obj.Accesses) == 1 && obj.Accesses[0].Day == 0 && obj.Accesses[0].Count == 1 {
			isPutOnly = true
		}
		if isPutOnly {
			putOnlyObjects++
		}

		for _, acc := range obj.Accesses {
			cnt := int64(acc.Count)
			totalAccesses += cnt
			accessesByClass[cls] += cnt
			if acc.Count > maxDailyCount {
				maxDailyCount = acc.Count
			}

			d := acc.Day
			if d >= 0 && d < windows.TrainStart {
				warmupAccesses += cnt
			} else if d >= windows.TrainStart && d < windows.Split {
				trainAccesses += cnt
			} else if d >= windows.Split && d < windows.End {
				testAccesses += cnt
			}
		}
	}

	// Verify invariants
	var sumClasses int64
	for _, cnt := range classCounts {
		sumClasses += cnt
	}
	if sumClasses != nObjects {
		return nil, fmt.Errorf("trace summary invariant failed: sum(class_counts)=%d != n_objects=%d", sumClasses, nObjects)
	}

	var sumAccessesByClass int64
	for _, cnt := range accessesByClass {
		sumAccessesByClass += cnt
	}
	if sumAccessesByClass != totalAccesses {
		return nil, fmt.Errorf("trace summary invariant failed: sum(accesses_by_class)=%d != total_accesses=%d", sumAccessesByClass, totalAccesses)
	}

	sumWindows := warmupAccesses + trainAccesses + testAccesses
	if sumWindows != totalAccesses {
		return nil, fmt.Errorf("trace summary invariant failed: warmup(%d)+train(%d)+test(%d)=%d != total_accesses=%d",
			warmupAccesses, trainAccesses, testAccesses, sumWindows, totalAccesses)
	}

	return &artifact.TraceSummaryData{
		Schema:   artifact.SchemaTraceSummaryV2,
		NObjects: nObjects,
		NDays:    nDays,
		Windows: artifact.OPTWindows{
			TrainStart: windows.TrainStart,
			Split:      windows.Split,
			End:        windows.End,
		},
		TotalAccesses: totalAccesses,
		AccessesByWindow: artifact.AccessesByWindow{
			Warmup: warmupAccesses,
			Train:  trainAccesses,
			Test:   testAccesses,
		},
		ClassCounts:     classCounts,
		AccessesByClass: accessesByClass,
		PutOnlyObjects:  putOnlyObjects,
		MaxDailyCount:   maxDailyCount,
	}, nil
}
