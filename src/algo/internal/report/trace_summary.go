// Package report generates Markdown simulation reports from typed artifacts.
// Spec reference: docs/PLANS/algo/FIX_v1.md §9.2
// Key Invariant: Nearest-rank percentiles, window creation counts, and object size buckets.
// Boundary: Dataset summary metrics generation.

package report

import (
	"math"
	"sort"

	"github.com/strycks/rgw-tiering-algo/internal/aggregate"
	"github.com/strycks/rgw-tiering-algo/internal/artifact"
	"github.com/strycks/rgw-tiering-algo/internal/config"
)

// GenerateTraceSummary computes dataset summary metrics per FIX_v1 §9.2.
func GenerateTraceSummary(
	ds *aggregate.Dataset,
	windows config.Windows,
	labels map[string]string,
) *artifact.TraceSummaryData {
	nObjects := int64(len(ds.Objects))
	startDay := ds.Config.StartDay
	nDays := ds.Config.NDays
	endDay := startDay + nDays

	eventsByOp := make(map[string]int64)
	for op, cnt := range ds.Metrics.OpCounts {
		eventsByOp[string(op)] = cnt
	}

	var deletedObjects int64
	var warmupCreated, trainCreated, testCreated int64
	sizes := make([]int64, len(ds.Objects))

	var lt128, b128to1M, gte1M int64
	var classCounts map[string]int64
	if len(labels) > 0 {
		classCounts = make(map[string]int64)
	}

	for i, obj := range ds.Objects {
		sizes[i] = obj.Size

		if obj.EndDay < endDay {
			deletedObjects++
		}

		c := obj.CreateDay
		if c >= startDay && c < windows.TrainStart {
			warmupCreated++
		} else if c >= windows.TrainStart && c < windows.Split {
			trainCreated++
		} else if c >= windows.Split && c < windows.End {
			testCreated++
		}

		if obj.Size < 131072 {
			lt128++
		} else if obj.Size < 1048576 {
			b128to1M++
		} else {
			gte1M++
		}

		if len(labels) > 0 {
			cls := labels[obj.ID]
			if cls == "" {
				cls = "unlabeled"
			}
			classCounts[cls]++
		}
	}

	sort.Slice(sizes, func(i, j int) bool { return sizes[i] < sizes[j] })

	var p50, p90, p99, maxSize int64
	if len(sizes) > 0 {
		maxSize = sizes[len(sizes)-1]
		calcRank := func(p float64) int64 {
			idx := int(math.Ceil(p/100.0*float64(len(sizes)))) - 1
			if idx < 0 {
				idx = 0
			}
			if idx >= len(sizes) {
				idx = len(sizes) - 1
			}
			return sizes[idx]
		}
		p50 = calcRank(50)
		p90 = calcRank(90)
		p99 = calcRank(99)
	}

	return &artifact.TraceSummaryData{
		Schema:            artifact.SchemaTraceSummaryV1,
		NObjects:          nObjects,
		StartDay:          startDay,
		NDays:             nDays,
		EventsByOp:        eventsByOp,
		Counted:           ds.Metrics.TotalEvents,
		Uncounted:         ds.Metrics.UncountedEvents,
		ReusedAfterDelete: ds.Metrics.ReusedAfterDelete,
		DeletedObjects:    deletedObjects,
		CreatedByWindow: artifact.CreatedByWindow{
			Warmup: warmupCreated,
			Train:  trainCreated,
			Test:   testCreated,
		},
		ClassCounts: classCounts,
		SizeBytes: artifact.SizePercentiles{
			P50: p50,
			P90: p90,
			P99: p99,
			Max: maxSize,
		},
		SizeBuckets: artifact.SizeBuckets{
			Lt128KiB:             lt128,
			Between128KiBAnd1MiB: b128to1M,
			Gte1MiB:              gte1M,
		},
	}
}
