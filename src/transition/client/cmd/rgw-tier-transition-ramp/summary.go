// SPDX-License-Identifier: LGPL-2.1-or-later

package main

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"sort"
	"time"
)

type summary struct {
	ItemsTotal                    int            `json:"items_total"`
	ItemsByFinal                  map[string]int `json:"items_by_final"`
	DiscoverAttempts              int            `json:"discover_attempts"`
	TransitionAttempts            int            `json:"transition_attempts"`
	TransitionAttemptsByOutcome   map[string]int `json:"transition_attempts_by_outcome"`
	TransportErrors               map[string]int `json:"transport_errors"`
	CompletedObjectsPerSec        float64        `json:"completed_objects_per_sec"`
	FinishedItemsPerSec           float64        `json:"finished_items_per_sec"`
	TransitionAttemptsPerSec      float64        `json:"transition_attempts_per_sec"`
	CompletedLogicalBytes         uint64         `json:"completed_logical_bytes"`
	CompletedLogicalMiBPerSec     float64        `json:"completed_logical_mib_per_sec"`
	TransitionAttemptLatencyP50Us *int64         `json:"transition_attempt_latency_p50_us"`
	TransitionAttemptLatencyP95Us *int64         `json:"transition_attempt_latency_p95_us"`
	TransitionAttemptLatencyP99Us *int64         `json:"transition_attempt_latency_p99_us"`
	ItemLatencyP50Us              *int64         `json:"item_latency_p50_us"`
	ItemLatencyP95Us              *int64         `json:"item_latency_p95_us"`
	ItemLatencyP99Us              *int64         `json:"item_latency_p99_us"`
	CompletedItemLatencyP50Us     *int64         `json:"completed_item_latency_p50_us"`
	CompletedItemLatencyP95Us     *int64         `json:"completed_item_latency_p95_us"`
	CompletedItemLatencyP99Us     *int64         `json:"completed_item_latency_p99_us"`
	ElapsedUs                     int64          `json:"elapsed_us"`
}

func percentile(durs []time.Duration, p float64) (time.Duration, bool) {
	if len(durs) == 0 {
		return 0, false
	}
	sorted := make([]time.Duration, len(durs))
	copy(sorted, durs)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })

	idx := int(math.Ceil(p/100.0*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx], true
}

func toMicrosecondsPtr(d time.Duration, ok bool) *int64 {
	if !ok {
		return nil
	}
	us := d.Microseconds()
	return &us
}

func formatDurationOrNA(d time.Duration, ok bool) string {
	if !ok {
		return "n/a"
	}
	return d.String()
}

func aggregate(results []itemResult, elapsed time.Duration) summary {
	s := summary{
		ItemsTotal:                  len(results),
		ItemsByFinal:                make(map[string]int),
		TransitionAttemptsByOutcome: make(map[string]int),
		TransportErrors: map[string]int{
			"discover":   0,
			"transition": 0,
		},
		ElapsedUs: elapsed.Microseconds(),
	}

	var allTransitionLatencies []time.Duration
	var allItemLatencies []time.Duration
	var completedItemLatencies []time.Duration

	for _, res := range results {
		s.ItemsByFinal[res.Final]++
		s.DiscoverAttempts += res.DiscoverAttempts
		s.TransitionAttempts += res.TransitionAttempts
		s.TransportErrors["discover"] += res.TransportErrorsDiscover
		s.TransportErrors["transition"] += res.TransportErrorsTransition
		s.CompletedLogicalBytes += res.CompletedBytes

		for _, o := range res.AttemptOutcomes {
			s.TransitionAttemptsByOutcome[o.String()]++
		}
		allTransitionLatencies = append(allTransitionLatencies, res.AttemptLatencies...)
		allItemLatencies = append(allItemLatencies, res.Latency)

		if res.Final == "COMPLETED" {
			completedItemLatencies = append(completedItemLatencies, res.Latency)
		}
	}

	elapsedSec := elapsed.Seconds()
	if elapsedSec > 0 {
		completedCount := float64(s.ItemsByFinal["COMPLETED"])
		s.CompletedObjectsPerSec = completedCount / elapsedSec
		s.FinishedItemsPerSec = float64(s.ItemsTotal) / elapsedSec
		s.TransitionAttemptsPerSec = float64(s.TransitionAttempts) / elapsedSec
		s.CompletedLogicalMiBPerSec = float64(s.CompletedLogicalBytes) / (1024 * 1024) / elapsedSec
	}

	p50, ok50 := percentile(allTransitionLatencies, 50)
	p95, ok95 := percentile(allTransitionLatencies, 95)
	p99, ok99 := percentile(allTransitionLatencies, 99)
	s.TransitionAttemptLatencyP50Us = toMicrosecondsPtr(p50, ok50)
	s.TransitionAttemptLatencyP95Us = toMicrosecondsPtr(p95, ok95)
	s.TransitionAttemptLatencyP99Us = toMicrosecondsPtr(p99, ok99)

	ip50, iok50 := percentile(allItemLatencies, 50)
	ip95, iok95 := percentile(allItemLatencies, 95)
	ip99, iok99 := percentile(allItemLatencies, 99)
	s.ItemLatencyP50Us = toMicrosecondsPtr(ip50, iok50)
	s.ItemLatencyP95Us = toMicrosecondsPtr(ip95, iok95)
	s.ItemLatencyP99Us = toMicrosecondsPtr(ip99, iok99)

	cip50, ciok50 := percentile(completedItemLatencies, 50)
	cip95, ciok95 := percentile(completedItemLatencies, 95)
	cip99, ciok99 := percentile(completedItemLatencies, 99)
	s.CompletedItemLatencyP50Us = toMicrosecondsPtr(cip50, ciok50)
	s.CompletedItemLatencyP95Us = toMicrosecondsPtr(cip95, ciok95)
	s.CompletedItemLatencyP99Us = toMicrosecondsPtr(cip99, ciok99)

	return s
}

func printSummary(s summary, elapsed time.Duration) {
	fmt.Println("\n================ RAMP BENCHMARK SUMMARY ================")
	fmt.Printf("Elapsed:                       %v\n", elapsed)
	fmt.Printf("Total Input Items:             %d\n", s.ItemsTotal)
	fmt.Printf("Items by Final Result:\n")
	for k, v := range s.ItemsByFinal {
		fmt.Printf("  - %-25s: %d\n", k, v)
	}
	fmt.Printf("Discover Attempts:             %d\n", s.DiscoverAttempts)
	fmt.Printf("Transition Attempts:           %d\n", s.TransitionAttempts)
	fmt.Printf("Transition Attempts by Outcome:\n")
	for k, v := range s.TransitionAttemptsByOutcome {
		fmt.Printf("  - %-25s: %d\n", k, v)
	}
	fmt.Printf("Transport Errors:              discover=%d, transition=%d\n",
		s.TransportErrors["discover"], s.TransportErrors["transition"])
	fmt.Printf("Throughput:\n")
	fmt.Printf("  - Completed objects/sec:     %.2f\n", s.CompletedObjectsPerSec)
	fmt.Printf("  - Finished items/sec:        %.2f\n", s.FinishedItemsPerSec)
	fmt.Printf("  - Transition attempts/sec:   %.2f\n", s.TransitionAttemptsPerSec)
	fmt.Printf("  - Completed logical data:    %.2f MiB (%.2f MiB/s)\n",
		float64(s.CompletedLogicalBytes)/(1024*1024), s.CompletedLogicalMiBPerSec)

	formatDurPtr := func(p *int64) string {
		if p == nil {
			return "n/a"
		}
		return (time.Duration(*p) * time.Microsecond).String()
	}

	fmt.Printf("Transition Attempt Latencies:\n")
	fmt.Printf("  - p50: %s, p95: %s, p99: %s\n",
		formatDurPtr(s.TransitionAttemptLatencyP50Us),
		formatDurPtr(s.TransitionAttemptLatencyP95Us),
		formatDurPtr(s.TransitionAttemptLatencyP99Us))
	fmt.Printf("Total Item Latencies (all items):\n")
	fmt.Printf("  - p50: %s, p95: %s, p99: %s\n",
		formatDurPtr(s.ItemLatencyP50Us),
		formatDurPtr(s.ItemLatencyP95Us),
		formatDurPtr(s.ItemLatencyP99Us))
	fmt.Printf("Completed Item Latencies:\n")
	fmt.Printf("  - p50: %s, p95: %s, p99: %s\n",
		formatDurPtr(s.CompletedItemLatencyP50Us),
		formatDurPtr(s.CompletedItemLatencyP95Us),
		formatDurPtr(s.CompletedItemLatencyP99Us))
	fmt.Println("========================================================")
}

func writeSummaryJSON(s summary, path string) error {
	data, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0644)
}
