// SPDX-License-Identifier: LGPL-2.1-or-later

// Command rgw-tier-transition-ramp provides a concurrency measurement and load ramp tool
// for benchmarking rgw-tier-transitiond.
//
// Reads a JSON Lines file of objects to transition, dispatches across N concurrent worker goroutines,
// backs off with jitter on retryable outcomes, and aggregates attempt and object metrics separately.
package main

import (
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/strycks/rgw-tiering-transition/client"
)

func main() {
	socketPath := flag.String("socket", "/run/rgw-tiering/transition.sock", "Path to daemon Unix domain socket")
	inputPath := flag.String("input", "", "Path to JSON Lines input file")
	concurrency := flag.Int("concurrency", 2, "Number of concurrent worker goroutines")
	timeout := flag.Duration("timeout", 5*time.Minute, "Timeout per operation attempt")
	discoverFirst := flag.Bool("discover-first", false, "Execute DISCOVER first and send observed mtime as expected_mtime_ns")
	summaryJSON := flag.String("summary-json", "", "Optional path to export summary metrics as JSON")

	flag.Parse()

	if *inputPath == "" {
		fmt.Fprintf(os.Stderr, "Error: --input is required\n")
		os.Exit(1)
	}

	if err := validateFlags(*concurrency, *timeout); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(2)
	}

	file, err := os.Open(*inputPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error opening input file: %v\n", err)
		os.Exit(1)
	}
	defer file.Close()

	items, err := loadItems(file, maxInputLineBytes)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(2)
	}

	fmt.Printf("Loaded %d items. Running ramp with concurrency=%d, discover_first=%v\n",
		len(items), *concurrency, *discoverFirst)

	c := client.NewClient(*socketPath, 5*time.Second)
	r := newRunner(c, *timeout, *discoverFirst)

	start := time.Now()
	results := r.run(*concurrency, items)
	elapsed := time.Since(start)

	s := aggregate(results, elapsed)
	printSummary(s, elapsed)

	if *summaryJSON != "" {
		if err := writeSummaryJSON(s, *summaryJSON); err != nil {
			fmt.Fprintf(os.Stderr, "Error writing summary JSON to %s: %v\n", *summaryJSON, err)
			os.Exit(1)
		}
		fmt.Printf("Wrote summary JSON to %s\n", *summaryJSON)
	}
}
