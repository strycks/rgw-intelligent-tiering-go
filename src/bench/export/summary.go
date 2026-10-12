package export

import (
	"bufio"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/strycks/rgw-tiering-bench/phases"
)

func formatFloat3(val float64) string {
	rounded := math.Round(val*1000.0) / 1000.0
	// Avoid -0.000
	if math.Abs(rounded) < 1e-9 {
		rounded = 0.0
	}
	return fmt.Sprintf("%.3f", rounded)
}

type manifestSummaryData struct {
	RunID       string `json:"run_id"`
	System      string `json:"system"`
	NObserved   *int64 `json:"n_observed"`
	ObjectCount *int64 `json:"object_count"`
}

type listingLine struct {
	TsStart time.Time        `json:"ts_start"`
	TsEnd   time.Time        `json:"ts_end"`
	Classes map[string]int64 `json:"classes"`
}

// ExportSettleSummary implements PLAN_v1 §7.1.
// Returns (missingSettle, error). If wait/settle/listing.jsonl does not exist,
// missingSettle is true and error is nil.
func ExportSettleSummary(evidenceDir, outDir string, phaseRecords []phases.PhaseRecord, storageClasses []string, listIntervalS int) (bool, error) {
	listingPath := filepath.Join(evidenceDir, "wait", "settle", "listing.jsonl")
	if st, err := os.Stat(listingPath); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return true, nil
		}
		return false, fmt.Errorf("failed to stat %s: %w", listingPath, err)
	} else if st.IsDir() {
		return false, fmt.Errorf("%s is a directory", listingPath)
	}

	// 1. Read manifest.json
	manifestPath := filepath.Join(evidenceDir, "manifest.json")
	mData, err := os.ReadFile(manifestPath)
	if err != nil {
		return false, fmt.Errorf("failed to read %s: %w", manifestPath, err)
	}
	var m manifestSummaryData
	if err := json.Unmarshal(mData, &m); err != nil {
		return false, fmt.Errorf("failed to parse %s: %w", manifestPath, err)
	}
	system := m.System
	if strings.TrimSpace(system) == "" {
		system = "unknown"
	}
	var nObserved int64
	if m.NObserved != nil {
		nObserved = *m.NObserved
	} else if m.ObjectCount != nil {
		nObserved = *m.ObjectCount
	} else {
		return false, fmt.Errorf("missing n_observed and object_count in %s", manifestPath)
	}

	// 2. Find t0: last OK end event of phase "put"
	var t0 time.Time
	for _, pr := range phaseRecords {
		if pr.Phase == "put" && pr.Event == "end" && strings.EqualFold(pr.Status, "OK") {
			t0 = pr.Ts
		}
	}
	if t0.IsZero() {
		return false, fmt.Errorf("missing OK end event for phase 'put' in phases.jsonl")
	}

	// 3. Find last start of phase "settle" and corresponding end status
	var settleStartTs time.Time
	for _, pr := range phaseRecords {
		if pr.Phase == "settle" && pr.Event == "start" {
			settleStartTs = pr.Ts
		}
	}

	settleStatus := "NO_END"
	for _, pr := range phaseRecords {
		if pr.Phase == "settle" && pr.Event == "end" {
			if !settleStartTs.IsZero() && pr.Ts.Before(settleStartTs) {
				continue
			}
			settleStatus = pr.Status
		}
	}

	// 4. Read listing.jsonl samples for the last settle phase
	f, err := os.Open(listingPath)
	if err != nil {
		return false, fmt.Errorf("failed to open %s: %w", listingPath, err)
	}
	defer f.Close()

	scSet := make(map[string]bool)
	for _, sc := range storageClasses {
		scSet[sc] = true
	}

	var samples []listingLine
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var ll listingLine
		if err := json.Unmarshal([]byte(line), &ll); err != nil {
			return false, fmt.Errorf("invalid json in %s: %w", listingPath, err)
		}
		if !settleStartTs.IsZero() && ll.TsStart.Before(settleStartTs) {
			continue
		}
		// Validate storage classes
		for sc := range ll.Classes {
			if !scSet[sc] {
				return false, fmt.Errorf("storage class %q in %s not in storage_classes %v", sc, listingPath, storageClasses)
			}
		}
		samples = append(samples, ll)
	}
	if err := scanner.Err(); err != nil {
		return false, fmt.Errorf("error reading %s: %w", listingPath, err)
	}

	// 5. Generate settle_summary.csv
	csvPath := filepath.Join(outDir, "settle_summary.csv")
	fOut, err := os.Create(csvPath)
	if err != nil {
		return false, err
	}
	defer fOut.Close()

	w := csv.NewWriter(fOut)
	header := []string{
		"run_id",
		"system",
		"n_observed",
		"list_interval_s",
		"storage_class",
		"first_lo_s",
		"first_hi_s",
		"all_lo_s",
		"all_hi_s",
		"ramp_min_s",
		"ramp_max_s",
		"rate_min_obj_s",
		"rate_max_obj_s",
		"settle_status",
	}
	if err := w.Write(header); err != nil {
		return false, err
	}

	// Iterate each storage class k >= 1
	for k := 1; k < len(storageClasses); k++ {
		sc := storageClasses[k]

		reachedK := func(s listingLine) int64 {
			var sum int64
			for j := k; j < len(storageClasses); j++ {
				sum += s.Classes[storageClasses[j]]
			}
			return sum
		}

		firstIdx := -1
		allIdx := -1

		for i, s := range samples {
			r := reachedK(s)
			if firstIdx == -1 && r > 0 {
				firstIdx = i
			}
			if allIdx == -1 && r == nObserved {
				allIdx = i
			}
		}

		var firstLoStr, firstHiStr string
		var allLoStr, allHiStr string
		var rampMinStr, rampMaxStr string
		var rateMinStr, rateMaxStr string

		var firstLo, firstHi float64
		var allLo, allHi float64

		if firstIdx != -1 {
			firstHi = samples[firstIdx].TsEnd.Sub(t0).Seconds()
			if firstIdx > 0 {
				firstLo = samples[firstIdx-1].TsStart.Sub(t0).Seconds()
			} else {
				firstLo = 0.0
			}
			firstLoStr = formatFloat3(firstLo)
			firstHiStr = formatFloat3(firstHi)
		}

		if allIdx != -1 {
			allHi = samples[allIdx].TsEnd.Sub(t0).Seconds()
			if allIdx > 0 {
				allLo = samples[allIdx-1].TsStart.Sub(t0).Seconds()
			} else {
				allLo = 0.0
			}
			allLoStr = formatFloat3(allLo)
			allHiStr = formatFloat3(allHi)
		}

		if firstIdx != -1 && allIdx != -1 {
			rampMin := math.Max(0, allLo-firstHi)
			rampMax := allHi - firstLo

			rampMinStr = formatFloat3(rampMin)
			rampMaxStr = formatFloat3(rampMax)

			if rampMax > 0 {
				rateMin := float64(nObserved) / rampMax
				rateMinStr = formatFloat3(rateMin)
			}
			if rampMin > 0 {
				rateMax := float64(nObserved) / rampMin
				rateMaxStr = formatFloat3(rateMax)
			}
		}

		row := []string{
			m.RunID,
			system,
			strconv.FormatInt(nObserved, 10),
			strconv.Itoa(listIntervalS),
			sc,
			firstLoStr,
			firstHiStr,
			allLoStr,
			allHiStr,
			rampMinStr,
			rampMaxStr,
			rateMinStr,
			rateMaxStr,
			settleStatus,
		}
		if err := w.Write(row); err != nil {
			return false, err
		}
	}

	w.Flush()
	if err := w.Error(); err != nil {
		return false, err
	}

	return false, nil
}
