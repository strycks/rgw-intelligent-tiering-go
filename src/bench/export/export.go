// SPDX-License-Identifier: LGPL-2.1-or-later

package export

import (
	"bufio"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/strycks/rgw-tiering-bench/logparse"
	"github.com/strycks/rgw-tiering-bench/phases"
	"github.com/strycks/rgw-tiering-bench/prom"
)

var (
	rename    = os.Rename
	removeAll = os.RemoveAll
)

// ExportRun processes evidence in evidenceDir and writes exported graph CSVs and SCHEMA.md to outDir.
func ExportRun(evidenceDir string, outDir string) error {
	if outDir == "" {
		outDir = filepath.Join(evidenceDir, "graphs")
	}
	outDir = filepath.Clean(outDir)

	// 1. Mandatory checks upfront: phases.jsonl, config/bench.json, manifest.json, logs/ directory
	phasesPath := filepath.Join(evidenceDir, "phases.jsonl")
	if st, err := os.Stat(phasesPath); err != nil {
		return fmt.Errorf("missing %s: %w", phasesPath, err)
	} else if st.IsDir() {
		return fmt.Errorf("failed to read %s: path is a directory", phasesPath)
	}

	cfgPath := filepath.Join(evidenceDir, "config", "bench.json")
	if st, err := os.Stat(cfgPath); err != nil {
		return fmt.Errorf("missing %s: %w", cfgPath, err)
	} else if st.IsDir() {
		return fmt.Errorf("failed to read %s: path is a directory", cfgPath)
	}

	manifestPath := filepath.Join(evidenceDir, "manifest.json")
	if st, err := os.Stat(manifestPath); err != nil {
		return fmt.Errorf("missing %s: %w", manifestPath, err)
	} else if st.IsDir() {
		return fmt.Errorf("failed to read %s: path is a directory", manifestPath)
	}

	logsDir := filepath.Join(evidenceDir, "logs")
	if st, err := os.Stat(logsDir); err != nil {
		return fmt.Errorf("missing logs directory in %s: %w", evidenceDir, err)
	} else if !st.IsDir() {
		return fmt.Errorf("%s is not a directory", logsDir)
	}

	// Read and decode config/bench.json and manifest.json using pointer/RawMessage structs
	cfgBytes, err := os.ReadFile(cfgPath)
	if err != nil {
		return fmt.Errorf("failed to read %s: %w", cfgPath, err)
	}
	var benchCfgRaw struct {
		StorageClasses     *[]string        `json:"storage_classes"`
		TargetStorageClass *string          `json:"target_storage_class"`
		ListIntervalS      *json.RawMessage `json:"list_interval_s"`
	}
	if err := json.Unmarshal(cfgBytes, &benchCfgRaw); err != nil {
		return fmt.Errorf("failed to parse %s: %w", cfgPath, err)
	}

	mBytes, err := os.ReadFile(manifestPath)
	if err != nil {
		return fmt.Errorf("failed to read %s: %w", manifestPath, err)
	}
	var manifestRaw struct {
		RunID     *string          `json:"run_id"`
		NObserved *json.RawMessage `json:"n_observed"`
		System    *string          `json:"system"`
	}
	if err := json.Unmarshal(mBytes, &manifestRaw); err != nil {
		return fmt.Errorf("failed to parse %s: %w", manifestPath, err)
	}

	var violations []string

	// Validate config/bench.json (PLAN_v1 §7.1, FIX_v1 §3.4)
	if benchCfgRaw.StorageClasses == nil {
		violations = append(violations, fmt.Sprintf("%s: field storage_classes missing", cfgPath))
	} else {
		scList := *benchCfgRaw.StorageClasses
		if len(scList) < 2 {
			violations = append(violations, fmt.Sprintf("%s: field storage_classes invalid: must have at least 2 elements", cfgPath))
		} else {
			seen := make(map[string]bool)
			hasEmpty := false
			hasDup := false
			for _, sc := range scList {
				if sc == "" {
					hasEmpty = true
				}
				if seen[sc] {
					hasDup = true
				}
				seen[sc] = true
			}
			if hasEmpty {
				violations = append(violations, fmt.Sprintf("%s: field storage_classes invalid: element must not be empty", cfgPath))
			}
			if hasDup {
				violations = append(violations, fmt.Sprintf("%s: field storage_classes invalid: duplicate element found", cfgPath))
			}
		}
	}

	if benchCfgRaw.TargetStorageClass == nil {
		violations = append(violations, fmt.Sprintf("%s: field target_storage_class missing", cfgPath))
	} else if *benchCfgRaw.TargetStorageClass == "" {
		violations = append(violations, fmt.Sprintf("%s: field target_storage_class invalid: must not be empty", cfgPath))
	} else if benchCfgRaw.StorageClasses != nil {
		found := false
		for _, sc := range *benchCfgRaw.StorageClasses {
			if sc == *benchCfgRaw.TargetStorageClass {
				found = true
				break
			}
		}
		if !found {
			violations = append(violations, fmt.Sprintf("%s: field target_storage_class invalid: not in storage_classes", cfgPath))
		}
	}

	var listIntervalSVal int
	if benchCfgRaw.ListIntervalS == nil {
		violations = append(violations, fmt.Sprintf("%s: field list_interval_s missing", cfgPath))
	} else {
		rawStr := strings.TrimSpace(string(*benchCfgRaw.ListIntervalS))
		var validInt bool
		if !strings.HasPrefix(rawStr, "\"") && !strings.ContainsAny(rawStr, ".eE") {
			v, err := strconv.ParseInt(rawStr, 10, 64)
			if err == nil && v > 0 {
				validInt = true
				listIntervalSVal = int(v)
			}
		}
		if !validInt {
			violations = append(violations, fmt.Sprintf("%s: field list_interval_s invalid: must be integer > 0", cfgPath))
		}
	}

	// Validate manifest.json
	if manifestRaw.RunID == nil {
		violations = append(violations, fmt.Sprintf("%s: field run_id missing", manifestPath))
	} else if strings.TrimSpace(*manifestRaw.RunID) == "" {
		violations = append(violations, fmt.Sprintf("%s: field run_id invalid: must not be empty", manifestPath))
	}

	if manifestRaw.NObserved == nil {
		violations = append(violations, fmt.Sprintf("%s: field n_observed missing", manifestPath))
	} else {
		rawStr := strings.TrimSpace(string(*manifestRaw.NObserved))
		var validInt bool
		if !strings.HasPrefix(rawStr, "\"") && !strings.ContainsAny(rawStr, ".eE") {
			v, err := strconv.ParseInt(rawStr, 10, 64)
			if err == nil && v > 0 {
				validInt = true
			}
		}
		if !validInt {
			violations = append(violations, fmt.Sprintf("%s: field n_observed invalid: must be integer > 0", manifestPath))
		}
	}

	if len(violations) > 0 {
		msg := strings.Join(violations, "\n")
		fmt.Fprintf(os.Stderr, "%s\n", msg)
		return errors.New(msg)
	}

	benchCfg := struct {
		StorageClasses     []string
		TargetStorageClass string
		ListIntervalS      int
	}{
		StorageClasses:     *benchCfgRaw.StorageClasses,
		TargetStorageClass: *benchCfgRaw.TargetStorageClass,
		ListIntervalS:      listIntervalSVal,
	}

	// 2. Read phases.jsonl and find last start of phase \"put\"
	phaseRecords, err := readPhaseRecords(phasesPath)
	if err != nil {
		return err
	}

	var putStart time.Time
	for _, pr := range phaseRecords {
		if pr.Phase == "put" && pr.Event == "start" {
			putStart = pr.Ts
		}
	}
	if putStart.IsZero() {
		return fmt.Errorf("missing start event for phase 'put' in %s", phasesPath)
	}

	calcTs := func(t time.Time) (string, string) {
		tsStr := t.UTC().Format(time.RFC3339Nano)
		tSec := t.Sub(putStart).Seconds()
		return tsStr, fmt.Sprintf("%.3f", tSec)
	}

	// Prepare atomic temporary directory next to outDir: <out>.tmp-<pid>
	parentDir := filepath.Dir(outDir)
	baseName := filepath.Base(outDir)
	if err := os.MkdirAll(parentDir, 0o755); err != nil {
		return fmt.Errorf("failed to create directory %s: %w", parentDir, err)
	}

	pid := os.Getpid()
	tmpDir := filepath.Join(parentDir, fmt.Sprintf("%s.tmp-%d", baseName, pid))
	if rmErr := removeAll(tmpDir); rmErr != nil && !errors.Is(rmErr, fs.ErrNotExist) {
		return fmt.Errorf("failed to clear tmp directory %s: %w", tmpDir, rmErr)
	}
	if err := os.Mkdir(tmpDir, 0o755); err != nil {
		return fmt.Errorf("failed to create temp directory %s: %w", tmpDir, err)
	}

	cleanTmp := func(origErr error) error {
		if rmErr := removeAll(tmpDir); rmErr != nil && !errors.Is(rmErr, fs.ErrNotExist) {
			return errors.Join(origErr, fmt.Errorf("failed to remove tmp directory %s: %w", tmpDir, rmErr))
		}
		return origErr
	}

	// 3. Export phases.csv into tmpDir
	if err := exportPhases(tmpDir, phaseRecords, calcTs); err != nil {
		return cleanTmp(fmt.Errorf("failed to export phases.csv: %w", err))
	}

	// 4. Export listing.csv into tmpDir
	missingWarpPut, missingSettle, missingResettle, err := exportListing(evidenceDir, tmpDir, benchCfg.StorageClasses, calcTs)
	if err != nil {
		return cleanTmp(fmt.Errorf("failed to export listing.csv: %w", err))
	}

	// 5. Export prom/<query_id>.csv and prom/_status.csv into tmpDir
	missingProm, missingPromStatus, err := exportProm(evidenceDir, tmpDir, calcTs)
	if err != nil {
		return cleanTmp(fmt.Errorf("failed to export prometheus metrics: %w", err))
	}

	// 6. Export components/<component>__<host>__<event>.csv and unparsable.csv into tmpDir
	if err := exportComponents(evidenceDir, tmpDir, calcTs); err != nil {
		return cleanTmp(fmt.Errorf("failed to export component logs: %w", err))
	}

	// 6b. Export settle_summary.csv into tmpDir (PLAN_v1 §7.1)
	if _, err := ExportSettleSummary(evidenceDir, tmpDir, phaseRecords, benchCfg.StorageClasses, benchCfg.ListIntervalS); err != nil {
		return cleanTmp(fmt.Errorf("failed to export settle_summary.csv: %w", err))
	}

	// 7. Generate SCHEMA.md into tmpDir
	if err := generateSchemaMD(tmpDir, missingWarpPut, missingSettle, missingResettle, missingProm, missingPromStatus); err != nil {
		return cleanTmp(fmt.Errorf("failed to write SCHEMA.md: %w", err))
	}

	// Directory swap per FIX_v3 §2.5
	oldDir := filepath.Join(parentDir, fmt.Sprintf("%s.old-%d", baseName, pid))
	hasOldOut := false
	if _, err := os.Lstat(outDir); err == nil {
		hasOldOut = true
	} else if !errors.Is(err, fs.ErrNotExist) {
		return cleanTmp(fmt.Errorf("failed to stat %s: %w", outDir, err))
	}

	// 2. If <out> exists: rename <out> → <out>.old-<pid>. On error → remove the temp directory, exit 1.
	if hasOldOut {
		if err := rename(outDir, oldDir); err != nil {
			return cleanTmp(fmt.Errorf("failed to rename %s to %s: %w", outDir, oldDir, err))
		}
	}

	// 3. Rename <out>.tmp-<pid> → <out>. Commit point.
	// On error → rename <out>.old-<pid> back to <out>; if the restore fails, keep both <out>.old-<pid> and the temp directory, return a joined error naming both paths; exit 1.
	if err := rename(tmpDir, outDir); err != nil {
		publishErr := fmt.Errorf("failed to publish %s: %w", outDir, err)
		if hasOldOut {
			if rollErr := rename(oldDir, outDir); rollErr != nil {
				return errors.Join(publishErr, fmt.Errorf("failed to restore backup %s to %s (tmp left at %s): %w", oldDir, outDir, tmpDir, rollErr))
			}
		}
		return cleanTmp(publishErr)
	}

	// 4. After commit: RemoveAll(<out>.old-<pid>); error → warn per §2.0, exit 0.
	if hasOldOut {
		if rmErr := removeAll(oldDir); rmErr != nil && !errors.Is(rmErr, fs.ErrNotExist) {
			fmt.Fprintf(os.Stderr, "warning: failed to remove %s: %v\n", oldDir, rmErr)
		}
	}

	return nil
}

func readPhaseRecords(path string) ([]phases.PhaseRecord, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 64*1024), 16*1024*1024)

	var records []phases.PhaseRecord
	lineNum := 0
	for scanner.Scan() {
		lineNum++
		line := scanner.Bytes()
		if len(strings.TrimSpace(string(line))) == 0 {
			continue
		}
		var rec phases.PhaseRecord
		if err := json.Unmarshal(line, &rec); err != nil {
			return nil, fmt.Errorf("corrupt line in %s:%d: %w", path, lineNum, err)
		}
		records = append(records, rec)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("error reading %s: %w", path, err)
	}
	return records, nil
}

func exportPhases(outDir string, records []phases.PhaseRecord, calcTs func(time.Time) (string, string)) error {
	filePath := filepath.Join(outDir, "phases.csv")
	f, err := os.Create(filePath)
	if err != nil {
		return err
	}
	defer f.Close()

	w := csv.NewWriter(f)
	if err := w.Write([]string{"ts", "t_s", "phase", "event", "status", "name"}); err != nil {
		return err
	}
	for _, r := range records {
		tsStr, tSecStr := calcTs(r.Ts)
		if err := w.Write([]string{tsStr, tSecStr, r.Phase, r.Event, r.Status, r.Name}); err != nil {
			return err
		}
	}
	w.Flush()
	return w.Error()
}

type listingEntry struct {
	TsStart time.Time        `json:"ts_start"`
	TsEnd   time.Time        `json:"ts_end"`
	Total   int64            `json:"total"`
	Classes map[string]int64 `json:"classes"`
}

func exportListing(evidenceDir, outDir string, configuredClasses []string, calcTs func(time.Time) (string, string)) (missingWarpPut, missingSettle, missingResettle bool, err error) {
	outPath := filepath.Join(outDir, "listing.csv")
	fOut, err := os.Create(outPath)
	if err != nil {
		return false, false, false, err
	}
	defer fOut.Close()

	w := csv.NewWriter(fOut)
	if err := w.Write([]string{"ts_start", "ts_end", "t_s", "phase", "storage_class", "count"}); err != nil {
		return false, false, false, err
	}

	writeSample := func(ph string, le listingEntry) error {
		tsStartStr, tSecStr := calcTs(le.TsStart)
		tsEndStr := le.TsEnd.UTC().Format(time.RFC3339Nano)

		classSet := make(map[string]bool)
		for _, sc := range configuredClasses {
			classSet[sc] = true
		}
		for sc := range le.Classes {
			classSet[sc] = true
		}
		var sortedClasses []string
		for sc := range classSet {
			sortedClasses = append(sortedClasses, sc)
		}
		sort.Strings(sortedClasses)

		for _, sc := range sortedClasses {
			count := le.Classes[sc]
			if err := w.Write([]string{
				tsStartStr,
				tsEndStr,
				tSecStr,
				ph,
				sc,
				strconv.FormatInt(count, 10),
			}); err != nil {
				return err
			}
		}
		return nil
	}

	// 1. warp/put/listing.json (phase \"put\")
	putListingPath := filepath.Join(evidenceDir, "warp", "put", "listing.json")
	if stPut, errPut := os.Stat(putListingPath); errPut != nil {
		if errors.Is(errPut, fs.ErrNotExist) {
			missingWarpPut = true
		} else {
			return false, false, false, fmt.Errorf("failed to stat %s: %w", putListingPath, errPut)
		}
	} else if stPut.IsDir() {
		return false, false, false, fmt.Errorf("failed to read %s: path is a directory", putListingPath)
	} else {
		putBytes, err := os.ReadFile(putListingPath)
		if err != nil {
			return false, false, false, fmt.Errorf("failed to read %s: %w", putListingPath, err)
		}
		var le listingEntry
		if err := json.Unmarshal(putBytes, &le); err != nil {
			return false, false, false, fmt.Errorf("corrupt json in %s: %w", putListingPath, err)
		}
		if err := writeSample("put", le); err != nil {
			return false, false, false, err
		}
	}

	// 2. wait/settle/listing.jsonl (phase \"settle\")
	settlePath := filepath.Join(evidenceDir, "wait", "settle", "listing.jsonl")
	if stSettle, errSettle := os.Stat(settlePath); errSettle != nil {
		if errors.Is(errSettle, fs.ErrNotExist) {
			missingSettle = true
		} else {
			return false, false, false, fmt.Errorf("failed to stat %s: %w", settlePath, errSettle)
		}
	} else if stSettle.IsDir() {
		return false, false, false, fmt.Errorf("failed to read %s: path is a directory", settlePath)
	} else {
		fSettle, err := os.Open(settlePath)
		if err != nil {
			return false, false, false, fmt.Errorf("failed to open %s: %w", settlePath, err)
		}
		defer fSettle.Close()
		scanner := bufio.NewScanner(fSettle)
		scanner.Buffer(make([]byte, 64*1024), 16*1024*1024)
		lineNum := 0
		for scanner.Scan() {
			lineNum++
			line := scanner.Bytes()
			if len(strings.TrimSpace(string(line))) == 0 {
				continue
			}
			var le listingEntry
			if err := json.Unmarshal(line, &le); err != nil {
				return false, false, false, fmt.Errorf("corrupt line in %s:%d: %w", settlePath, lineNum, err)
			}
			if err := writeSample("settle", le); err != nil {
				return false, false, false, err
			}
		}
		if err := scanner.Err(); err != nil {
			return false, false, false, fmt.Errorf("error reading %s: %w", settlePath, err)
		}
	}

	// 3. wait/resettle/listing.jsonl (phase \"resettle\")
	resettlePath := filepath.Join(evidenceDir, "wait", "resettle", "listing.jsonl")
	if stResettle, errResettle := os.Stat(resettlePath); errResettle != nil {
		if errors.Is(errResettle, fs.ErrNotExist) {
			missingResettle = true
		} else {
			return false, false, false, fmt.Errorf("failed to stat %s: %w", resettlePath, errResettle)
		}
	} else if stResettle.IsDir() {
		return false, false, false, fmt.Errorf("failed to read %s: path is a directory", resettlePath)
	} else {
		fResettle, err := os.Open(resettlePath)
		if err != nil {
			return false, false, false, fmt.Errorf("failed to open %s: %w", resettlePath, err)
		}
		defer fResettle.Close()
		scanner := bufio.NewScanner(fResettle)
		scanner.Buffer(make([]byte, 64*1024), 16*1024*1024)
		lineNum := 0
		for scanner.Scan() {
			lineNum++
			line := scanner.Bytes()
			if len(strings.TrimSpace(string(line))) == 0 {
				continue
			}
			var le listingEntry
			if err := json.Unmarshal(line, &le); err != nil {
				return false, false, false, fmt.Errorf("corrupt line in %s:%d: %w", resettlePath, lineNum, err)
			}
			if err := writeSample("resettle", le); err != nil {
				return false, false, false, err
			}
		}
		if err := scanner.Err(); err != nil {
			return false, false, false, fmt.Errorf("error reading %s: %w", resettlePath, err)
		}
	}

	w.Flush()
	return missingWarpPut, missingSettle, missingResettle, w.Error()
}

func exportProm(evidenceDir, outDir string, calcTs func(time.Time) (string, string)) (missingProm, missingPromStatus bool, err error) {
	promInDir := filepath.Join(evidenceDir, "prometheus")
	if st, err := os.Stat(promInDir); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return true, false, nil
		}
		return false, false, fmt.Errorf("failed to stat %s: %w", promInDir, err)
	} else if !st.IsDir() {
		return false, false, fmt.Errorf("%s is not a directory", promInDir)
	}

	promOutDir := filepath.Join(outDir, "prom")
	if err := os.MkdirAll(promOutDir, 0o755); err != nil {
		return false, false, err
	}

	// Export prom/_status.csv if status.json exists
	statusFile := filepath.Join(promInDir, "status.json")
	if stStatus, errStatus := os.Stat(statusFile); errStatus != nil {
		if errors.Is(errStatus, fs.ErrNotExist) {
			missingPromStatus = true
		} else {
			return false, false, fmt.Errorf("failed to stat %s: %w", statusFile, errStatus)
		}
	} else if stStatus.IsDir() {
		return false, false, fmt.Errorf("failed to read %s: path is a directory", statusFile)
	} else {
		sData, err := os.ReadFile(statusFile)
		if err != nil {
			return false, false, fmt.Errorf("failed to read %s: %w", statusFile, err)
		}
		var statuses []struct {
			ID     string `json:"id"`
			Status string `json:"status"`
			Reason string `json:"reason"`
		}
		if err := json.Unmarshal(sData, &statuses); err != nil {
			return false, false, fmt.Errorf("corrupt json in %s: %w", statusFile, err)
		}
		sort.Slice(statuses, func(i, j int) bool {
			return statuses[i].ID < statuses[j].ID
		})

		fStatus, err := os.Create(filepath.Join(promOutDir, "_status.csv"))
		if err != nil {
			return false, false, err
		}
		defer fStatus.Close()
		wStatus := csv.NewWriter(fStatus)
		if err := wStatus.Write([]string{"query_id", "status", "reason"}); err != nil {
			return false, false, err
		}
		for _, s := range statuses {
			if err := wStatus.Write([]string{s.ID, s.Status, s.Reason}); err != nil {
				return false, false, err
			}
		}
		wStatus.Flush()
		if err := wStatus.Error(); err != nil {
			return false, false, err
		}
	}

	queries, err := prom.LoadQueries()
	if err != nil {
		return false, false, fmt.Errorf("failed to load embedded queries: %w", err)
	}
	sort.Slice(queries, func(i, j int) bool {
		return queries[i].ID < queries[j].ID
	})

	for _, q := range queries {
		m := filepath.Join(promInDir, q.ID+".json")
		stM, err := os.Stat(m)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			return false, false, fmt.Errorf("failed to stat %s: %w", m, err)
		}
		if stM.IsDir() {
			return false, false, fmt.Errorf("failed to read %s: path is a directory", m)
		}

		queryID := q.ID
		data, err := os.ReadFile(m)
		if err != nil {
			return false, false, fmt.Errorf("failed to read %s: %w", m, err)
		}

		type promMatrixResp struct {
			Status string `json:"status"`
			Data   struct {
				ResultType string `json:"resultType"`
				Result     []struct {
					Metric map[string]string `json:"metric"`
					Values [][]any           `json:"values"`
				} `json:"result"`
			} `json:"data"`
			Reason string `json:"reason"`
		}

		var resp promMatrixResp
		if err := json.Unmarshal(data, &resp); err != nil {
			return false, false, fmt.Errorf("corrupt prometheus json in %s: %w", m, err)
		}
		if resp.Status == "SKIPPED" {
			continue
		}

		type promRow struct {
			t       time.Time
			tsStr   string
			tSecStr string
			series  string
			value   string
		}

		var rows []promRow
		for _, res := range resp.Data.Result {
			var labelPairs []string
			for k, v := range res.Metric {
				if k == "__name__" {
					continue
				}
				labelPairs = append(labelPairs, fmt.Sprintf("%s=%s", k, v))
			}
			sort.Strings(labelPairs)
			series := strings.Join(labelPairs, ",")

			for _, vPair := range res.Values {
				if len(vPair) < 2 {
					continue
				}
				epochFloat, ok := vPair[0].(float64)
				if !ok {
					continue
				}
				valStr, ok := vPair[1].(string)
				if !ok {
					continue
				}
				t := parseEpochFloat(epochFloat)
				tsStr, tSecStr := calcTs(t)
				rows = append(rows, promRow{
					t:       t,
					tsStr:   tsStr,
					tSecStr: tSecStr,
					series:  series,
					value:   valStr,
				})
			}
		}

		sort.Slice(rows, func(i, j int) bool {
			if !rows[i].t.Equal(rows[j].t) {
				return rows[i].t.Before(rows[j].t)
			}
			return rows[i].series < rows[j].series
		})

		csvPath := filepath.Join(promOutDir, fmt.Sprintf("%s.csv", queryID))
		fOut, err := os.Create(csvPath)
		if err != nil {
			return false, false, err
		}

		w := csv.NewWriter(fOut)
		if err := w.Write([]string{"ts", "t_s", "series", "value"}); err != nil {
			fOut.Close()
			return false, false, err
		}
		for _, row := range rows {
			if err := w.Write([]string{row.tsStr, row.tSecStr, row.series, row.value}); err != nil {
				fOut.Close()
				return false, false, err
			}
		}
		w.Flush()
		if err := w.Error(); err != nil {
			fOut.Close()
			return false, false, err
		}
		fOut.Close()
	}

	return false, missingPromStatus, nil
}

func exportComponents(evidenceDir, outDir string, calcTs func(time.Time) (string, string)) error {
	logsDir := filepath.Join(evidenceDir, "logs")
	compOutDir := filepath.Join(outDir, "components")

	type compEventKey struct {
		component string
		host      string
		event     string
	}

	type compRecord struct {
		ts      time.Time
		payload map[string]string
	}

	eventGroups := make(map[compEventKey][]compRecord)
	allKeysPerGroup := make(map[compEventKey]map[string]bool)

	type unparsableEntry struct {
		file   string
		lineNo int
	}
	var allUnparsable []unparsableEntry

	var logFiles []string
	err := filepath.Walk(logsDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if !info.IsDir() && strings.HasSuffix(path, ".stdout.log") {
			logFiles = append(logFiles, path)
		}
		return nil
	})
	if err != nil {
		return err
	}
	sort.Strings(logFiles) // Sort for determinism

	for _, path := range logFiles {
		relPath, _ := filepath.Rel(evidenceDir, path)
		host := filepath.Base(filepath.Dir(path))
		fileName := filepath.Base(path)
		comp := "agent"
		if strings.Contains(fileName, "ingress") {
			comp = "ingress"
		} else if strings.Contains(fileName, "transitiond") {
			comp = "transitiond"
		}

		f, err := os.Open(path)
		if err != nil {
			return err
		}

		res, err := logparse.ParseReader(f, comp)
		f.Close()
		if err != nil {
			return fmt.Errorf("error reading %s: %w", path, err)
		}

		for _, up := range res.Unparsable {
			allUnparsable = append(allUnparsable, unparsableEntry{
				file:   relPath,
				lineNo: up.LineNum,
			})
		}

		for _, entry := range res.Entries {
			key := compEventKey{
				component: comp,
				host:      host,
				event:     entry.Event,
			}
			flattened := make(map[string]string)
			flattenMap("", entry.Payload, flattened)

			eventGroups[key] = append(eventGroups[key], compRecord{
				ts:      entry.Timestamp,
				payload: flattened,
			})

			if allKeysPerGroup[key] == nil {
				allKeysPerGroup[key] = make(map[string]bool)
			}
			for k := range flattened {
				allKeysPerGroup[key][k] = true
			}
		}
	}

	// Write unparsable.csv
	sort.Slice(allUnparsable, func(i, j int) bool {
		if allUnparsable[i].file == allUnparsable[j].file {
			return allUnparsable[i].lineNo < allUnparsable[j].lineNo
		}
		return allUnparsable[i].file < allUnparsable[j].file
	})
	fUnp, err := os.Create(filepath.Join(outDir, "unparsable.csv"))
	if err != nil {
		return err
	}
	wUnp := csv.NewWriter(fUnp)
	if err := wUnp.Write([]string{"file", "line_no"}); err != nil {
		fUnp.Close()
		return err
	}
	for _, up := range allUnparsable {
		if err := wUnp.Write([]string{up.file, strconv.Itoa(up.lineNo)}); err != nil {
			fUnp.Close()
			return err
		}
	}
	wUnp.Flush()
	if err := wUnp.Error(); err != nil {
		fUnp.Close()
		return err
	}
	fUnp.Close()

	// Write components/*.csv
	var sortedKeys []compEventKey
	for k := range eventGroups {
		sortedKeys = append(sortedKeys, k)
	}
	if len(sortedKeys) > 0 {
		if err := os.MkdirAll(compOutDir, 0o755); err != nil {
			return err
		}
	}
	sort.Slice(sortedKeys, func(i, j int) bool {
		if sortedKeys[i].component != sortedKeys[j].component {
			return sortedKeys[i].component < sortedKeys[j].component
		}
		if sortedKeys[i].host != sortedKeys[j].host {
			return sortedKeys[i].host < sortedKeys[j].host
		}
		return sortedKeys[i].event < sortedKeys[j].event
	})

	for _, key := range sortedKeys {
		records := eventGroups[key]
		var colNames []string
		for col := range allKeysPerGroup[key] {
			colNames = append(colNames, col)
		}
		sort.Strings(colNames)

		csvFileName := fmt.Sprintf("%s__%s__%s.csv", key.component, key.host, key.event)
		fOut, err := os.Create(filepath.Join(compOutDir, csvFileName))
		if err != nil {
			return err
		}

		w := csv.NewWriter(fOut)
		header := append([]string{"ts", "t_s"}, colNames...)
		if err := w.Write(header); err != nil {
			fOut.Close()
			return err
		}

		sort.Slice(records, func(i, j int) bool {
			return records[i].ts.Before(records[j].ts)
		})

		for _, rec := range records {
			tsStr, tSecStr := calcTs(rec.ts)
			row := []string{tsStr, tSecStr}
			for _, col := range colNames {
				row = append(row, rec.payload[col])
			}
			if err := w.Write(row); err != nil {
				fOut.Close()
				return err
			}
		}
		w.Flush()
		if err := w.Error(); err != nil {
			fOut.Close()
			return err
		}
		fOut.Close()
	}

	return nil
}

func flattenMap(prefix string, m map[string]any, dest map[string]string) {
	for k, v := range m {
		fullKey := k
		if prefix != "" {
			fullKey = prefix + "." + k
		}
		switch val := v.(type) {
		case map[string]any:
			flattenMap(fullKey, val, dest)
		case []any:
			arrBytes, err := json.Marshal(val)
			if err != nil {
				dest[fullKey] = ""
			} else {
				dest[fullKey] = string(arrBytes)
			}
		case nil:
			dest[fullKey] = ""
		case string:
			dest[fullKey] = val
		case float64:
			if val == float64(int64(val)) {
				dest[fullKey] = strconv.FormatInt(int64(val), 10)
			} else {
				dest[fullKey] = strconv.FormatFloat(val, 'f', -1, 64)
			}
		case bool:
			dest[fullKey] = strconv.FormatBool(val)
		default:
			dest[fullKey] = fmt.Sprintf("%v", val)
		}
	}
}

func generateSchemaMD(outDir string, missingWarpPut, missingSettle, missingResettle, missingProm, missingPromStatus bool) error {
	var sb strings.Builder
	sb.WriteString(`# Export Data Schema (rgw-tiering-bench export)

This document describes all CSV files exported under ` + "`graphs/`" + ` according to FIX_v1 §4.9.

| File | Columns | Source |
|---|---|---|
| ` + "`phases.csv`" + ` | ` + "`ts,t_s,phase,event,status,name`" + ` | ` + "`phases.jsonl`" + ` |
| ` + "`listing.csv`" + ` | ` + "`ts_start,ts_end,t_s,phase,storage_class,count`" + ` | ` + "`warp/put/listing.json`, `wait/*/listing.jsonl`" + ` |
| ` + "`prom/<query_id>.csv`" + ` | ` + "`ts,t_s,series,value`" + ` | ` + "`prometheus/<query_id>.json`" + ` |
| ` + "`prom/_status.csv`" + ` | ` + "`query_id,status,reason`" + ` | ` + "`prometheus/status.json`" + ` |
| ` + "`components/<component>__<host>__<event>.csv`" + ` | ` + "`ts,t_s,<flattened_keys...>`" + ` | ` + "`logs/*/*.stdout.log`" + ` |
| ` + "`settle_summary.csv`" + ` | ` + "`run_id,system,n_observed,list_interval_s,storage_class,first_lo_s,first_hi_s,all_lo_s,all_hi_s,ramp_min_s,ramp_max_s,rate_min_obj_s,rate_max_obj_s,settle_status`" + ` | ` + "`wait/settle/listing.jsonl`, `manifest.json`, `config/bench.json`, `phases.jsonl`" + ` |
| ` + "`unparsable.csv`" + ` | ` + "`file,line_no`" + ` | Unparsable lines from stdout logs |
| ` + "`SCHEMA.md`" + ` | Self-describing schema documentation | Auto-generated |
` + `
### settle_summary.csv Definitions (PLAN_v1 §7.1)
- ` + "`t0`" + `: ts of the last end event of the put phase with status OK (all times are in seconds from t0, 3 decimal places, rounded half-away-from-zero).
- ` + "`reached_k(s)`" + `: for class C with index k ≥ 1 in storage_classes, reached_k(s) = Σ count(s, c) over all c with index ≥ k.
- ` + "`first`" + `: the first sample with reached_k > 0.
- ` + "`all`" + `: the first sample with reached_k = n_observed.
- With event sample s_i: ` + "`hi = ts_end(s_i) - t0`" + `; ` + "`lo = ts_start(s_{i-1}) - t0`" + ` if i > 1, otherwise ` + "`lo = 0`" + `.
- ` + "`ramp_min = max(0, all_lo - first_hi)`" + `, ` + "`ramp_max = all_hi - first_lo`" + `.
- ` + "`rate_min = n_observed / ramp_max`" + `; ` + "`rate_max = n_observed / ramp_min`" + ` (left empty if ramp_min = 0). Unit objects/s, 3 decimal places.
- ` + "`settle_status`" + `: status of the last end event of the settle phase (SETTLED, TIMEOUT, ..., or NO_END).
`)

	if missingWarpPut {
		sb.WriteString("\nMISSING: warp/put/listing.json\n")
	}
	if missingSettle {
		sb.WriteString("\nMISSING: wait/settle/listing.jsonl\n")
	}
	if missingResettle {
		sb.WriteString("\nMISSING: wait/resettle/listing.jsonl\n")
	}
	if missingProm {
		sb.WriteString("\nMISSING: prometheus/\n")
	} else if missingPromStatus {
		sb.WriteString("\nMISSING: prometheus/status.json\n")
	}

	return os.WriteFile(filepath.Join(outDir, "SCHEMA.md"), []byte(sb.String()), 0o644)
}

func parseEpochFloat(epochFloat float64) time.Time {
	s := strconv.FormatFloat(epochFloat, 'f', 6, 64)
	s = strings.TrimRight(s, "0")
	if strings.HasSuffix(s, ".") {
		s = s[:len(s)-1]
	}
	parts := strings.Split(s, ".")
	sec, _ := strconv.ParseInt(parts[0], 10, 64)
	var nsec int64
	if len(parts) > 1 {
		frac := parts[1]
		if len(frac) > 9 {
			frac = frac[:9]
		} else {
			frac = frac + strings.Repeat("0", 9-len(frac))
		}
		nsec, _ = strconv.ParseInt(frac, 10, 64)
	}
	return time.Unix(sec, nsec).UTC()
}
