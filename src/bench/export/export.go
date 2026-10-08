package export

import (
	"bufio"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/strycks/rgw-tiering-bench/config"
	"github.com/strycks/rgw-tiering-bench/logparse"
	"github.com/strycks/rgw-tiering-bench/phases"
)

// ExportRun processes evidence in evidenceDir and writes exported graph CSVs and SCHEMA.md to outDir.
func ExportRun(evidenceDir string, outDir string) error {
	if outDir == "" {
		outDir = filepath.Join(evidenceDir, "graphs")
	}
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return fmt.Errorf("failed to create output directory %s: %w", outDir, err)
	}

	// 1. Mandatory checks upfront: phases.jsonl, config/bench.json, logs/ directory
	phasesPath := filepath.Join(evidenceDir, "phases.jsonl")
	if _, err := os.Stat(phasesPath); err != nil {
		return fmt.Errorf("missing %s: %w", phasesPath, err)
	}

	cfgPath := filepath.Join(evidenceDir, "config", "bench.json")
	if _, err := os.Stat(cfgPath); err != nil {
		altCfg := filepath.Join(evidenceDir, "bench.json")
		if _, errAlt := os.Stat(altCfg); errAlt == nil {
			cfgPath = altCfg
		} else {
			return fmt.Errorf("missing config/bench.json in %s", evidenceDir)
		}
	}

	logsDir := filepath.Join(evidenceDir, "logs")
	if st, err := os.Stat(logsDir); err != nil || !st.IsDir() {
		return fmt.Errorf("missing logs directory in %s", evidenceDir)
	}

	// Load bench config to read storage_classes
	cfgBytes, err := os.ReadFile(cfgPath)
	if err != nil {
		return fmt.Errorf("failed to read %s: %w", cfgPath, err)
	}
	var benchCfg config.Config
	if err := json.Unmarshal(cfgBytes, &benchCfg); err != nil {
		return fmt.Errorf("failed to parse %s: %w", cfgPath, err)
	}

	// 2. Read phases.jsonl and find last start of phase "put"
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

	// 3. Export phases.csv
	if err := exportPhases(outDir, phaseRecords, calcTs); err != nil {
		return fmt.Errorf("failed to export phases.csv: %w", err)
	}

	// 4. Export listing.csv
	missingResettle, err := exportListing(evidenceDir, outDir, benchCfg.StorageClasses, calcTs)
	if err != nil {
		return fmt.Errorf("failed to export listing.csv: %w", err)
	}

	// 5. Export prom/<query_id>.csv and prom/_status.csv
	missingProm, err := exportProm(evidenceDir, outDir, calcTs)
	if err != nil {
		return fmt.Errorf("failed to export prometheus metrics: %w", err)
	}

	// 6. Export components/<component>__<host>__<event>.csv and unparsable.csv
	if err := exportComponents(evidenceDir, outDir, calcTs); err != nil {
		return fmt.Errorf("failed to export component logs: %w", err)
	}

	// 7. Generate SCHEMA.md
	if err := generateSchemaMD(outDir, missingResettle, missingProm); err != nil {
		return fmt.Errorf("failed to write SCHEMA.md: %w", err)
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

func exportListing(evidenceDir, outDir string, configuredClasses []string, calcTs func(time.Time) (string, string)) (missingResettle bool, err error) {
	outPath := filepath.Join(outDir, "listing.csv")
	fOut, err := os.Create(outPath)
	if err != nil {
		return false, err
	}
	defer fOut.Close()

	w := csv.NewWriter(fOut)
	if err := w.Write([]string{"ts_start", "ts_end", "t_s", "phase", "storage_class", "count"}); err != nil {
		return false, err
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

	// 1. warp/put/listing.json (phase "put")
	putListingPath := filepath.Join(evidenceDir, "warp", "put", "listing.json")
	if putBytes, err := os.ReadFile(putListingPath); err == nil {
		var le listingEntry
		if err := json.Unmarshal(putBytes, &le); err != nil {
			return false, fmt.Errorf("corrupt json in %s: %w", putListingPath, err)
		}
		if err := writeSample("put", le); err != nil {
			return false, err
		}
	}

	// 2. wait/settle/listing.jsonl (phase "settle")
	settlePath := filepath.Join(evidenceDir, "wait", "settle", "listing.jsonl")
	if fSettle, err := os.Open(settlePath); err == nil {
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
				return false, fmt.Errorf("corrupt line in %s:%d: %w", settlePath, lineNum, err)
			}
			if err := writeSample("settle", le); err != nil {
				return false, err
			}
		}
		if err := scanner.Err(); err != nil {
			return false, fmt.Errorf("error reading %s: %w", settlePath, err)
		}
	}

	// 3. wait/resettle/listing.jsonl (phase "resettle")
	resettlePath := filepath.Join(evidenceDir, "wait", "resettle", "listing.jsonl")
	if fResettle, err := os.Open(resettlePath); err == nil {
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
				return false, fmt.Errorf("corrupt line in %s:%d: %w", resettlePath, lineNum, err)
			}
			if err := writeSample("resettle", le); err != nil {
				return false, err
			}
		}
		if err := scanner.Err(); err != nil {
			return false, fmt.Errorf("error reading %s: %w", resettlePath, err)
		}
	} else {
		missingResettle = true
	}

	w.Flush()
	return missingResettle, w.Error()
}

func exportProm(evidenceDir, outDir string, calcTs func(time.Time) (string, string)) (missingProm bool, err error) {
	promInDir := filepath.Join(evidenceDir, "prometheus")
	if st, err := os.Stat(promInDir); err != nil || !st.IsDir() {
		return true, nil
	}

	promOutDir := filepath.Join(outDir, "prom")
	if err := os.MkdirAll(promOutDir, 0o755); err != nil {
		return false, err
	}

	// Export prom/_status.csv if status.json exists
	statusFile := filepath.Join(promInDir, "status.json")
	if sData, err := os.ReadFile(statusFile); err == nil {
		var statuses []struct {
			ID     string `json:"id"`
			Status string `json:"status"`
			Reason string `json:"reason"`
		}
		if err := json.Unmarshal(sData, &statuses); err != nil {
			return false, fmt.Errorf("corrupt json in %s: %w", statusFile, err)
		}
		sort.Slice(statuses, func(i, j int) bool {
			return statuses[i].ID < statuses[j].ID
		})

		fStatus, err := os.Create(filepath.Join(promOutDir, "_status.csv"))
		if err != nil {
			return false, err
		}
		defer fStatus.Close()
		wStatus := csv.NewWriter(fStatus)
		if err := wStatus.Write([]string{"query_id", "status", "reason"}); err != nil {
			return false, err
		}
		for _, s := range statuses {
			if err := wStatus.Write([]string{s.ID, s.Status, s.Reason}); err != nil {
				return false, err
			}
		}
		wStatus.Flush()
		if err := wStatus.Error(); err != nil {
			return false, err
		}
	}

	matches, _ := filepath.Glob(filepath.Join(promInDir, "*.json"))
	sort.Strings(matches) // Sort for determinism

	for _, m := range matches {
		base := filepath.Base(m)
		if base == "availability.json" || base == "status.json" {
			continue
		}
		queryID := strings.TrimSuffix(base, ".json")
		data, err := os.ReadFile(m)
		if err != nil {
			return false, err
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
			return false, fmt.Errorf("corrupt prometheus json in %s: %w", m, err)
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
				valStr := fmt.Sprintf("%v", vPair[1])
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
			if rows[i].t.Equal(rows[j].t) {
				return rows[i].series < rows[j].series
			}
			return rows[i].t.Before(rows[j].t)
		})

		fOut, err := os.Create(filepath.Join(promOutDir, queryID+".csv"))
		if err != nil {
			return false, err
		}
		w := csv.NewWriter(fOut)
		if err := w.Write([]string{"ts", "t_s", "series", "value"}); err != nil {
			fOut.Close()
			return false, err
		}
		for _, r := range rows {
			if err := w.Write([]string{r.tsStr, r.tSecStr, r.series, r.value}); err != nil {
				fOut.Close()
				return false, err
			}
		}
		w.Flush()
		if err := w.Error(); err != nil {
			fOut.Close()
			return false, err
		}
		fOut.Close()
	}

	return false, nil
}

func exportComponents(evidenceDir, outDir string, calcTs func(time.Time) (string, string)) error {
	logsDir := filepath.Join(evidenceDir, "logs")
	compOutDir := filepath.Join(outDir, "components")
	if err := os.MkdirAll(compOutDir, 0o755); err != nil {
		return err
	}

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
			arrBytes, _ := json.Marshal(val)
			dest[fullKey] = string(arrBytes)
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

func generateSchemaMD(outDir string, missingResettle bool, missingProm bool) error {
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
| ` + "`unparsable.csv`" + ` | ` + "`file,line_no`" + ` | Unparsable lines from stdout logs |
| ` + "`SCHEMA.md`" + ` | Self-describing schema documentation | Auto-generated |
`)

	if missingResettle {
		sb.WriteString("\nMISSING: wait/resettle/listing.jsonl\n")
	}
	if missingProm {
		sb.WriteString("\nMISSING: prometheus/\n")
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
