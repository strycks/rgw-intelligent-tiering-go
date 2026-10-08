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

	"github.com/strycks/rgw-tiering-bench/logparse"
	"github.com/strycks/rgw-tiering-bench/phases"
)

// ExportRun processes evidence in evidenceDir and writes exported graph CSVs and SCHEMA.md to outDir.
func ExportRun(evidenceDir string, outDir string) error {
	if outDir == "" {
		outDir = filepath.Join(evidenceDir, "graphs")
	}
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return err
	}

	// 1. Determine put start time for t_s relative timestamps
	phaseRecords, _ := phases.ReadAll(filepath.Join(evidenceDir, "phases.jsonl"))
	var putStart time.Time
	for _, pr := range phaseRecords {
		if pr.Phase == "put" && pr.Event == "start" {
			putStart = pr.Ts
			break
		}
	}
	if putStart.IsZero() && len(phaseRecords) > 0 {
		putStart = phaseRecords[0].Ts
	}

	calcTs := func(t time.Time) (string, string) {
		tsStr := t.UTC().Format(time.RFC3339Nano)
		tSec := 0.0
		if !putStart.IsZero() {
			tSec = t.Sub(putStart).Seconds()
		}
		return tsStr, fmt.Sprintf("%.3f", tSec)
	}

	// 2. Export phases.csv
	if err := exportPhases(evidenceDir, outDir, phaseRecords, calcTs); err != nil {
		return fmt.Errorf("failed to export phases.csv: %w", err)
	}

	// 3. Export listing.csv
	_ = exportListing(evidenceDir, outDir, calcTs)

	// 4. Export prom/<query_id>.csv
	_ = exportProm(evidenceDir, outDir, calcTs)

	// 5. Export components/<component>__<host>__<event>.csv
	_ = exportComponents(evidenceDir, outDir, calcTs)

	// 6. Generate SCHEMA.md
	if err := generateSchemaMD(outDir); err != nil {
		return fmt.Errorf("failed to write SCHEMA.md: %w", err)
	}

	return nil
}

func exportPhases(evidenceDir, outDir string, records []phases.PhaseRecord, calcTs func(time.Time) (string, string)) error {
	filePath := filepath.Join(outDir, "phases.csv")
	f, err := os.Create(filePath)
	if err != nil {
		return err
	}
	defer f.Close()

	w := csv.NewWriter(f)
	defer w.Flush()

	_ = w.Write([]string{"ts", "t_s", "phase", "event", "status", "name"})
	for _, r := range records {
		tsStr, tSecStr := calcTs(r.Ts)
		_ = w.Write([]string{tsStr, tSecStr, r.Phase, r.Event, r.Status, r.Name})
	}
	return nil
}


func exportListing(evidenceDir, outDir string, calcTs func(time.Time) (string, string)) error {
	outPath := filepath.Join(outDir, "listing.csv")
	fOut, err := os.Create(outPath)
	if err != nil {
		return err
	}
	defer fOut.Close()

	w := csv.NewWriter(fOut)
	defer w.Flush()

	_ = w.Write([]string{"ts_start", "ts_end", "t_s", "phase", "storage_class", "count"})

	for _, ph := range []string{"settle", "quiet"} {
		inPath := filepath.Join(evidenceDir, "wait", ph, "listing.jsonl")
		fIn, err := os.Open(inPath)
		if err != nil {
			continue
		}

		type listingEntry struct {
			TsStart time.Time        `json:"ts_start"`
			TsEnd   time.Time        `json:"ts_end"`
			Total   int64            `json:"total"`
			Classes map[string]int64 `json:"classes"`
		}

		scanner := bufio.NewScanner(fIn)
		for scanner.Scan() {
			var le listingEntry
			if err := json.Unmarshal(scanner.Bytes(), &le); err == nil {
				_, tSecStr := calcTs(le.TsStart)
				tsStartStr := le.TsStart.UTC().Format(time.RFC3339Nano)
				tsEndStr := le.TsEnd.UTC().Format(time.RFC3339Nano)

				var scNames []string
				for sc := range le.Classes {
					scNames = append(scNames, sc)
				}
				sort.Strings(scNames)

				for _, sc := range scNames {
					_ = w.Write([]string{
						tsStartStr,
						tsEndStr,
						tSecStr,
						ph,
						sc,
						strconv.FormatInt(le.Classes[sc], 10),
					})
				}
			}
		}
		_ = fIn.Close()
	}

	return nil
}


func exportProm(evidenceDir, outDir string, calcTs func(time.Time) (string, string)) error {
	promInDir := filepath.Join(evidenceDir, "prometheus")
	promOutDir := filepath.Join(outDir, "prom")
	_ = os.MkdirAll(promOutDir, 0o755)

	matches, _ := filepath.Glob(filepath.Join(promInDir, "*.json"))
	for _, m := range matches {
		base := filepath.Base(m)
		if base == "availability.json" {
			continue
		}
		queryID := strings.TrimSuffix(base, ".json")
		data, err := os.ReadFile(m)
		if err != nil {
			continue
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
		}

		var resp promMatrixResp
		if err := json.Unmarshal(data, &resp); err != nil {
			continue
		}

		type promRow struct {
			ts     string
			tSec   string
			series string
			value  string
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
				epochFloat, _ := vPair[0].(float64)
				valStr, _ := vPair[1].(string)
				t := time.Unix(int64(epochFloat), 0).UTC()
				tsStr, tSecStr := calcTs(t)
				rows = append(rows, promRow{
					ts:     tsStr,
					tSec:   tSecStr,
					series: series,
					value:  valStr,
				})
			}
		}

		sort.Slice(rows, func(i, j int) bool {
			if rows[i].ts == rows[j].ts {
				return rows[i].series < rows[j].series
			}
			return rows[i].ts < rows[j].ts
		})

		fOut, err := os.Create(filepath.Join(promOutDir, queryID+".csv"))
		if err != nil {
			continue
		}
		w := csv.NewWriter(fOut)
		_ = w.Write([]string{"ts", "t_s", "series", "value"})
		for _, r := range rows {
			_ = w.Write([]string{r.ts, r.tSec, r.series, r.value})
		}
		w.Flush()
		_ = fOut.Close()
	}

	return nil
}

func exportComponents(evidenceDir, outDir string, calcTs func(time.Time) (string, string)) error {
	logsDir := filepath.Join(evidenceDir, "logs")
	compOutDir := filepath.Join(outDir, "components")
	_ = os.MkdirAll(compOutDir, 0o755)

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

	_ = filepath.Walk(logsDir, func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() || !strings.HasSuffix(path, ".stdout.log") {
			return nil
		}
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
			return nil
		}
		defer f.Close()

		res, err := logparse.ParseReader(f, comp)
		if err != nil || res == nil {
			return nil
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
		return nil
	})

	for key, records := range eventGroups {
		var colNames []string
		for col := range allKeysPerGroup[key] {
			colNames = append(colNames, col)
		}
		sort.Strings(colNames)

		csvFileName := fmt.Sprintf("%s__%s__%s.csv", key.component, key.host, key.event)
		fOut, err := os.Create(filepath.Join(compOutDir, csvFileName))
		if err != nil {
			continue
		}
		w := csv.NewWriter(fOut)

		header := append([]string{"ts", "t_s"}, colNames...)
		_ = w.Write(header)

		sort.Slice(records, func(i, j int) bool {
			return records[i].ts.Before(records[j].ts)
		})

		for _, rec := range records {
			tsStr, tSecStr := calcTs(rec.ts)
			row := []string{tsStr, tSecStr}
			for _, col := range colNames {
				row = append(row, rec.payload[col])
			}
			_ = w.Write(row)
		}
		w.Flush()
		_ = fOut.Close()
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

func generateSchemaMD(outDir string) error {
	const content = `# Export Data Schema (rgw-tiering-bench export)

This document describes all CSV files exported under ` + "`graphs/`" + ` according to FIX_v1 §4.9.

| File | Columns | Source |
|---|---|---|
| ` + "`phases.csv`" + ` | ` + "`ts,t_s,phase,event,status,name`" + ` | ` + "`phases.jsonl`" + ` |
| ` + "`listing.csv`" + ` | ` + "`ts_start,ts_end,t_s,phase,storage_class,count`" + ` | ` + "`wait/*/listing.jsonl`" + ` |
| ` + "`prom/<query_id>.csv`" + ` | ` + "`ts,t_s,series,value`" + ` | ` + "`prometheus/<query_id>.json`" + ` |
| ` + "`components/<component>__<host>__<event>.csv`" + ` | ` + "`ts,t_s,<flattened_keys...>`" + ` | ` + "`logs/*/*.stdout.log`" + ` |
| ` + "`SCHEMA.md`" + ` | Self-describing schema documentation | Auto-generated |
`
	return os.WriteFile(filepath.Join(outDir, "SCHEMA.md"), []byte(content), 0o644)
}
