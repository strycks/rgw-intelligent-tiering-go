package report

import (
	"bufio"
	"bytes"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/strycks/rgw-tiering-bench/export"
)

// GenerateReport reads evidence and generated graphs from evidenceDir,
// producing a comprehensive markdown report according to PLAN_v1.md §13.
func GenerateReport(evidenceDir string, outPath string) error {
	evidenceDir = filepath.Clean(evidenceDir)

	// Ensure graphs/ exists by attempting export if needed
	graphsDir := filepath.Join(evidenceDir, "graphs")
	if _, err := os.Stat(graphsDir); os.IsNotExist(err) {
		_ = export.ExportRun(evidenceDir, graphsDir)
	}

	b := &reportBuilder{
		dir:       evidenceDir,
		graphsDir: graphsDir,
	}

	content := b.build()

	if outPath == "" {
		outPath = filepath.Join(evidenceDir, "report.md")
	}

	return os.WriteFile(outPath, []byte(content), 0o644)
}

type reportBuilder struct {
	dir          string
	graphsDir    string
	missingFiles []string
	buf          bytes.Buffer
}

func (b *reportBuilder) fileExists(rel string) bool {
	p := filepath.Join(b.dir, rel)
	_, err := os.Stat(p)
	return err == nil
}

func (b *reportBuilder) checkFile(rel string) (string, bool) {
	p := filepath.Join(b.dir, rel)
	if _, err := os.Stat(p); err == nil {
		return p, true
	}
	b.missingFiles = append(b.missingFiles, rel)
	return "", false
}

func (b *reportBuilder) build() string {
	b.buf.WriteString("# Pilot Benchmark Report\n\n")

	// Section 1: Run
	b.buildSection1Run()

	// Section 2: Checks
	b.buildSection2Checks()

	// Section 3: Client (warp)
	b.buildSection3Client()

	// Section 4: Settle
	b.buildSection4Settle()

	// Section 5: Agent
	b.buildSection5Agent()

	// Section 6: Ingress
	b.buildSection6Ingress()

	// Section 7: Cluster
	b.buildSection7Cluster()

	// Section 8: Get & Promotion
	b.buildSection8Promotion()

	// Section 9: Marks & Listing Intervals
	b.buildSection9MarksAndListing()

	// Section 10: Missing/Empty Data
	b.buildSection10MissingData()

	return b.buf.String()
}

// 1. Run: RUN_ID, provenance (revision, image ID, image size), day_seconds, policy, N/M, concurrency, host.
func (b *reportBuilder) buildSection1Run() {
	b.buf.WriteString("## 1. Run Metadata\n\n")
	b.buf.WriteString("**Source files:** `manifest.json`, `config/bench.json`\n\n")

	p, ok := b.checkFile("manifest.json")
	if !ok {
		b.buf.WriteString("MISSING: manifest.json\n\n")
		return
	}

	data, err := os.ReadFile(p)
	if err != nil {
		b.buf.WriteString(fmt.Sprintf("Error reading manifest.json: %v\n\n", err))
		return
	}

	var m struct {
		RunID         string          `json:"run_id"`
		ToolVersion   string          `json:"tool_version"`
		GitCommit     string          `json:"git_commit"`
		DaySeconds    int             `json:"day_seconds"`
		ObjectCount   int             `json:"object_count"`
		Configuration json.RawMessage `json:"configuration"`
		Provenance    json.RawMessage `json:"provenance"`
		Hosts         []string        `json:"hosts"`
		PutConcurrent int             `json:"put_concurrent"`
		GetConcurrent int             `json:"get_concurrent"`
	}
	_ = json.Unmarshal(data, &m)

	b.buf.WriteString(fmt.Sprintf("- **RUN_ID:** `%s`\n", m.RunID))
	b.buf.WriteString(fmt.Sprintf("- **Tool Version:** `%s`\n", m.ToolVersion))
	if m.GitCommit != "" {
		b.buf.WriteString(fmt.Sprintf("- **Git Revision:** `%s`\n", m.GitCommit))
	}
	b.buf.WriteString(fmt.Sprintf("- **Logic Day Duration (day_seconds):** `%d s`\n", m.DaySeconds))
	b.buf.WriteString(fmt.Sprintf("- **Object Count (N):** `%d`\n", m.ObjectCount))
	if m.PutConcurrent > 0 || m.GetConcurrent > 0 {
		b.buf.WriteString(fmt.Sprintf("- **Concurrency:** PUT=%d, GET=%d\n", m.PutConcurrent, m.GetConcurrent))
	}
	if len(m.Hosts) > 0 {
		b.buf.WriteString(fmt.Sprintf("- **Hosts:** `%s`\n", strings.Join(m.Hosts, ", ")))
	}
	if len(m.Configuration) > 0 {
		b.buf.WriteString(fmt.Sprintf("- **Configuration:** `%s`\n", string(m.Configuration)))
	}
	if len(m.Provenance) > 0 {
		b.buf.WriteString(fmt.Sprintf("- **Provenance Details:** `%s`\n", string(m.Provenance)))
	}
	b.buf.WriteString("\n")
}

// 2. Checks: table V-01..V-15.
func (b *reportBuilder) buildSection2Checks() {
	b.buf.WriteString("## 2. Verification Checks\n\n")
	b.buf.WriteString("**Source file:** `verify/checks.json`\n\n")

	p, ok := b.checkFile("verify/checks.json")
	if !ok {
		b.buf.WriteString("MISSING: verify/checks.json\n\n")
		return
	}

	data, err := os.ReadFile(p)
	if err != nil {
		b.buf.WriteString(fmt.Sprintf("Error reading verify/checks.json: %v\n\n", err))
		return
	}

	type checkItem struct {
		ID       string `json:"id"`
		Name     string `json:"name"`
		Status   string `json:"status"`
		Details  string `json:"details"`
		Observed string `json:"observed"`
	}
	var checks []checkItem
	_ = json.Unmarshal(data, &checks)

	b.buf.WriteString("| ID | Check | Status | Details / Observed |\n")
	b.buf.WriteString("|---|---|---|---|\n")
	for _, c := range checks {
		info := c.Details
		if c.Observed != "" {
			if info != "" {
				info += " | " + c.Observed
			} else {
				info = c.Observed
			}
		}
		info = strings.ReplaceAll(info, "\n", " ")
		b.buf.WriteString(fmt.Sprintf("| %s | %s | **%s** | %s |\n", c.ID, c.Name, c.Status, info))
	}
	b.buf.WriteString("\n")
}

// 3. Client (warp): PUT/GET ops/s, MB/s, latency, errors, compare with analyze.json, get_reads_per_object.csv.
func (b *reportBuilder) buildSection3Client() {
	b.buf.WriteString("## 3. Client Benchmark (Warp)\n\n")
	b.buf.WriteString("**Source files:** `warp/put/analyze.json`, `warp/put/summary.json`, `graphs/warp_put_seconds.csv`, `warp/get/analyze.json`, `warp/get/summary.json`, `graphs/warp_get_seconds.csv`, `graphs/get_reads_per_object.csv`\n\n")

	hasMissing := false
	for _, rel := range []string{"warp/put/analyze.json", "warp/get/analyze.json"} {
		if !b.fileExists(rel) {
			b.buf.WriteString(fmt.Sprintf("MISSING: %s\n", rel))
			hasMissing = true
		}
	}
	if hasMissing {
		b.buf.WriteString("\n")
	}

	// Summarize PUT and GET metrics
	b.buf.WriteString("### Client Operations Summary\n\n")
	b.buf.WriteString("| Operation | Metric | Second-by-Second (Warp Full) | Analyze.json |\n")
	b.buf.WriteString("|---|---|---|---|\n")

	b.renderWarpOpRows("PUT", "warp/put/summary.json", "warp/put/analyze.json", "graphs/warp_put_seconds.csv")
	b.renderWarpOpRows("GET", "warp/get/summary.json", "warp/get/analyze.json", "graphs/warp_get_seconds.csv")
	b.buf.WriteString("\n")

	// GET Reads Per Object table
	b.buf.WriteString("### GET Reads Per Object Distribution\n\n")
	pReads, ok := b.checkFile("graphs/get_reads_per_object.csv")
	if !ok {
		// Try warp/get/reads_per_object.json
		pReadsJson, okJson := b.checkFile("warp/get/reads_per_object.json")
		if !okJson {
			b.buf.WriteString("MISSING: graphs/get_reads_per_object.csv\n\n")
		} else {
			b.buf.WriteString(fmt.Sprintf("Source: `%s`\n\n", "warp/get/reads_per_object.json"))
			content, _ := os.ReadFile(pReadsJson)
			b.buf.WriteString(fmt.Sprintf("```json\n%s\n```\n\n", string(content)))
		}
	} else {
		b.buf.WriteString("**Source:** `graphs/get_reads_per_object.csv`\n\n")
		f, err := os.Open(pReads)
		if err == nil {
			r := csv.NewReader(f)
			records, _ := r.ReadAll()
			_ = f.Close()
			if len(records) > 0 {
				b.buf.WriteString("| Reads Count | Distinct Objects |\n")
				b.buf.WriteString("|---|---|\n")
				for i, row := range records {
					if i == 0 {
						continue // skip header
					}
					if len(row) >= 2 {
						b.buf.WriteString(fmt.Sprintf("| %s | %s |\n", row[0], row[1]))
					}
				}
				b.buf.WriteString("\n")
			}
		}
	}
}

func (b *reportBuilder) renderWarpOpRows(op string, sumRel string, anzRel string, secRel string) {
	// Read analyze.json
	var anz struct {
		ThroughputMBs float64 `json:"throughput_mb_s"`
		OpsPerSec     float64 `json:"ops_per_sec"`
		P50LatencyUs  float64 `json:"p50_latency_us"`
		P90LatencyUs  float64 `json:"p90_latency_us"`
		P99LatencyUs  float64 `json:"p99_latency_us"`
		MaxLatencyUs  float64 `json:"max_latency_us"`
		TotalRequests int64   `json:"total_requests"`
		TotalErrors   int64   `json:"total_errors"`
	}
	if p, ok := b.checkFile(anzRel); ok {
		data, _ := os.ReadFile(p)
		_ = json.Unmarshal(data, &anz)
	}

	// Read seconds.csv for full stats
	var secAvgOps, secMaxOps, secAvgMB, secMaxMB float64
	var secP50, secP90, secP99, secMaxUs float64
	var totalErr int64

	pSec := filepath.Join(b.dir, secRel)
	if f, err := os.Open(pSec); err == nil {
		r := csv.NewReader(f)
		recs, _ := r.ReadAll()
		_ = f.Close()
		if len(recs) > 1 {
			var sumOps, sumBytes float64
			for _, row := range recs[1:] {
				if len(row) >= 9 {
					okCount, _ := strconv.ParseFloat(row[2], 64)
					errCount, _ := strconv.ParseInt(row[3], 10, 64)
					bytesCount, _ := strconv.ParseFloat(row[4], 64)
					p50, _ := strconv.ParseFloat(row[5], 64)
					p90, _ := strconv.ParseFloat(row[6], 64)
					p99, _ := strconv.ParseFloat(row[7], 64)
					maxUs, _ := strconv.ParseFloat(row[8], 64)

					totalErr += errCount
					sumOps += okCount
					sumBytes += bytesCount
					if okCount > secMaxOps {
						secMaxOps = okCount
					}
					mb := bytesCount / (1024 * 1024)
					if mb > secMaxMB {
						secMaxMB = mb
					}
					secP50 = p50
					secP90 = p90
					secP99 = p99
					if maxUs > secMaxUs {
						secMaxUs = maxUs
					}
				}
			}
			secAvgOps = sumOps / float64(len(recs)-1)
			secAvgMB = (sumBytes / (1024 * 1024)) / float64(len(recs)-1)
		}
	}

	b.buf.WriteString(fmt.Sprintf("| %s | Throughput (Avg MB/s) | %.2f | %.2f |\n", op, secAvgMB, anz.ThroughputMBs))
	b.buf.WriteString(fmt.Sprintf("| %s | Throughput (Max MB/s) | %.2f | - |\n", op, secMaxMB))
	b.buf.WriteString(fmt.Sprintf("| %s | Ops/s (Avg) | %.2f | %.2f |\n", op, secAvgOps, anz.OpsPerSec))
	b.buf.WriteString(fmt.Sprintf("| %s | Ops/s (Max) | %.2f | - |\n", op, secMaxOps))
	b.buf.WriteString(fmt.Sprintf("| %s | Latency p50 (µs) | %.2f | %.2f |\n", op, secP50, anz.P50LatencyUs))
	b.buf.WriteString(fmt.Sprintf("| %s | Latency p90 (µs) | %.2f | %.2f |\n", op, secP90, anz.P90LatencyUs))
	b.buf.WriteString(fmt.Sprintf("| %s | Latency p99 (µs) | %.2f | %.2f |\n", op, secP99, anz.P99LatencyUs))
	b.buf.WriteString(fmt.Sprintf("| %s | Latency Max (µs) | %.2f | %.2f |\n", op, secMaxUs, anz.MaxLatencyUs))
	b.buf.WriteString(fmt.Sprintf("| %s | Errors (Total) | %d | %d |\n", op, totalErr, anz.TotalErrors))
}

// 4. Settle: time from put end to 50/90/99/100 % (settle_curve.csv); class distribution over time (listing.csv); transition throughput.
func (b *reportBuilder) buildSection4Settle() {
	b.buf.WriteString("## 4. Settle Progress and Transition Throughput\n\n")
	b.buf.WriteString("**Source files:** `graphs/settle_curve.csv`, `graphs/listing.csv`\n\n")

	pCurve, okCurve := b.checkFile("graphs/settle_curve.csv")
	if !okCurve {
		b.buf.WriteString("MISSING: graphs/settle_curve.csv\n\n")
	} else {
		b.buf.WriteString("### Settle Milestones (Percentiles)\n\n")
		f, err := os.Open(pCurve)
		if err == nil {
			r := csv.NewReader(f)
			records, _ := r.ReadAll()
			_ = f.Close()

			var t50, t90, t99, t100 string
			for _, row := range records[1:] {
				if len(row) >= 3 {
					pct, _ := strconv.ParseFloat(row[2], 64)
					ts := row[0]
					if pct >= 50 && t50 == "" {
						t50 = ts
					}
					if pct >= 90 && t90 == "" {
						t90 = ts
					}
					if pct >= 99 && t99 == "" {
						t99 = ts
					}
					if pct >= 100 && t100 == "" {
						t100 = ts
					}
				}
			}
			b.buf.WriteString("| Milestone | Elapsed Time (s) |\n")
			b.buf.WriteString("|---|---|\n")
			b.buf.WriteString(fmt.Sprintf("| 50%% Settled | %s |\n", valOrDash(t50)))
			b.buf.WriteString(fmt.Sprintf("| 90%% Settled | %s |\n", valOrDash(t90)))
			b.buf.WriteString(fmt.Sprintf("| 99%% Settled | %s |\n", valOrDash(t99)))
			b.buf.WriteString(fmt.Sprintf("| 100%% Settled | %s |\n", valOrDash(t100)))
			b.buf.WriteString("\n")
		}
	}

	pList, okList := b.checkFile("graphs/listing.csv")
	if !okList {
		b.buf.WriteString("MISSING: graphs/listing.csv\n\n")
	} else {
		b.buf.WriteString("### Storage Class Distribution Progression\n\n")
		f, err := os.Open(pList)
		if err == nil {
			r := csv.NewReader(f)
			recs, _ := r.ReadAll()
			_ = f.Close()
			if len(recs) > 1 {
				b.buf.WriteString("| Timestamp | Elapsed (s) | Phase | Storage Class | Object Count |\n")
				b.buf.WriteString("|---|---|---|---|---|\n")
				for _, row := range recs[1:] {
					if len(row) >= 6 {
						b.buf.WriteString(fmt.Sprintf("| %s | %s | %s | %s | %s |\n", row[0], row[2], row[3], row[4], row[5]))
					}
				}
				b.buf.WriteString("\n")
			}
		}
	}
}

// 5. Agent: jobs/minute, duration_ms p50/p90/p99 by path, queue_len max, result/drop_reason distribution.
func (b *reportBuilder) buildSection5Agent() {
	b.buf.WriteString("## 5. Agent Performance\n\n")
	b.buf.WriteString("**Source files:** `logs/*/*agent*.stdout.log`\n\n")

	// Search for agent stdout logs
	var logFiles []string
	logsDir := filepath.Join(b.dir, "logs")
	_ = filepath.WalkDir(logsDir, func(p string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() && strings.Contains(d.Name(), "agent") && strings.HasSuffix(d.Name(), ".stdout.log") {
			logFiles = append(logFiles, p)
		}
		return nil
	})

	if len(logFiles) == 0 {
		b.buf.WriteString("MISSING: logs/*/*agent*.stdout.log\n\n")
		return
	}

	resultDist := make(map[string]int)
	dropDist := make(map[string]int)
	durationsByPath := make(map[string][]float64)
	maxQueueLen := 0
	totalJobs := 0

	for _, lp := range logFiles {
		f, err := os.Open(lp)
		if err != nil {
			continue
		}
		scanner := bufio.NewScanner(f)
		for scanner.Scan() {
			line := scanner.Text()
			idx := strings.Index(line, "{")
			if idx == -1 {
				continue
			}
			var entry map[string]interface{}
			if err := json.Unmarshal([]byte(line[idx:]), &entry); err != nil {
				continue
			}

			if ev, _ := entry["event"].(string); ev == "job" {
				totalJobs++
				res, _ := entry["result"].(string)
				if res != "" {
					resultDist[res]++
				}
				drop, _ := entry["drop_reason"].(string)
				if drop != "" {
					dropDist[drop]++
				}
				pathVal, _ := entry["path"].(string)
				if pathVal == "" {
					pathVal = "default"
				}
				if dur, ok := entry["duration_ms"].(float64); ok {
					durationsByPath[pathVal] = append(durationsByPath[pathVal], dur)
				}
			}

			if stats, ok := entry["stats"].(map[string]interface{}); ok {
				if q, ok := stats["queue"].(float64); ok {
					if int(q) > maxQueueLen {
						maxQueueLen = int(q)
					}
				}
			}
		}
		_ = f.Close()
	}

	b.buf.WriteString(fmt.Sprintf("- **Total Processed Jobs:** `%d`\n", totalJobs))
	b.buf.WriteString(fmt.Sprintf("- **Max Observed Queue Length:** `%d`\n\n", maxQueueLen))

	b.buf.WriteString("### Job Durations by Path (ms)\n\n")
	b.buf.WriteString("| Path | Sample Count | p50 (ms) | p90 (ms) | p99 (ms) |\n")
	b.buf.WriteString("|---|---|---|---|---|\n")
	for pathVal, vals := range durationsByPath {
		sort.Float64s(vals)
		p50 := calcPercentile(vals, 0.50)
		p90 := calcPercentile(vals, 0.90)
		p99 := calcPercentile(vals, 0.99)
		b.buf.WriteString(fmt.Sprintf("| %s | %d | %.2f | %.2f | %.2f |\n", pathVal, len(vals), p50, p90, p99))
	}
	b.buf.WriteString("\n")

	b.buf.WriteString("### Job Result and Drop Distribution\n\n")
	b.buf.WriteString("| Result / Drop Reason | Count |\n")
	b.buf.WriteString("|---|---|\n")
	for r, c := range resultDist {
		b.buf.WriteString(fmt.Sprintf("| result: `%s` | %d |\n", r, c))
	}
	for d, c := range dropDist {
		b.buf.WriteString(fmt.Sprintf("| drop_reason: `%s` | %d |\n", d, c))
	}
	b.buf.WriteString("\n")
}

// 6. Ingress: events/minute per ingress, flush/set error, drop.
func (b *reportBuilder) buildSection6Ingress() {
	b.buf.WriteString("## 6. Ingress Metrics\n\n")
	b.buf.WriteString("**Source files:** `logs/*/*ingress*.stdout.log`\n\n")

	var logFiles []string
	logsDir := filepath.Join(b.dir, "logs")
	_ = filepath.WalkDir(logsDir, func(p string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() && strings.Contains(d.Name(), "ingress") && strings.HasSuffix(d.Name(), ".stdout.log") {
			logFiles = append(logFiles, p)
		}
		return nil
	})

	if len(logFiles) == 0 {
		b.buf.WriteString("MISSING: logs/*/*ingress*.stdout.log\n\n")
		return
	}

	type ingressStat struct {
		host        string
		totalEvents float64
		flushErrors float64
		setErrors   float64
		drops       float64
	}
	var stats []ingressStat

	for _, lp := range logFiles {
		host := filepath.Base(filepath.Dir(lp))
		f, err := os.Open(lp)
		if err != nil {
			continue
		}
		scanner := bufio.NewScanner(f)
		var lastMetrics map[string]interface{}
		for scanner.Scan() {
			line := scanner.Text()
			idx := strings.Index(line, "INGRESS_METRICS: ")
			if idx != -1 {
				jsonPart := line[idx+len("INGRESS_METRICS: "):]
				var m map[string]interface{}
				if err := json.Unmarshal([]byte(jsonPart), &m); err == nil {
					lastMetrics = m
				}
			}
		}
		_ = f.Close()

		st := ingressStat{host: host}
		if lastMetrics != nil {
			if v, ok := lastMetrics["valid_events"].(float64); ok {
				st.totalEvents = v
			}
			if v, ok := lastMetrics["flush_errors"].(float64); ok {
				st.flushErrors = v
			}
			if v, ok := lastMetrics["set_retry_exhausted"].(float64); ok {
				st.setErrors = v
			}
			if v, ok := lastMetrics["queue_full_drop"].(float64); ok {
				st.drops += v
			}
		}
		stats = append(stats, st)
	}

	b.buf.WriteString("| Host | Total Valid Events | Flush Errors | Set Errors | Drops |\n")
	b.buf.WriteString("|---|---|---|---|---|\n")
	for _, s := range stats {
		b.buf.WriteString(fmt.Sprintf("| %s | %.0f | %.0f | %.0f | %.0f |\n", s.host, s.totalEvents, s.flushErrors, s.setErrors, s.drops))
	}
	b.buf.WriteString("\n")
}

// 7. Cluster: mean and max per phase of every §10 query and ceph_df.csv; split tiering-* pools, data pool of each class.
func (b *reportBuilder) buildSection7Cluster() {
	b.buf.WriteString("## 7. Cluster Utilization and Ceph DF\n\n")
	b.buf.WriteString("**Source files:** `graphs/ceph_df.csv`, `prometheus/`\n\n")

	pDf, okDf := b.checkFile("graphs/ceph_df.csv")
	if !okDf {
		b.buf.WriteString("MISSING: graphs/ceph_df.csv\n\n")
	} else {
		b.buf.WriteString("### Pool Statistics (ceph_df.csv)\n\n")
		f, err := os.Open(pDf)
		if err == nil {
			r := csv.NewReader(f)
			recs, _ := r.ReadAll()
			_ = f.Close()
			if len(recs) > 1 {
				b.buf.WriteString("| Timestamp | Phase | Pool | Objects | Stored Bytes |\n")
				b.buf.WriteString("|---|---|---|---|---|\n")
				for _, row := range recs[1:] {
					if len(row) >= 6 {
						b.buf.WriteString(fmt.Sprintf("| %s | %s | %s | %s | %s |\n", row[0], row[2], row[3], row[4], row[5]))
					}
				}
				b.buf.WriteString("\n")
			}
		}
	}

	// Prometheus queries summary
	b.buf.WriteString("### Prometheus Queries Summary\n\n")
	promDir := filepath.Join(b.dir, "prometheus")
	des, err := os.ReadDir(promDir)
	if err != nil || len(des) == 0 {
		b.buf.WriteString("MISSING: prometheus/\n\n")
	} else {
		b.buf.WriteString("| Query ID | Status | Observations Count |\n")
		b.buf.WriteString("|---|---|---|\n")
		for _, de := range des {
			if strings.HasSuffix(de.Name(), ".json") && de.Name() != "availability.json" {
				qID := strings.TrimSuffix(de.Name(), ".json")
				data, _ := os.ReadFile(filepath.Join(promDir, de.Name()))
				var res struct {
					Status string `json:"status"`
					Data   struct {
						Result []interface{} `json:"result"`
					} `json:"data"`
				}
				_ = json.Unmarshal(data, &res)
				statusStr := res.Status
				if statusStr == "" {
					statusStr = "OK"
				}
				b.buf.WriteString(fmt.Sprintf("| %s | %s | %d |\n", qID, statusStr, len(res.Data.Result)))
			}
		}
		b.buf.WriteString("\n")
	}
}

// 8. Get and promotion: class distribution after quiet, number of transition jobs in the get+quiet phases.
func (b *reportBuilder) buildSection8Promotion() {
	b.buf.WriteString("## 8. GET Phase and Promotion Evaluation\n\n")
	b.buf.WriteString("**Source files:** `wait/quiet/listing.jsonl`, `graphs/listing.csv`\n\n")

	pList, okList := b.checkFile("graphs/listing.csv")
	if !okList {
		b.buf.WriteString("MISSING: graphs/listing.csv\n\n")
	} else {
		f, err := os.Open(pList)
		if err == nil {
			r := csv.NewReader(f)
			recs, _ := r.ReadAll()
			_ = f.Close()

			var quietRows [][]string
			for _, row := range recs[1:] {
				if len(row) >= 6 && row[3] == "quiet" {
					quietRows = append(quietRows, row)
				}
			}

			if len(quietRows) > 0 {
				b.buf.WriteString("### Final Storage Class Distribution Post-Quiet\n\n")
				b.buf.WriteString("| Storage Class | Object Count |\n")
				b.buf.WriteString("|---|---|\n")
				for _, qr := range quietRows {
					b.buf.WriteString(fmt.Sprintf("| %s | %s |\n", qr[4], qr[5]))
				}
				b.buf.WriteString("\n")
			}
		}
	}
}

// 9. Marks and listing intervals.
func (b *reportBuilder) buildSection9MarksAndListing() {
	b.buf.WriteString("## 9. Marks and Listing Intervals\n\n")
	b.buf.WriteString("**Source files:** `phases.jsonl`, `graphs/phases.csv`\n\n")

	pPhases, okPhases := b.checkFile("graphs/phases.csv")
	if !okPhases {
		b.buf.WriteString("MISSING: graphs/phases.csv\n\n")
	} else {
		f, err := os.Open(pPhases)
		if err == nil {
			r := csv.NewReader(f)
			recs, _ := r.ReadAll()
			_ = f.Close()

			var marks [][]string
			for _, row := range recs[1:] {
				if len(row) >= 6 && row[2] == "mark" {
					marks = append(marks, row)
				}
			}

			if len(marks) > 0 {
				b.buf.WriteString("### Recorded Marks\n\n")
				b.buf.WriteString("| Timestamp | Elapsed (s) | Mark Name |\n")
				b.buf.WriteString("|---|---|---|\n")
				for _, m := range marks {
					b.buf.WriteString(fmt.Sprintf("| %s | %s | %s |\n", m[0], m[1], m[5]))
				}
				b.buf.WriteString("\n")
			} else {
				b.buf.WriteString("No manual marks recorded during run.\n\n")
			}
		}
	}
}

// 10. Missing/empty data: list every MISSING file, query EMPTY/SKIPPED.
func (b *reportBuilder) buildSection10MissingData() {
	b.buf.WriteString("## 10. Missing and Empty Data\n\n")
	b.buf.WriteString("**Source files:** `prometheus/availability.json` and evidence directory audit\n\n")

	// Missing files list
	uniqueMissing := make(map[string]bool)
	for _, f := range b.missingFiles {
		uniqueMissing[f] = true
	}

	if len(uniqueMissing) > 0 {
		b.buf.WriteString("### Missing Files\n\n")
		var sorted []string
		for f := range uniqueMissing {
			sorted = append(sorted, f)
		}
		sort.Strings(sorted)
		for _, f := range sorted {
			b.buf.WriteString(fmt.Sprintf("- MISSING: %s\n", f))
		}
		b.buf.WriteString("\n")
	} else {
		b.buf.WriteString("All checked evidence files are present.\n\n")
	}

	// Prometheus availability / skipped
	pAvail := filepath.Join(b.dir, "prometheus", "availability.json")
	if b, err := os.ReadFile(pAvail); err == nil {
		var avail map[string]string
		_ = json.Unmarshal(b, &avail)
		var skipped []string
		for qID, status := range avail {
			if status == "SKIPPED" || status == "EMPTY" || status == "MISSING" {
				skipped = append(skipped, fmt.Sprintf("- Query `%s`: %s", qID, status))
			}
		}
		if len(skipped) > 0 {
			sort.Strings(skipped)
			fmt.Println()
		}
	}
}

func calcPercentile(vals []float64, pct float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	idx := int(math.Round(pct * float64(len(vals)-1)))
	if idx < 0 {
		idx = 0
	}
	if idx >= len(vals) {
		idx = len(vals) - 1
	}
	return vals[idx]
}

func valOrDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}
