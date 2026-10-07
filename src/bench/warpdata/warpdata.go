package warpdata

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/klauspost/compress/zstd"
)

// RequestRecord represents one row in the warp --full benchdata file.
type RequestRecord struct {
	Idx        int64
	Thread     int
	Op         string
	ClientID   string
	NObjects   int64
	Bytes      int64
	Endpoint   string
	File       string
	Error      string
	Start      time.Time
	FirstByte  time.Time
	LastByte   time.Time
	End        time.Time
	DurationNs int64
	Cat        int
}

// SecondStat represents one line in seconds.jsonl
type SecondStat struct {
	Ts    string  `json:"ts"`
	TSec  float64 `json:"t_s"` // seconds from phase start
	Ok    int64   `json:"ok"`
	Err   int64   `json:"err"`
	Bytes int64   `json:"bytes"`
	P50Us int64   `json:"p50_us"`
	P90Us int64   `json:"p90_us"`
	P99Us int64   `json:"p99_us"`
	MaxUs int64   `json:"max_us"`
}

// WarpSummary represents summary.json
type WarpSummary struct {
	TotalRequests      int64            `json:"total_requests"`
	TotalOk            int64            `json:"total_ok"`
	TotalErrors        int64            `json:"total_errors"`
	TotalBytes         int64            `json:"total_bytes"`
	ErrorsByType       map[string]int64 `json:"errors_by_type"`
	RequestsByEndpoint map[string]int64 `json:"requests_by_endpoint"`
	ErrorsByEndpoint   map[string]int64 `json:"errors_by_endpoint"`
}

// TailGetsSummary represents tail_gets.json
type TailGetsSummary struct {
	TailGetsCount       int64 `json:"tail_gets_count"`
	DistinctObjectsRead int64 `json:"distinct_objects_read"`
}

// ReadsPerObjectSummary represents reads_per_object.json
type ReadsPerObjectSummary struct {
	DistinctObjects             int64            `json:"distinct_objects"`
	UnaccessedObjects           int64            `json:"unaccessed_objects"`
	ReadsHistogram              map[string]int64 `json:"reads_histogram"`
	RepeatedReadsSameLogicalDay int64            `json:"repeated_reads_same_logical_day"`
}

var zstdMagic = []byte{0x28, 0xb5, 0x2f, 0xfd}

// OpenBenchdataReader detects whether a reader is zstd-compressed and returns an io.Reader.
func OpenBenchdataReader(r io.Reader) (io.Reader, func() error, error) {
	br := bufio.NewReader(r)
	magic, err := br.Peek(4)
	if err != nil && err != io.EOF {
		return nil, nil, err
	}
	if len(magic) == 4 && bytes.Equal(magic, zstdMagic) {
		zr, err := zstd.NewReader(br)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to create zstd reader: %w", err)
		}
		return zr, func() error { zr.Close(); return nil }, nil
	}
	return br, func() error { return nil }, nil
}

// ParseBenchdataFile reads and parses a benchdata file (.csv or .csv.zst).
func ParseBenchdataFile(filePath string) ([]*RequestRecord, error) {
	f, err := os.Open(filePath)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	reader, closeFn, err := OpenBenchdataReader(f)
	if err != nil {
		return nil, err
	}
	defer closeFn()

	return ParseBenchdata(reader)
}

// ParseBenchdata parses rows from an uncompressed or decompressed reader.
func ParseBenchdata(r io.Reader) ([]*RequestRecord, error) {
	scanner := bufio.NewScanner(r)
	// Allocate 1 MB buffer in case lines are long
	buf := make([]byte, 1024*1024)
	scanner.Buffer(buf, 1024*1024)

	var records []*RequestRecord
	headerParsed := false

	for scanner.Scan() {
		line := scanner.Text()
		if len(line) == 0 {
			continue
		}
		// Comment line
		if strings.HasPrefix(line, "#") {
			continue
		}
		parts := strings.Split(line, "\t")
		if !headerParsed {
			if len(parts) >= 10 && parts[0] == "idx" && parts[2] == "op" {
				headerParsed = true
				continue
			}
		}

		if len(parts) < 14 {
			continue
		}

		idx, _ := strconv.ParseInt(parts[0], 10, 64)
		thread, _ := strconv.Atoi(parts[1])
		op := parts[2]
		clientID := parts[3]
		nObj, _ := strconv.ParseInt(parts[4], 10, 64)
		nBytes, _ := strconv.ParseInt(parts[5], 10, 64)
		endpoint := parts[6]
		file := parts[7]
		errStr := parts[8]

		start, _ := time.Parse(time.RFC3339Nano, parts[9])
		var firstByte, lastByte time.Time
		if len(parts) > 10 && parts[10] != "" {
			firstByte, _ = time.Parse(time.RFC3339Nano, parts[10])
		}
		if len(parts) > 11 && parts[11] != "" {
			lastByte, _ = time.Parse(time.RFC3339Nano, parts[11])
		}
		end, _ := time.Parse(time.RFC3339Nano, parts[12])
		durNs, _ := strconv.ParseInt(parts[13], 10, 64)
		cat := 0
		if len(parts) > 14 && parts[14] != "" {
			cat, _ = strconv.Atoi(parts[14])
		}

		rec := &RequestRecord{
			Idx:        idx,
			Thread:     thread,
			Op:         op,
			ClientID:   clientID,
			NObjects:   nObj,
			Bytes:      nBytes,
			Endpoint:   endpoint,
			File:       file,
			Error:      errStr,
			Start:      start.UTC(),
			FirstByte:  firstByte.UTC(),
			LastByte:   lastByte.UTC(),
			End:        end.UTC(),
			DurationNs: durNs,
			Cat:        cat,
		}
		records = append(records, rec)
	}

	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("error reading benchdata: %w", err)
	}

	return records, nil
}

// Percentile calculates the nearest-rank percentile for a sorted slice of values.
func Percentile(sorted []int64, p float64) int64 {
	if len(sorted) == 0 {
		return 0
	}
	if p <= 0 {
		return sorted[0]
	}
	if p >= 100 {
		return sorted[len(sorted)-1]
	}
	rank := int(math.Ceil(p/100.0*float64(len(sorted)))) - 1
	if rank < 0 {
		rank = 0
	}
	if rank >= len(sorted) {
		rank = len(sorted) - 1
	}
	return sorted[rank]
}

// CalculatePerSecond calculates second-by-second statistics grouped by UTC second.
func CalculatePerSecond(records []*RequestRecord, phaseStart time.Time) []*SecondStat {
	if len(records) == 0 {
		return nil
	}

	type secBucket struct {
		sec       time.Time
		ok        int64
		err       int64
		bytes     int64
		durations []int64 // in microseconds
	}

	buckets := make(map[int64]*secBucket)
	for _, r := range records {
		ts := r.Start.Truncate(time.Second)
		secUnix := ts.Unix()
		b, exists := buckets[secUnix]
		if !exists {
			b = &secBucket{sec: ts}
			buckets[secUnix] = b
		}
		if r.Error == "" {
			b.ok++
		} else {
			b.err++
		}
		b.bytes += r.Bytes
		b.durations = append(b.durations, r.DurationNs/1000)
	}

	var secKeys []int64
	for k := range buckets {
		secKeys = append(secKeys, k)
	}
	sort.Slice(secKeys, func(i, j int) bool { return secKeys[i] < secKeys[j] })

	var stats []*SecondStat
	for _, k := range secKeys {
		b := buckets[k]
		sort.Slice(b.durations, func(i, j int) bool { return b.durations[i] < b.durations[j] })

		p50 := Percentile(b.durations, 50.0)
		p90 := Percentile(b.durations, 90.0)
		p99 := Percentile(b.durations, 99.0)
		max := int64(0)
		if len(b.durations) > 0 {
			max = b.durations[len(b.durations)-1]
		}

		tSec := 0.0
		if !phaseStart.IsZero() {
			tSec = b.sec.Sub(phaseStart).Seconds()
		}

		stats = append(stats, &SecondStat{
			Ts:    b.sec.Format(time.RFC3339),
			TSec:  tSec,
			Ok:    b.ok,
			Err:   b.err,
			Bytes: b.bytes,
			P50Us: p50,
			P90Us: p90,
			P99Us: p99,
			MaxUs: max,
		})
	}

	return stats
}

// CalculateSummary aggregates summary stats across all requests.
func CalculateSummary(records []*RequestRecord) *WarpSummary {
	sum := &WarpSummary{
		ErrorsByType:       make(map[string]int64),
		RequestsByEndpoint: make(map[string]int64),
		ErrorsByEndpoint:   make(map[string]int64),
	}

	for _, r := range records {
		sum.TotalRequests++
		sum.TotalBytes += r.Bytes
		if r.Endpoint != "" {
			sum.RequestsByEndpoint[r.Endpoint]++
		}

		if r.Error != "" {
			sum.TotalErrors++
			sum.ErrorsByType[r.Error]++
			if r.Endpoint != "" {
				sum.ErrorsByEndpoint[r.Endpoint]++
			}
		} else {
			sum.TotalOk++
		}
	}

	return sum
}

// CalculateTailGets counts tail GETs from a put run.
func CalculateTailGets(records []*RequestRecord) *TailGetsSummary {
	distinct := make(map[string]bool)
	var count int64 = 0

	for _, r := range records {
		if r.Op == "GET" {
			count++
			if r.File != "" {
				distinct[r.File] = true
			}
		}
	}

	return &TailGetsSummary{
		TailGetsCount:       count,
		DistinctObjectsRead: int64(len(distinct)),
	}
}

// CalculateReadsPerObject analyzes GET requests frequency and distribution.
func CalculateReadsPerObject(records []*RequestRecord, totalObjects int64, daySeconds int64) *ReadsPerObjectSummary {
	if daySeconds <= 0 {
		daySeconds = 86400
	}

	fileCounts := make(map[string]int64)
	fileDayAccesses := make(map[string]map[int64]int64)

	for _, r := range records {
		if r.Op != "GET" {
			continue
		}
		if r.File == "" {
			continue
		}

		fileCounts[r.File]++

		day := r.Start.Unix() / daySeconds
		if fileDayAccesses[r.File] == nil {
			fileDayAccesses[r.File] = make(map[int64]int64)
		}
		fileDayAccesses[r.File][day]++
	}

	histogram := make(map[string]int64)
	for _, count := range fileCounts {
		key := strconv.FormatInt(count, 10)
		histogram[key]++
	}

	var repeatedSameDay int64 = 0
	for _, days := range fileDayAccesses {
		for _, dayCount := range days {
			if dayCount >= 2 {
				repeatedSameDay++
				break
			}
		}
	}

	distinct := int64(len(fileCounts))
	unaccessed := totalObjects - distinct
	if unaccessed < 0 {
		unaccessed = 0
	}

	return &ReadsPerObjectSummary{
		DistinctObjects:             distinct,
		UnaccessedObjects:           unaccessed,
		ReadsHistogram:              histogram,
		RepeatedReadsSameLogicalDay: repeatedSameDay,
	}
}

// WriteOutputs writes seconds.jsonl, summary.json, and optional tail_gets / reads_per_object.
func WriteOutputs(outDir string, records []*RequestRecord, phaseStart time.Time, isPut bool, totalObjects int64, daySeconds int64) error {
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return err
	}

	// 1. seconds.jsonl
	secStats := CalculatePerSecond(records, phaseStart)
	secFile, err := os.Create(filepath.Join(outDir, "seconds.jsonl"))
	if err != nil {
		return err
	}
	defer secFile.Close()

	for _, s := range secStats {
		data, err := json.Marshal(s)
		if err != nil {
			return err
		}
		if _, err := secFile.Write(append(data, '\n')); err != nil {
			return err
		}
	}

	// 2. summary.json
	summary := CalculateSummary(records)
	sumData, err := json.MarshalIndent(summary, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(outDir, "summary.json"), sumData, 0o644); err != nil {
		return err
	}

	// 3. Tail gets (for PUT)
	if isPut {
		tailGets := CalculateTailGets(records)
		tgData, err := json.MarshalIndent(tailGets, "", "  ")
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(outDir, "tail_gets.json"), tgData, 0o644); err != nil {
			return err
		}
	} else {
		// Reads per object (for GET)
		readsPerObj := CalculateReadsPerObject(records, totalObjects, daySeconds)
		rpoData, err := json.MarshalIndent(readsPerObj, "", "  ")
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(outDir, "reads_per_object.json"), rpoData, 0o644); err != nil {
			return err
		}
	}

	return nil
}
