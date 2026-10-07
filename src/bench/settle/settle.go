package settle

import (
	"fmt"
	"io"
	"sort"
	"time"

	"github.com/strycks/rgw-tiering-bench/logparse"
)

type SettleCurvePoint struct {
	TSec         float64   `json:"t_s"`
	KeysAtTarget int64     `json:"keys_at_target"`
	Pct          float64   `json:"pct"`
	Ts           time.Time `json:"ts"`
	KeyHex       string    `json:"key_hex"`
}

// BuildSettleCurve processes agent job logs to extract the settle curve for targetStorageClass.
// Each key_hex is counted only the FIRST time it is committed to targetStorageClass.
func BuildSettleCurve(r io.Reader, targetStorageClass string, totalN int64, putStart time.Time) ([]SettleCurvePoint, error) {
	parseRes, err := logparse.ParseReader(r, "agent")
	if err != nil {
		return nil, err
	}

	type candidate struct {
		ts     time.Time
		keyHex string
	}

	var candidates []candidate
	for _, entry := range parseRes.Entries {
		if entry.Event != "job" {
			continue
		}
		result, _ := entry.Payload["result"].(string)
		target, _ := entry.Payload["target"].(string)
		keyHex, _ := entry.Payload["key_hex"].(string)

		if result == "committed" && target == targetStorageClass && keyHex != "" {
			candidates = append(candidates, candidate{
				ts:     entry.Timestamp,
				keyHex: keyHex,
			})
		}
	}

	// Sort candidates by timestamp, then keyHex for determinism
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].ts.Equal(candidates[j].ts) {
			return candidates[i].keyHex < candidates[j].keyHex
		}
		return candidates[i].ts.Before(candidates[j].ts)
	})

	seenKeys := make(map[string]bool)
	var points []SettleCurvePoint
	var count int64 = 0

	for _, c := range candidates {
		if seenKeys[c.keyHex] {
			continue
		}
		seenKeys[c.keyHex] = true
		count++

		tSec := 0.0
		if !putStart.IsZero() {
			tSec = c.ts.Sub(putStart).Seconds()
		}

		pct := 0.0
		if totalN > 0 {
			pct = float64(count) / float64(totalN) * 100.0
		}

		points = append(points, SettleCurvePoint{
			TSec:         tSec,
			KeysAtTarget: count,
			Pct:          pct,
			Ts:           c.ts,
			KeyHex:       c.keyHex,
		})
	}

	return points, nil
}

// FormatCSV formats points into CSV rows: t_s,keys_at_target,pct
func FormatCSV(points []SettleCurvePoint) string {
	res := "t_s,keys_at_target,pct\n"
	for _, pt := range points {
		res += fmt.Sprintf("%.3f,%d,%.2f\n", pt.TSec, pt.KeysAtTarget, pt.Pct)
	}
	return res
}
