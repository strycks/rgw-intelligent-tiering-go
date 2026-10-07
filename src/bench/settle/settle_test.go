package settle

import (
	"strings"
	"testing"
	"time"
)

// U-B-19: settle_curve.csv from the job log fixture: a repeated key counts only the first time, pct is correct
func TestUB19_SettleCurve(t *testing.T) {
	t0 := time.Date(2026, 10, 8, 12, 0, 0, 0, time.UTC)
	const totalN int64 = 4
	const targetClass = "GLACIER"

	// 5 log lines:
	// Line 1: keyA committed to GLACIER at t0+10s -> count=1, pct=25%
	// Line 2: keyB committed to GLACIER at t0+20s -> count=2, pct=50%
	// Line 3: keyA committed to GLACIER at t0+30s (repeated!) -> skipped!
	// Line 4: keyC committed to COLD at t0+40s (different target) -> skipped!
	// Line 5: keyD committed to GLACIER at t0+50s -> count=3, pct=75%
	logData := strings.Join([]string{
		`2026-10-08T12:00:10.000000000Z {"event":"job","result":"committed","target":"GLACIER","key_hex":"keyA"}`,
		`2026-10-08T12:00:20.000000000Z {"event":"job","result":"committed","target":"GLACIER","key_hex":"keyB"}`,
		`2026-10-08T12:00:30.000000000Z {"event":"job","result":"committed","target":"GLACIER","key_hex":"keyA"}`,
		`2026-10-08T12:00:40.000000000Z {"event":"job","result":"committed","target":"COLD","key_hex":"keyC"}`,
		`2026-10-08T12:00:50.000000000Z {"event":"job","result":"committed","target":"GLACIER","key_hex":"keyD"}`,
	}, "\n")

	points, err := BuildSettleCurve(strings.NewReader(logData), targetClass, totalN, t0)
	if err != nil {
		t.Fatalf("unexpected error building settle curve: %v", err)
	}

	if len(points) != 3 {
		t.Fatalf("expected 3 distinct points, got %d", len(points))
	}

	// Point 1: keyA
	if points[0].KeyHex != "keyA" || points[0].KeysAtTarget != 1 || points[0].Pct != 25.0 || points[0].TSec != 10.0 {
		t.Errorf("unexpected point 0: %+v", points[0])
	}

	// Point 2: keyB
	if points[1].KeyHex != "keyB" || points[1].KeysAtTarget != 2 || points[1].Pct != 50.0 || points[1].TSec != 20.0 {
		t.Errorf("unexpected point 1: %+v", points[1])
	}

	// Point 3: keyD
	if points[2].KeyHex != "keyD" || points[2].KeysAtTarget != 3 || points[2].Pct != 75.0 || points[2].TSec != 50.0 {
		t.Errorf("unexpected point 2: %+v", points[2])
	}

	csvStr := FormatCSV(points)
	expectedCSV := "t_s,keys_at_target,pct\n10.000,1,25.00\n20.000,2,50.00\n50.000,3,75.00\n"
	if csvStr != expectedCSV {
		t.Errorf("CSV mismatch:\nGot:  %q\nWant: %q", csvStr, expectedCSV)
	}
}
