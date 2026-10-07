package sampler

import (
	"testing"
)

const reefCephDfFixture = `{
  "stats": {
    "total_bytes": 10737418240,
    "total_avail_bytes": 8589934592,
    "total_used_bytes": 2147483648
  },
  "pools": [
    {
      "name": "it.standard",
      "id": 1,
      "stats": {
        "stored": 409600,
        "objects": 100
      }
    },
    {
      "name": "it.cold",
      "id": 2,
      "stats": {
        "stored": 204800,
        "objects": 50
      }
    },
    {
      "name": "it.glacier",
      "id": 3,
      "stats": {
        "stored": 0,
        "objects": 0
      }
    }
  ]
}`

// U-B-23: ceph df -f json fixture (format Reef) → ceph_df.csv lines have the right pool, objects, stored
func TestUB23_CephDfReefFormat(t *testing.T) {
	ts := "2026-10-08T12:00:00Z"
	tSec := 30.5
	phase := "settle"

	records, err := ParseCephDf(ts, tSec, phase, []byte(reefCephDfFixture))
	if err != nil {
		t.Fatalf("unexpected error parsing ceph df: %v", err)
	}

	if len(records) != 3 {
		t.Fatalf("expected 3 pool records, got %d", len(records))
	}

	// Pool 1: it.standard
	if records[0].Pool != "it.standard" || records[0].Objects != 100 || records[0].StoredBytes != 409600 {
		t.Errorf("unexpected record[0]: %+v", records[0])
	}
	if records[0].Ts != ts || records[0].TSec != tSec || records[0].Phase != phase {
		t.Errorf("metadata mismatch: %+v", records[0])
	}

	// Pool 2: it.cold
	if records[1].Pool != "it.cold" || records[1].Objects != 50 || records[1].StoredBytes != 204800 {
		t.Errorf("unexpected record[1]: %+v", records[1])
	}

	// Pool 3: it.glacier
	if records[2].Pool != "it.glacier" || records[2].Objects != 0 || records[2].StoredBytes != 0 {
		t.Errorf("unexpected record[2]: %+v", records[2])
	}
}
