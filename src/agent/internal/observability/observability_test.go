// Purpose: Unit tests for observability log format and metrics (U-OBS-01).
// Spec reference: PLAN_v1.md §15.1, §15.2, §21.1 (U-OBS-01).
// Key Invariant: JSON keys match exact specified ordering; key_hex correctly encodes raw bytes including 0xFF.
// Boundary: In-memory serialization tests.

package observability

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"
)

var expectedJobLogKeys = []string{
	"ts",
	"event",
	"tenant",
	"bucket_instance",
	"shard_version",
	"shard",
	"key_hex",
	"day",
	"today",
	"path",
	"result",
	"drop_reason",
	"discover_outcome",
	"transition_outcome",
	"target",
	"blocked_reason",
	"revived",
	"hint_moved",
	"entry_deleted",
	"gen_before",
	"gen_after",
	"score_before",
	"score_after",
	"delta",
	"k",
	"next_eval_day",
	"duration_ms",
}

func extractJSONKeysInOrder(t *testing.T, data []byte) []string {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(data))
	tok, err := dec.Token()
	if err != nil || tok != json.Delim('{') {
		t.Fatalf("expected '{', got %v (err: %v)", tok, err)
	}

	var keys []string
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			t.Fatalf("error reading token: %v", err)
		}
		key, ok := tok.(string)
		if !ok {
			t.Fatalf("expected string key, got %v", tok)
		}
		keys = append(keys, key)

		// Read value to advance token stream
		var val interface{}
		if err := dec.Decode(&val); err != nil {
			t.Fatalf("error decoding value for key %s: %v", key, err)
		}
	}
	return keys
}

func TestU_OBS_01(t *testing.T) {
	// Raw key with 0xFF byte (versioned object key representation)
	rawKey := "photo.jpg\xffversion-123"
	hexKey := KeyToHex(rawKey)
	expectedHex := "70686f746f2e6a7067ff76657273696f6e2d313233"
	if hexKey != expectedHex {
		t.Fatalf("expected key_hex %s, got %s", expectedHex, hexKey)
	}

	genBefore := uint64(2)
	genAfter := uint64(3)
	scoreBefore := 1.0
	scoreAfter := 0.5
	delta := int64(0)
	k := int64(1)
	nextEvalDay := int64(29000003)

	job := JobLog{
		Ts:                "2026-09-27T00:00:00.123456789Z",
		Event:             "job",
		Tenant:            "mytenant",
		BucketInstance:    "bucket1.1234",
		ShardVersion:      0,
		Shard:             7,
		KeyHex:            hexKey,
		Day:               29000000,
		Today:             29000001,
		Path:              "recalc",
		Result:            "committed",
		DropReason:        "",
		DiscoverOutcome:   "DISCOVERED",
		TransitionOutcome: "",
		Target:            "",
		BlockedReason:     "",
		Revived:           false,
		HintMoved:         false,
		EntryDeleted:      true,
		GenBefore:         &genBefore,
		GenAfter:          &genAfter,
		ScoreBefore:       &scoreBefore,
		ScoreAfter:        &scoreAfter,
		Delta:             &delta,
		K:                 &k,
		NextEvalDay:       &nextEvalDay,
		DurationMs:        12,
	}

	var buf bytes.Buffer
	if err := LogJobTo(&buf, job); err != nil {
		t.Fatalf("LogJobTo failed: %v", err)
	}

	keys := extractJSONKeysInOrder(t, buf.Bytes())
	if !reflect.DeepEqual(keys, expectedJobLogKeys) {
		t.Fatalf("keys ordering mismatch:\nexpected: %v\ngot:      %v", expectedJobLogKeys, keys)
	}
}

func TestMetricsSnapshot(t *testing.T) {
	m := NewMetrics()
	m.IncPasses()
	m.IncJobsPushed()
	m.IncJobsDone()
	m.IncPath("recalc")
	m.IncResult("committed")
	m.IncOutcome("COMPLETED")

	var buf bytes.Buffer
	if err := LogMetricsTo(&buf, m, 5, 2); err != nil {
		t.Fatalf("LogMetricsTo failed: %v", err)
	}

	var parsed map[string]interface{}
	if err := json.Unmarshal(buf.Bytes(), &parsed); err != nil {
		t.Fatalf("failed to unmarshal metrics JSON: %v", err)
	}

	if parsed["event"] != "metrics" {
		t.Fatalf("expected event=metrics, got %v", parsed["event"])
	}
	if parsed["queue_len"] != float64(5) {
		t.Fatalf("expected queue_len=5, got %v", parsed["queue_len"])
	}
	if parsed["inflight"] != float64(2) {
		t.Fatalf("expected inflight=2, got %v", parsed["inflight"])
	}
	if parsed["passes"] != float64(1) {
		t.Fatalf("expected passes=1, got %v", parsed["passes"])
	}
	if parsed["path_recalc"] != float64(1) {
		t.Fatalf("expected path_recalc=1, got %v", parsed["path_recalc"])
	}
	if parsed["result_committed"] != float64(1) {
		t.Fatalf("expected result_committed=1, got %v", parsed["result_committed"])
	}
	if parsed["outcome_COMPLETED"] != float64(1) {
		t.Fatalf("expected outcome_COMPLETED=1, got %v", parsed["outcome_COMPLETED"])
	}
}
