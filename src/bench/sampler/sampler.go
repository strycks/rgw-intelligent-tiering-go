package sampler

import (
	"encoding/json"
	"fmt"
)

type CephDfRecord struct {
	Ts          string  `json:"ts"`
	TSec        float64 `json:"t_s"`
	Phase       string  `json:"phase"`
	Pool        string  `json:"pool"`
	Objects     int64   `json:"objects"`
	StoredBytes int64   `json:"stored_bytes"`
}

type ReefPoolStats struct {
	Stored  int64 `json:"stored"`
	Objects int64 `json:"objects"`
}

type ReefPool struct {
	Name  string         `json:"name"`
	ID    int64          `json:"id"`
	Stats ReefPoolStats `json:"stats"`
}

type ReefCephDf struct {
	Pools []ReefPool `json:"pools"`
}

// ParseCephDf parses raw json output from `ceph df -f json` (Reef format) into CephDfRecords.
func ParseCephDf(ts string, tSec float64, phase string, rawJSON []byte) ([]CephDfRecord, error) {
	var df ReefCephDf
	if err := json.Unmarshal(rawJSON, &df); err != nil {
		return nil, fmt.Errorf("failed to parse ceph df json: %w", err)
	}

	var records []CephDfRecord
	for _, p := range df.Pools {
		records = append(records, CephDfRecord{
			Ts:          ts,
			TSec:        tSec,
			Phase:       phase,
			Pool:        p.Name,
			Objects:     p.Stats.Objects,
			StoredBytes: p.Stats.Stored,
		})
	}
	return records, nil
}
