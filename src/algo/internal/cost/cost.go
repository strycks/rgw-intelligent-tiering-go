// SPDX-License-Identifier: LGPL-2.1-or-later

// Package cost implements RADOS storage and transition cost evaluation.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §8, §14.2, docs/PLANS/algo/FIX_v1.md §5.1
// Key Invariant: A4: Cost is evaluated strictly through package cost without hardcoded price constants.
// Boundary: Domain model and validator for discrete cost units (cu).

package cost

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"

	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/policy"
)

const (
	ExpectedSchema = "rgw-tiering-algo/cost/v1"
	GiBBytes       = 1073741824.0     // 2^30
	MaxIntPrice    = 9007199254740992 // 2^53
)

// Media defines hardware profile and physical I/O cost.
type Media struct {
	IOPerGiB int64 `json:"io_per_gib"`
}

// Tier defines storage and access properties for a tier.
type Tier struct {
	RefClass         string `json:"ref_class,omitempty"`
	Media            string `json:"media"`
	ECK              int64  `json:"ec_k"`
	ECM              int64  `json:"ec_m"`
	StoragePerGiBDay int64  `json:"storage_per_gib_day"`
	GetPer1000       int64  `json:"get_per_1000"`
	PutPer1000       int64  `json:"put_per_1000"`
	MinBillableBytes int64  `json:"min_billable_bytes"`
	LatencyMs        int64  `json:"latency_ms"`
}

// Transition defines transition fee between two tiers.
type Transition struct {
	From    string `json:"from"`
	To      string `json:"to"`
	Kind    string `json:"kind"`
	Per1000 int64  `json:"per_1000"`
}

// Evaluation defines background job cost.
type Evaluation struct {
	PerJob int64 `json:"per_job"`
}

// Model represents the complete loaded and validated cost model.
type Model struct {
	Schema      string           `json:"schema"`
	Example     bool             `json:"example"`
	Source      string           `json:"source"`
	Unit        string           `json:"unit"`
	UnitNote    string           `json:"unit_note,omitempty"`
	Media       map[string]Media `json:"media"`
	Tiers       map[string]Tier  `json:"tiers"`
	Transitions []Transition     `json:"transitions"`
	Evaluation  Evaluation       `json:"evaluation"`

	// Derived lookups for O(1) evaluation
	TierNames    []string
	TierIndexMap map[string]int
	readPerGiB   map[string]float64
	writePerGiB  map[string]float64
	transPer1000 map[string]map[string]int64
}

// Load loads and validates a cost model JSON file.
func Load(path string) (*Model, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read cost file %s: %w", path, err)
	}
	return Parse(data)
}

// Parse parses and validates cost model JSON bytes.
// Invariant: A4: Cost is evaluated strictly through package cost without hardcoded price constants.
func Parse(data []byte) (*Model, error) {
	// Step 1: Two-step parse per FIX_v1 §5.1
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()

	var raw map[string]any
	if err := dec.Decode(&raw); err != nil {
		return nil, fmt.Errorf("invalid json: %w", err)
	}

	if dec.More() {
		return nil, fmt.Errorf("trailing data")
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, fmt.Errorf("trailing data")
	}

	if err := validateRawJSON(raw); err != nil {
		return nil, err
	}

	// Step 2: Decode strict into struct
	decStrict := json.NewDecoder(bytes.NewReader(data))
	decStrict.DisallowUnknownFields()
	var m Model
	if err := decStrict.Decode(&m); err != nil {
		return nil, fmt.Errorf("schema decode error: %w", err)
	}

	if err := m.Validate(); err != nil {
		return nil, err
	}

	m.initDerived()
	return &m, nil
}

func validateRawJSON(raw map[string]any) error {
	allowedRootKeys := map[string]bool{
		"schema": true, "example": true, "source": true, "unit": true,
		"unit_note": true, "media": true, "tiers": true, "transitions": true,
		"evaluation": true,
	}
	for k := range raw {
		if !allowedRootKeys[k] {
			return fmt.Errorf("unknown root key %q in cost model", k)
		}
	}

	requiredRoot := []string{"schema", "example", "source", "unit", "media", "tiers", "transitions", "evaluation"}
	for _, req := range requiredRoot {
		val, exists := raw[req]
		if !exists || val == nil {
			return fmt.Errorf("root.%s: missing", req)
		}
	}

	if _, ok := raw["example"].(bool); !ok {
		return fmt.Errorf("root.example: must be an explicit boolean")
	}

	srcStr, ok := raw["source"].(string)
	if !ok || strings.TrimSpace(srcStr) == "" {
		return fmt.Errorf("root.source: must be non-empty string")
	}

	unitStr, ok := raw["unit"].(string)
	if !ok || strings.TrimSpace(unitStr) == "" {
		return fmt.Errorf("root.unit: must be non-empty string")
	}

	// media check
	mediaMap, ok := raw["media"].(map[string]any)
	if !ok || len(mediaMap) == 0 {
		return fmt.Errorf("media: must be non-empty object")
	}
	for name, item := range mediaMap {
		if item == nil {
			return fmt.Errorf("media.%s: missing", name)
		}
		itemMap, ok := item.(map[string]any)
		if !ok {
			return fmt.Errorf("media.%s: must be object", name)
		}
		for k := range itemMap {
			if k != "io_per_gib" {
				return fmt.Errorf("media.%s.%s: unknown key", name, k)
			}
		}
		if val, exists := itemMap["io_per_gib"]; !exists || val == nil {
			return fmt.Errorf("media.%s.io_per_gib: missing", name)
		}
	}

	// tiers check
	tiersMap, ok := raw["tiers"].(map[string]any)
	if !ok || len(tiersMap) == 0 {
		return fmt.Errorf("tiers: must be non-empty object")
	}
	reqTierKeys := []string{"media", "ec_k", "ec_m", "storage_per_gib_day", "get_per_1000", "put_per_1000", "min_billable_bytes", "latency_ms"}
	for name, item := range tiersMap {
		if item == nil {
			return fmt.Errorf("tiers.%s: missing", name)
		}
		itemMap, ok := item.(map[string]any)
		if !ok {
			return fmt.Errorf("tiers.%s: must be object", name)
		}
		allowedTierKeys := map[string]bool{
			"media": true, "ec_k": true, "ec_m": true, "storage_per_gib_day": true,
			"get_per_1000": true, "put_per_1000": true, "min_billable_bytes": true,
			"latency_ms": true, "ref_class": true,
		}
		for k := range itemMap {
			if !allowedTierKeys[k] {
				return fmt.Errorf("tiers.%s.%s: unknown key", name, k)
			}
		}
		for _, reqK := range reqTierKeys {
			if val, exists := itemMap[reqK]; !exists || val == nil {
				return fmt.Errorf("tiers.%s.%s: missing", name, reqK)
			}
		}
		medStr, ok := itemMap["media"].(string)
		if !ok || strings.TrimSpace(medStr) == "" {
			return fmt.Errorf("tiers.%s.media: must be non-empty string", name)
		}
	}

	// transitions check
	transSlice, ok := raw["transitions"].([]any)
	if !ok {
		return fmt.Errorf("transitions: must be array")
	}
	reqTransKeys := []string{"from", "to", "kind", "per_1000"}
	for i, item := range transSlice {
		if item == nil {
			return fmt.Errorf("transitions[%d]: missing", i)
		}
		itemMap, ok := item.(map[string]any)
		if !ok {
			return fmt.Errorf("transitions[%d]: must be object", i)
		}
		for k := range itemMap {
			found := false
			for _, rk := range reqTransKeys {
				if k == rk {
					found = true
					break
				}
			}
			if !found {
				return fmt.Errorf("transitions[%d].%s: unknown key", i, k)
			}
		}
		for _, reqK := range reqTransKeys {
			if val, exists := itemMap[reqK]; !exists || val == nil {
				return fmt.Errorf("transitions[%d].%s: missing", i, reqK)
			}
		}
	}

	// evaluation check
	evalMap, ok := raw["evaluation"].(map[string]any)
	if !ok {
		return fmt.Errorf("evaluation: must be object")
	}
	for k := range evalMap {
		if k != "per_job" {
			return fmt.Errorf("evaluation.%s: unknown key", k)
		}
	}
	if val, exists := evalMap["per_job"]; !exists || val == nil {
		return fmt.Errorf("evaluation.per_job: missing")
	}

	// Check integer number bounds
	return checkAllNumbersInteger(raw, "$")
}

func checkAllNumbersInteger(v any, path string) error {
	switch val := v.(type) {
	case json.Number:
		s := string(val)
		if strings.ContainsAny(s, ".eE") {
			return fmt.Errorf("field %s contains non-integer price number %q", path, s)
		}
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil || n < 0 || n > MaxIntPrice {
			return fmt.Errorf("field %s price %s out of bounds [0, %d]", path, s, MaxIntPrice)
		}
		if strings.HasSuffix(path, ".ec_k") && n < 1 {
			return fmt.Errorf("field %s ec_k must be >= 1, got %d", path, n)
		}
	case map[string]any:
		for k, child := range val {
			childPath := path + "." + k
			if path == "$" {
				childPath = k
			}
			if err := checkAllNumbersInteger(child, childPath); err != nil {
				return err
			}
		}
	case []any:
		for i, child := range val {
			if err := checkAllNumbersInteger(child, fmt.Sprintf("%s[%d]", path, i)); err != nil {
				return err
			}
		}
	}
	return nil
}

// ValidateAgainstPolicy checks that cost model tiers match base policy tiers exactly.
func ValidateAgainstPolicy(m *Model, p policy.Policy) error {
	costTiers := make(map[string]bool)
	for k := range m.Tiers {
		costTiers[k] = true
	}
	policyTiers := make(map[string]bool)
	for _, t := range p.Tiers {
		policyTiers[t.StorageClass] = true
	}

	var missing []string
	for k := range policyTiers {
		if !costTiers[k] {
			missing = append(missing, k)
		}
	}
	var extra []string
	for k := range costTiers {
		if !policyTiers[k] {
			extra = append(extra, k)
		}
	}

	if len(missing) > 0 || len(extra) > 0 {
		sort.Strings(missing)
		sort.Strings(extra)
		return fmt.Errorf("cost tiers mismatch with policy: missing %v, extra %v", missing, extra)
	}
	return nil
}

// Validate executes fail-closed checks per §8.5.
func (m *Model) Validate() error {
	if m.Schema != ExpectedSchema {
		return fmt.Errorf("invalid schema %q, expected %q", m.Schema, ExpectedSchema)
	}
	if strings.TrimSpace(m.Unit) == "" {
		return fmt.Errorf("cost 'unit' cannot be empty")
	}
	if len(m.Media) == 0 {
		return fmt.Errorf("cost model must define at least one media type")
	}
	for name, med := range m.Media {
		if med.IOPerGiB < 0 {
			return fmt.Errorf("media %s io_per_gib cannot be negative (%d)", name, med.IOPerGiB)
		}
	}
	if len(m.Tiers) == 0 {
		return fmt.Errorf("cost model must define at least one tier")
	}
	for name, tier := range m.Tiers {
		if _, ok := m.Media[tier.Media]; !ok {
			return fmt.Errorf("tier %s references undefined media %q", name, tier.Media)
		}
		if tier.ECK < 1 {
			return fmt.Errorf("tier %s ec_k must be >= 1, got %d", name, tier.ECK)
		}
		if tier.ECM < 0 {
			return fmt.Errorf("tier %s ec_m must be >= 0, got %d", name, tier.ECM)
		}
		if tier.StoragePerGiBDay < 0 || tier.GetPer1000 < 0 || tier.PutPer1000 < 0 ||
			tier.MinBillableBytes < 0 || tier.LatencyMs < 0 {
			return fmt.Errorf("tier %s has negative cost or latency values", name)
		}
	}

	// Verify transitions: all ordered pairs (from, to) with from != to
	pairMap := make(map[string]bool)
	tierSet := make(map[string]bool)
	for t := range m.Tiers {
		tierSet[t] = true
	}

	for _, tr := range m.Transitions {
		if !tierSet[tr.From] {
			return fmt.Errorf("transition references unknown from tier %q", tr.From)
		}
		if !tierSet[tr.To] {
			return fmt.Errorf("transition references unknown to tier %q", tr.To)
		}
		if tr.From == tr.To {
			return fmt.Errorf("transition from and to cannot be identical: %s->%s", tr.From, tr.To)
		}
		if tr.Kind != "lifecycle" && tr.Kind != "copy" {
			return fmt.Errorf("transition kind must be 'lifecycle' or 'copy', got %q", tr.Kind)
		}
		if tr.Per1000 < 0 {
			return fmt.Errorf("transition %s->%s per_1000 cannot be negative (%d)", tr.From, tr.To, tr.Per1000)
		}
		key := tr.From + "->" + tr.To
		if pairMap[key] {
			return fmt.Errorf("duplicate transition pair: %s", key)
		}
		pairMap[key] = true
	}

	expectedPairs := len(m.Tiers) * (len(m.Tiers) - 1)
	if len(m.Transitions) != expectedPairs {
		return fmt.Errorf("expected %d transition pairs for %d tiers, got %d", expectedPairs, len(m.Tiers), len(m.Transitions))
	}

	if m.Evaluation.PerJob < 0 {
		return fmt.Errorf("evaluation per_job cannot be negative (%d)", m.Evaluation.PerJob)
	}

	return nil
}

func (m *Model) initDerived() {
	m.readPerGiB = make(map[string]float64)
	m.writePerGiB = make(map[string]float64)
	m.transPer1000 = make(map[string]map[string]int64)

	for name, tier := range m.Tiers {
		media := m.Media[tier.Media]
		ioCost := float64(media.IOPerGiB)
		m.readPerGiB[name] = ioCost * 1.0
		m.writePerGiB[name] = ioCost * float64(tier.ECK+tier.ECM) / float64(tier.ECK)
		m.transPer1000[name] = make(map[string]int64)
	}

	for _, tr := range m.Transitions {
		m.transPer1000[tr.From][tr.To] = tr.Per1000
	}
}

// ReadPerGiB returns physical read cost in cu per GiB logic.
func (m *Model) ReadPerGiB(tier string) float64 {
	return m.readPerGiB[tier]
}

// WritePerGiB returns physical write cost in cu per GiB logic.
func (m *Model) WritePerGiB(tier string) float64 {
	return m.writePerGiB[tier]
}

// StorageCost computes daily storage cost for an object of given size in tier.
// Formula: B_t * day_t where B_t = max(size, min_billable_bytes) / 2^30.
func (m *Model) StorageCost(sizeBytes int64, tier string) float64 {
	t, ok := m.Tiers[tier]
	if !ok {
		return 0
	}
	billable := sizeBytes
	if t.MinBillableBytes > billable {
		billable = t.MinBillableBytes
	}
	b := float64(billable) / GiBBytes
	return b * float64(t.StoragePerGiBDay)
}

// AccessCost computes access cost for a given number of accesses to an object of sizeBytes.
// Formula: Y * (get_per_1000 / 1000 + (size / 2^30) * read_per_gib).
func (m *Model) AccessCost(sizeBytes int64, tier string, count uint32) float64 {
	if count == 0 {
		return 0
	}
	t, ok := m.Tiers[tier]
	if !ok {
		return 0
	}
	g := float64(sizeBytes) / GiBBytes
	perAccess := (float64(t.GetPer1000) / 1000.0) + (g * m.readPerGiB[tier])
	return float64(count) * perAccess
}

// DayCost computes combined storage and access cost for a single day.
func (m *Model) DayCost(sizeBytes int64, tier string, count uint32) float64 {
	return m.StorageCost(sizeBytes, tier) + m.AccessCost(sizeBytes, tier, count)
}

// MoveCost computes transition cost from tier a to tier b for an object of sizeBytes.
// Formula: per_1000[a->b] / 1000 + (size / 2^30) * (read_per_gib[a] + write_per_gib[b]).
func (m *Model) MoveCost(sizeBytes int64, fromTier, toTier string) float64 {
	if fromTier == toTier {
		return 0
	}
	per1000 := m.transPer1000[fromTier][toTier]
	fixed := float64(per1000) / 1000.0
	g := float64(sizeBytes) / GiBBytes
	ioCost := g * (m.readPerGiB[fromTier] + m.writePerGiB[toTier])
	return fixed + ioCost
}

// PaybackRow represents an entry in the transition fee and payback period table (§8.4).
type PaybackRow struct {
	SizeBytes      int64   `json:"size_bytes"`
	SizeLabel      string  `json:"size_label"`
	FromTier       string  `json:"from_tier"`
	ToTier         string  `json:"to_tier"`
	MoveCost       float64 `json:"move_cost"`
	MoveCostPerGiB float64 `json:"move_cost_per_gib"`
	DailySaving    float64 `json:"daily_saving"`
	PaybackDays    float64 `json:"payback_days"` // math.Inf(1) if DailySaving <= 0
}

// PaybackTable generates the transition cost and payback analysis per §8.4.
func (m *Model) PaybackTable() []PaybackRow {
	sizes := []struct {
		bytes int64
		label string
	}{
		{4 * 1024, "4 KiB"},
		{64 * 1024, "64 KiB"},
		{128 * 1024, "128 KiB"},
		{1024 * 1024, "1 MiB"},
		{16 * 1024 * 1024, "16 MiB"},
		{128 * 1024 * 1024, "128 MiB"},
		{1024 * 1024 * 1024, "1 GiB"},
		{16 * 1024 * 1024 * 1024, "16 GiB"},
	}

	downwardPairs := []struct {
		from string
		to   string
	}{
		{"STANDARD", "COLD"},
		{"STANDARD", "GLACIER"},
		{"COLD", "GLACIER"},
	}

	var rows []PaybackRow
	for _, sz := range sizes {
		for _, pair := range downwardPairs {
			if _, ok := m.Tiers[pair.from]; !ok {
				continue
			}
			if _, ok := m.Tiers[pair.to]; !ok {
				continue
			}
			mvCost := m.MoveCost(sz.bytes, pair.from, pair.to)
			mvPerGiB := mvCost / (float64(sz.bytes) / GiBBytes)
			saving := m.StorageCost(sz.bytes, pair.from) - m.StorageCost(sz.bytes, pair.to)
			payback := math.Inf(1)
			if saving > 0 {
				payback = mvCost / saving
			}
			rows = append(rows, PaybackRow{
				SizeBytes:      sz.bytes,
				SizeLabel:      sz.label,
				FromTier:       pair.from,
				ToTier:         pair.to,
				MoveCost:       mvCost,
				MoveCostPerGiB: mvPerGiB,
				DailySaving:    saving,
				PaybackDays:    payback,
			})
		}
	}
	return rows
}
