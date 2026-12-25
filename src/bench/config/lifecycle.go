// SPDX-License-Identifier: LGPL-2.1-or-later

package config

import (
	"bytes"
	"encoding/json"
	"io"
	"strings"
)

// LifecycleTransition defines one transition rule: Days and target StorageClass.
type LifecycleTransition struct {
	Days         int    `json:"days"`
	StorageClass string `json:"storage_class"`
}

// LifecycleConfig represents normalized bucket lifecycle configuration.
type LifecycleConfig struct {
	ID          string                `json:"id"`
	Status      string                `json:"status"`
	Prefix      string                `json:"prefix"`
	Transitions []LifecycleTransition `json:"transitions"`
}

type rawLifecycleConfiguration struct {
	Rules []rawLifecycleRule `json:"Rules"`
}

type rawLifecycleRule struct {
	ID          string                    `json:"ID"`
	Status      string                    `json:"Status"`
	Filter      *rawLifecycleFilter       `json:"Filter"`
	Transitions []rawLifecycleTransition  `json:"Transitions"`
}

type rawLifecycleFilter struct {
	Prefix *string `json:"Prefix"`
}

type rawLifecycleTransition struct {
	Days         *int    `json:"Days"`
	StorageClass *string `json:"StorageClass"`
}

// ParseLifecycleConfig parses raw LifecycleConfiguration JSON bytes (AWS S3 CLI shape)
// into the normalized LifecycleConfig struct with strict validation per PLAN_v1 §4.3.
func ParseLifecycleConfig(data []byte, storageClasses []string, targetStorageClass string) (*LifecycleConfig, error) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return nil, NewConfigError("lifecycle config data is empty")
	}

	// 1. Check for any explicit null values.
	var rawCheck any
	decCheck := json.NewDecoder(bytes.NewReader(trimmed))
	if err := decCheck.Decode(&rawCheck); err != nil {
		return nil, NewConfigError("invalid lifecycle config JSON syntax: %w", err)
	}
	if err := checkNoNull(rawCheck, ""); err != nil {
		return nil, NewConfigError("null value rejected in lifecycle config: %w", err)
	}

	// 2. Strict decoding: DisallowUnknownFields and check trailing tokens.
	var raw rawLifecycleConfiguration
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&raw); err != nil {
		return nil, NewConfigError("failed to decode lifecycle config: %w", err)
	}

	var trailing json.RawMessage
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, NewConfigError("trailing tokens found after lifecycle config JSON: %s", string(trailing))
	}

	// 3. Semantic validation per PLAN_v1 §4.3.
	if len(raw.Rules) != 1 {
		return nil, NewConfigError("Rules must contain exactly 1 rule, got %d", len(raw.Rules))
	}
	rule := raw.Rules[0]

	if strings.TrimSpace(rule.ID) == "" {
		return nil, NewConfigError("Rule.ID must not be empty")
	}

	if rule.Status != "Enabled" {
		return nil, NewConfigError("Rule.Status must be \"Enabled\", got %q", rule.Status)
	}

	if rule.Filter == nil || rule.Filter.Prefix == nil || *rule.Filter.Prefix != "" {
		return nil, NewConfigError("Rule.Filter must be exactly {\"Prefix\": \"\"}")
	}

	if len(rule.Transitions) == 0 {
		return nil, NewConfigError("Transitions must contain at least 1 transition")
	}

	if len(storageClasses) == 0 {
		return nil, NewConfigError("storage_classes must not be empty")
	}

	classIndex := make(map[string]int)
	for i, sc := range storageClasses {
		classIndex[sc] = i
	}

	seenClasses := make(map[string]bool)
	res := &LifecycleConfig{
		ID:          rule.ID,
		Status:      rule.Status,
		Prefix:      *rule.Filter.Prefix,
		Transitions: make([]LifecycleTransition, len(rule.Transitions)),
	}

	for i, t := range rule.Transitions {
		if t.Days == nil {
			return nil, NewConfigError("Transitions[%d].Days is required", i)
		}
		if *t.Days < 1 {
			return nil, NewConfigError("Transitions[%d].Days must be integer >= 1, got %d", i, *t.Days)
		}
		if i > 0 && *t.Days <= *rule.Transitions[i-1].Days {
			return nil, NewConfigError("Transitions[%d].Days must strictly increase, got %d <= %d", i, *t.Days, *rule.Transitions[i-1].Days)
		}

		if t.StorageClass == nil {
			return nil, NewConfigError("Transitions[%d].StorageClass is required", i)
		}
		sc := *t.StorageClass
		idx, ok := classIndex[sc]
		if !ok {
			return nil, NewConfigError("Transitions[%d].StorageClass %q is not in storage_classes %v", i, sc, storageClasses)
		}
		if idx == 0 {
			return nil, NewConfigError("Transitions[%d].StorageClass %q cannot be the first storage class %q", i, sc, storageClasses[0])
		}
		if seenClasses[sc] {
			return nil, NewConfigError("Transitions[%d].StorageClass %q is duplicate", i, sc)
		}
		seenClasses[sc] = true

		if i > 0 {
			prevIdx := classIndex[*rule.Transitions[i-1].StorageClass]
			if idx <= prevIdx {
				return nil, NewConfigError("Transitions[%d].StorageClass %q must appear in strictly increasing order of storage_classes", i, sc)
			}
		}

		res.Transitions[i] = LifecycleTransition{
			Days:         *t.Days,
			StorageClass: sc,
		}
	}

	lastSC := res.Transitions[len(res.Transitions)-1].StorageClass
	if lastSC != targetStorageClass {
		return nil, NewConfigError("last transition StorageClass %q must equal target_storage_class %q", lastSC, targetStorageClass)
	}

	return res, nil
}
