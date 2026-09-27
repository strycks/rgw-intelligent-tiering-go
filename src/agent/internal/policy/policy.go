// Package policy implements tier classification, schedule projection, and transition decision logic.
// Spec: docs/PLANS/agent/PLAN_v1.md §10
// Invariant: Tiers are ordered strictly hot-to-cold; last tier min_score is always 0.
// Boundary: Pure policy evaluation; does not issue RPCs or alter RADOS state.

package policy

import (
	"errors"
	"fmt"
	"math"
	"strings"

	tp "github.com/strycks/rgw-tiering-transition/protocol"
)

var (
	ErrInvalidPolicy = errors.New("invalid tiering policy")
	ErrOverflow      = errors.New("day index overflow")
)

// Tier defines a storage class tier boundary.
type Tier struct {
	StorageClass string   `json:"storage_class"`
	AlsoMatches  []string `json:"also_matches"`
	MinScore     float64  `json:"min_score"`
}

// Policy specifies rules for EWMA classification and scheduling.
type Policy struct {
	EWMAAlpha          float64 `json:"ewma_alpha"`
	Tiers              []Tier  `json:"tiers"`
	MinObjectSizeBytes int64   `json:"min_object_size_bytes"`
	DeferDays          int64   `json:"defer_days"`
	MaxEvalHorizonDays int64   `json:"max_eval_horizon_days"`
}

func isValidASCIIPrintable(s string) bool {
	if len(s) < 1 || len(s) > 128 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < 0x21 || c > 0x7E {
			return false
		}
	}
	return true
}

// Validate verifies strict policy constraints (§10.2).
func Validate(p Policy) error {
	return p.Validate()
}

func (p Policy) Validate() error {
	if p.EWMAAlpha <= 0 || p.EWMAAlpha >= 1 || math.IsNaN(p.EWMAAlpha) || math.IsInf(p.EWMAAlpha, 0) {
		return fmt.Errorf("%w: ewma_alpha (%v) must be in (0, 1)", ErrInvalidPolicy, p.EWMAAlpha)
	}

	nTiers := len(p.Tiers)
	if nTiers < 1 || nTiers > 8 {
		return fmt.Errorf("%w: tier count (%d) must be in [1, 8]", ErrInvalidPolicy, nTiers)
	}

	seenClasses := make(map[string]struct{})

	for i := 0; i < nTiers; i++ {
		t := p.Tiers[i]
		if math.IsNaN(t.MinScore) || math.IsInf(t.MinScore, 0) {
			return fmt.Errorf("%w: tier %d min_score is not finite", ErrInvalidPolicy, i)
		}

		if i == nTiers-1 {
			if t.MinScore != 0 {
				return fmt.Errorf("%w: last tier min_score (%v) must be 0", ErrInvalidPolicy, t.MinScore)
			}
		} else {
			if t.MinScore <= 0 {
				return fmt.Errorf("%w: tier %d min_score (%v) must be > 0", ErrInvalidPolicy, i, t.MinScore)
			}
			if t.MinScore <= p.Tiers[i+1].MinScore {
				return fmt.Errorf("%w: tier %d min_score (%v) must be strictly greater than tier %d (%v)",
					ErrInvalidPolicy, i, t.MinScore, i+1, p.Tiers[i+1].MinScore)
			}
		}

		if !isValidASCIIPrintable(t.StorageClass) {
			return fmt.Errorf("%w: invalid storage_class %q", ErrInvalidPolicy, t.StorageClass)
		}
		if _, exists := seenClasses[t.StorageClass]; exists {
			return fmt.Errorf("%w: duplicate storage_class %q", ErrInvalidPolicy, t.StorageClass)
		}
		seenClasses[t.StorageClass] = struct{}{}

		for _, m := range t.AlsoMatches {
			if !isValidASCIIPrintable(m) {
				return fmt.Errorf("%w: invalid also_matches %q", ErrInvalidPolicy, m)
			}
			if _, exists := seenClasses[m]; exists {
				return fmt.Errorf("%w: duplicate class in also_matches %q", ErrInvalidPolicy, m)
			}
			seenClasses[m] = struct{}{}
		}
	}

	if p.MinObjectSizeBytes < 0 {
		return fmt.Errorf("%w: min_object_size_bytes must be >= 0", ErrInvalidPolicy)
	}
	if p.DeferDays < 1 || p.DeferDays > 3650 {
		return fmt.Errorf("%w: defer_days (%d) must be in [1, 3650]", ErrInvalidPolicy, p.DeferDays)
	}
	if p.MaxEvalHorizonDays < 1 || p.MaxEvalHorizonDays > 36500 {
		return fmt.Errorf("%w: max_eval_horizon_days (%d) must be in [1, 36500]", ErrInvalidPolicy, p.MaxEvalHorizonDays)
	}

	return nil
}

// TierOf returns the index of the tier matching storage class c, or -1 if unknown (§10.3).
// If c is empty, it canonicalizes to "STANDARD".
func (p Policy) TierOf(c string) int {
	if c == "" {
		c = "STANDARD"
	}
	for i, t := range p.Tiers {
		if t.StorageClass == c {
			return i
		}
		for _, m := range t.AlsoMatches {
			if m == c {
				return i
			}
		}
	}
	return -1
}

// Desired returns the index of the highest temperature tier for which score S >= min_score (§10.3).
// Since the last tier min_score is 0, this is guaranteed to return a valid index for any S >= 0.
func (p Policy) Desired(s float64) int {
	for i, t := range p.Tiers {
		if s >= t.MinScore {
			return i
		}
	}
	return len(p.Tiers) - 1
}

// NextEvalDay calculates the next evaluation day index (§10.4).
// Returns -1 if no further schedule is needed (last tier), or today + k.
func (p Policy) NextEvalDay(s float64, tierIdx int, today int64) (int64, error) {
	if tierIdx < 0 || tierIdx >= len(p.Tiers) {
		return 0, ErrInvalidPolicy
	}
	theta := p.Tiers[tierIdx].MinScore
	if theta == 0 {
		return -1, nil
	}
	if s < theta {
		return today + 1, nil
	}

	alpha := p.EWMAAlpha
	// k = max(1, ceil(ln(theta / s) / ln(1 - alpha)))
	// Since s >= theta > 0 and 0 < alpha < 1, ln(1 - alpha) < 0
	lnRatio := math.Log(theta / s)
	lnDecay := math.Log(1.0 - alpha)
	rawK := math.Ceil(lnRatio / lnDecay)
	k := int64(rawK)
	if k < 1 {
		k = 1
	}

	// Invariant: k is smallest integer >= 1 such that s * (1 - alpha)^k < theta (strict)
	for s*math.Pow(1.0-alpha, float64(k)) >= theta {
		k++
	}
	for k > 1 && s*math.Pow(1.0-alpha, float64(k-1)) < theta {
		k--
	}

	if k > p.MaxEvalHorizonDays {
		k = p.MaxEvalHorizonDays
	}

	// Check int64 overflow
	if today > math.MaxInt64-k {
		return 0, ErrOverflow
	}

	return today + k, nil
}

// ActionType distinguishes between policy decision paths.
type ActionType int

const (
	ActionRecalc ActionType = iota
	ActionTransition
)

// Decision captures the outcome of policy evaluation for an object.
type Decision struct {
	Action        ActionType
	Target        string
	NextEvalDay   int64
	BlockedReason string
	CurTier       int
	WantTier      int
}

// Decide evaluates transition conditions per PLAN_v1 §10.5.
func (p Policy) Decide(s float64, resp tp.Response, key string, today int64) (Decision, error) {
	cur := p.TierOf(resp.StorageClass)
	want := p.Desired(s)

	if cur == -1 {
		next := today + p.DeferDays
		return Decision{
			Action:        ActionRecalc,
			NextEvalDay:   next,
			BlockedReason: "unknown_storage_class",
			CurTier:       cur,
			WantTier:      want,
		}, nil
	}

	need := (cur != want)
	if !need {
		next, err := p.NextEvalDay(s, cur, today)
		if err != nil {
			return Decision{}, err
		}
		return Decision{
			Action:      ActionRecalc,
			NextEvalDay: next,
			CurTier:     cur,
			WantTier:    want,
		}, nil
	}

	// need == true: check blocks in strict order: too_small, no_id_tag, null_noncurrent
	var blockedReason string
	isCurrent := (resp.SnapshotFlags & tp.SnapshotIsCurrent) != 0
	hasIDTagReal := (resp.SnapshotFlags & tp.SnapshotIDTagReal) != 0
	isVersionedKey := strings.Contains(key, "\xff")

	if int64(resp.Size) < p.MinObjectSizeBytes {
		blockedReason = "too_small"
	} else if !hasIDTagReal {
		blockedReason = "no_id_tag"
	} else if !isCurrent && !isVersionedKey {
		blockedReason = "null_noncurrent"
	}

	if blockedReason != "" {
		next := today + p.DeferDays
		return Decision{
			Action:        ActionRecalc,
			NextEvalDay:   next,
			BlockedReason: blockedReason,
			CurTier:       cur,
			WantTier:      want,
		}, nil
	}

	return Decision{
		Action:   ActionTransition,
		Target:   p.Tiers[want].StorageClass,
		CurTier:  cur,
		WantTier: want,
	}, nil
}
