// SPDX-License-Identifier: LGPL-2.1-or-later

// Package ewma implements the discrete Exponentially Weighted Moving Average (EWMA) algorithm.
// Spec: docs/PLANS/agent/PLAN_v1.md §10.1
// Invariant: Score is always non-negative and finite; score decay strictly respects elapsed day intervals k.
// Boundary: Pure mathematical function; does not persist state or schedule jobs.

package ewma

import (
	"errors"
	"math"
)

// ErrScoreInvalid indicates the computed score is NaN, infinite, or negative.
var ErrScoreInvalid = errors.New("invalid ewma score")

// ErrInvalidParam indicates input arguments violated parameter bounds.
var ErrInvalidParam = errors.New("invalid ewma parameter")

// Update calculates the new discrete EWMA score:
// S_n = alpha * delta + (1 - alpha)^k * prev
// Inputs:
// - prev >= 0, finite
// - delta >= 0
// - k >= 1
// - 0 < alpha < 1, finite
func Update(prev float64, delta int64, k int64, alpha float64) (float64, error) {
	if k < 1 {
		return 0, ErrInvalidParam
	}
	if delta < 0 {
		return 0, ErrInvalidParam
	}
	if alpha <= 0 || alpha >= 1 || math.IsNaN(alpha) || math.IsInf(alpha, 0) {
		return 0, ErrInvalidParam
	}
	if prev < 0 || math.IsNaN(prev) || math.IsInf(prev, 0) {
		return 0, ErrInvalidParam
	}

	decay := math.Pow(1.0-alpha, float64(k))
	s := alpha*float64(delta) + decay*prev

	if math.IsNaN(s) || math.IsInf(s, 0) || s < 0 {
		return 0, ErrScoreInvalid
	}

	return s, nil
}
