// SPDX-License-Identifier: LGPL-2.1-or-later

// Package gen implements statistical distributions and random variable sampling.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §7.2
// Key Invariant: Deterministic Poisson, Lognormal, and Pareto sampling via math/rand/v2 PCG.
// Boundary: Mathematical distribution algorithms used by synthetic trace generation.

package gen

import (
	"math"
	"math/rand/v2"
)

// SamplePoisson draws a sample from Poisson(lambda).
// Uses Knuth for lambda < 30 and PTRS (Hörmann 1993) for lambda >= 30.
func SamplePoisson(lam float64, rng *rand.Rand) int64 {
	if lam <= 0 {
		return 0
	}
	if lam < 30.0 {
		// Knuth's algorithm
		L := math.Exp(-lam)
		k := int64(0)
		p := 1.0
		for {
			k++
			p *= rng.Float64()
			if p <= L {
				return k - 1
			}
		}
	}

	// PTRS (Hörmann 1993)
	smam := lam
	b := 0.931 + 2.53*math.Sqrt(smam)
	a := -0.059 + 0.02483*b
	vr := 0.9277 - 3.6224/(b-2.0)
	alpha := 1.1239 + 1.1328/(b-3.4)

	for {
		u := rng.Float64() - 0.5
		v := rng.Float64()
		us := 0.5 - math.Abs(u)
		k := math.Floor((2.0*a/us+b)*u + smam + 0.43)
		if us >= 0.07 && v <= vr {
			return int64(k)
		}
		if k < 0 || (us < 0.013 && v > us) {
			continue
		}
		lhs := math.Log(v * alpha / (a/(us*us) + b))
		lg, _ := math.Lgamma(k + 1.0)
		rhs := -smam + k*math.Log(smam) - lg
		if lhs <= rhs {
			return int64(k)
		}
	}
}

// SampleLognormal draws from Lognormal(mu, sigma).
func SampleLognormal(mu, sigma float64, rng *rand.Rand) float64 {
	z := rng.NormFloat64()
	return math.Exp(mu + sigma*z)
}

// SamplePareto draws from Pareto(xm, alpha).
func SamplePareto(xm, alpha float64, rng *rand.Rand) float64 {
	u := rng.Float64()
	for u >= 1.0 {
		u = rng.Float64()
	}
	return xm / math.Pow(1.0-u, 1.0/alpha)
}

// SampleGeometric draws a geometric variable with mean >= 1.
func SampleGeometric(mean float64, rng *rand.Rand) int64 {
	if mean <= 1.0 {
		return 1
	}
	p := 1.0 / mean
	u := rng.Float64()
	for u <= 0 || u >= 1.0 {
		u = rng.Float64()
	}
	k := 1 + int64(math.Floor(math.Log(1.0-u)/math.Log(1.0-p)))
	if k < 1 {
		return 1
	}
	return k
}
