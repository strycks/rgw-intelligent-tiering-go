// SPDX-License-Identifier: LGPL-2.1-or-later

package ewma

import (
	"errors"
	"math"
	"testing"
)

// U-EW-01: Update(2, 5, 3, 0.5) == 2.75 exactly
func TestU_EW_01(t *testing.T) {
	got, err := Update(2.0, 5, 3, 0.5)
	if err != nil {
		t.Fatalf("Update(2, 5, 3, 0.5) error: %v", err)
	}
	if got != 2.75 {
		t.Fatalf("Update(2, 5, 3, 0.5) = %v; want 2.75", got)
	}
}

// U-EW-02: Update(3, 0, 1000000, 0.5) == 0
func TestU_EW_02(t *testing.T) {
	got, err := Update(3.0, 0, 1000000, 0.5)
	if err != nil {
		t.Fatalf("Update(3, 0, 1000000, 0.5) error: %v", err)
	}
	if got != 0.0 {
		t.Fatalf("Update(3, 0, 1000000, 0.5) = %v; want 0.0", got)
	}
}

func TestEWMAValidation(t *testing.T) {
	// k < 1
	if _, err := Update(2.0, 5, 0, 0.5); !errors.Is(err, ErrInvalidParam) {
		t.Errorf("expected ErrInvalidParam for k = 0, got %v", err)
	}
	// delta < 0
	if _, err := Update(2.0, -1, 1, 0.5); !errors.Is(err, ErrInvalidParam) {
		t.Errorf("expected ErrInvalidParam for delta < 0, got %v", err)
	}
	// alpha <= 0
	if _, err := Update(2.0, 5, 1, 0.0); !errors.Is(err, ErrInvalidParam) {
		t.Errorf("expected ErrInvalidParam for alpha = 0.0, got %v", err)
	}
	// alpha >= 1
	if _, err := Update(2.0, 5, 1, 1.0); !errors.Is(err, ErrInvalidParam) {
		t.Errorf("expected ErrInvalidParam for alpha = 1.0, got %v", err)
	}
	// alpha NaN
	if _, err := Update(2.0, 5, 1, math.NaN()); !errors.Is(err, ErrInvalidParam) {
		t.Errorf("expected ErrInvalidParam for alpha NaN, got %v", err)
	}
	// prev < 0
	if _, err := Update(-1.0, 5, 1, 0.5); !errors.Is(err, ErrInvalidParam) {
		t.Errorf("expected ErrInvalidParam for prev < 0, got %v", err)
	}
}
