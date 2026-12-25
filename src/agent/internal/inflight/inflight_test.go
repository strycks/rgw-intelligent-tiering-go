// SPDX-License-Identifier: LGPL-2.1-or-later

package inflight

import "testing"

func TestInflightSet(t *testing.T) {
	s := NewSet()

	if !s.TryAdd("k1") {
		t.Fatalf("first TryAdd(k1) failed")
	}
	if s.TryAdd("k1") {
		t.Fatalf("second TryAdd(k1) succeeded, expected collision")
	}
	if !s.TryAdd("k2") {
		t.Fatalf("TryAdd(k2) failed")
	}
	if s.Len() != 2 {
		t.Fatalf("s.Len() = %d; want 2", s.Len())
	}

	s.Remove("k1")
	if s.Len() != 1 {
		t.Fatalf("s.Len() = %d after Remove; want 1", s.Len())
	}
	if !s.TryAdd("k1") {
		t.Fatalf("TryAdd(k1) failed after removal")
	}
}
