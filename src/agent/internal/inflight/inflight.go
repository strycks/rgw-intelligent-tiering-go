// SPDX-License-Identifier: LGPL-2.1-or-later

// Package inflight provides duplicate job suppression for objects currently being evaluated.
// Spec: docs/PLANS/agent/PLAN_v1.md §12.2
// Invariant: At most one worker or queued job exists for a given InflightKey at any moment.
// Boundary: In-memory concurrency guard; does not replace RADOS CAS.

package inflight

import "sync"

// Set tracks currently in-flight job keys.
type Set struct {
	mu   sync.Mutex
	keys map[string]struct{}
}

// NewSet initializes an empty in-flight tracking set.
func NewSet() *Set {
	return &Set{
		keys: make(map[string]struct{}),
	}
}

// TryAdd attempts to mark key as in-flight.
// Returns true if the key was newly added, false if it was already present.
func (s *Set) TryAdd(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.keys[key]; exists {
		return false
	}
	s.keys[key] = struct{}{}
	return true
}

// Remove releases the in-flight key so future jobs for this identity can be scheduled.
func (s *Set) Remove(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.keys, key)
}

// Len returns the current number of in-flight jobs.
func (s *Set) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.keys)
}
