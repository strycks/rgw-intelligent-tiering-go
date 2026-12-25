// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: In-memory fake RADOS store implementations for agent unit testing.
// Spec reference: PLAN_v1.md section 4.1, section 8.1, section 8.3, section 21.1 (U-CAS-F); docs/PLANS/agent/FIX_v3.md §5.7; docs/PLANS/sched-recon/PLAN_v1.md §4.2, §6.1; docs/PLANS/sched-scale/PLAN_v1.md §4.3.
// Key Invariant: Replicates Ceph OMAP semantics and strict CAS comparison (E6-E8).
// Boundary: In-memory only; no network or librados cgo dependencies.

package store

import (
	"bytes"
	"context"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/strycks/rgw-tiering-ingress/protocol"
)

// FakeStateStore implements StateStore in-memory with strict CAS semantics (E5-E8).
type FakeStateStore struct {
	mu   sync.Mutex
	data map[string]map[string][]byte // oid -> key -> val

	readCalls      int
	readPageCalls  int
	casCalls       int
	casDeleteCalls int
	removeOIDCalls int
	listOIDsCalls  int

	// Fault injection hooks for unit tests per FIX_v1 section 6.2
	NextCASError       error
	NextReadError      error
	NextReadPageError  error
	NextCASDeleteError error
	NextRemoveOIDError error
	ReadHook           func(n int, oid, key string) error
	ReadPageHook       func(n int, oid, startAfter string, max int) error
	CASHook            func(n int, oid, key string, old, new []byte) error
	CASDeleteHook      func(n int, oid, key string, old []byte) error
	RemoveOIDHook      func(n int, oid string) error
	ListHook           func(n int) error
}

func NewFakeStateStore() *FakeStateStore {
	return &FakeStateStore{
		data: make(map[string]map[string][]byte),
	}
}

func (s *FakeStateStore) ReadCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readCalls
}

func (s *FakeStateStore) ReadPageCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readPageCalls
}

func (s *FakeStateStore) CASCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.casCalls
}

func (s *FakeStateStore) CASDeleteCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.casDeleteCalls
}

func (s *FakeStateStore) RemoveOIDCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.removeOIDCalls
}

func (s *FakeStateStore) Set(oid, key string, val []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	omap, ok := s.data[oid]
	if !ok {
		omap = make(map[string][]byte)
		s.data[oid] = omap
	}
	cp := make([]byte, len(val))
	copy(cp, val)
	omap[key] = cp
}

func (s *FakeStateStore) Delete(oid, key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if omap, ok := s.data[oid]; ok {
		delete(omap, key)
	}
}

func (s *FakeStateStore) Read(ctx context.Context, oid, key string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	s.mu.Lock()
	s.readCalls++
	n := s.readCalls
	hook := s.ReadHook
	nextErr := s.NextReadError
	s.NextReadError = nil
	s.mu.Unlock()

	if hook != nil {
		if err := hook(n, oid, key); err != nil {
			return nil, err
		}
	}
	if nextErr != nil {
		return nil, nextErr
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	omap, ok := s.data[oid]
	if !ok {
		return nil, nil // absent
	}
	val, ok := omap[key]
	if !ok {
		return nil, nil // absent
	}
	cp := make([]byte, len(val))
	copy(cp, val)
	return cp, nil
}

func (s *FakeStateStore) ReadPage(ctx context.Context, oid, startAfter string, max int) ([]KV, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}

	s.mu.Lock()
	s.readPageCalls++
	n := s.readPageCalls
	hook := s.ReadPageHook
	nextErr := s.NextReadPageError
	s.NextReadPageError = nil

	if hook != nil {
		s.mu.Unlock()
		if err := hook(n, oid, startAfter, max); err != nil {
			return nil, false, err
		}
		s.mu.Lock()
	}
	if nextErr != nil {
		s.mu.Unlock()
		return nil, false, nextErr
	}
	defer s.mu.Unlock()

	omap, ok := s.data[oid]
	if !ok || len(omap) == 0 {
		return nil, false, nil
	}

	var allKeys []string
	for k := range omap {
		if startAfter == "" || k > startAfter {
			allKeys = append(allKeys, k)
		}
	}
	sort.Strings(allKeys)

	limit := len(allKeys)
	more := false
	if limit > max {
		limit = max
		more = true
	}

	res := make([]KV, 0, limit)
	for i := 0; i < limit; i++ {
		k := allKeys[i]
		val := omap[k]
		cp := make([]byte, len(val))
		copy(cp, val)
		res = append(res, KV{Key: k, Val: cp})
	}
	return res, more, nil
}

func (s *FakeStateStore) CAS(ctx context.Context, oid, key string, old, new []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	s.casCalls++
	n := s.casCalls
	hook := s.CASHook
	nextErr := s.NextCASError
	s.NextCASError = nil
	s.mu.Unlock()

	if hook != nil {
		if err := hook(n, oid, key, old, new); err != nil {
			return err
		}
	}
	if nextErr != nil {
		return nextErr
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	omap, exists := s.data[oid]
	if !exists {
		// Object absent:
		// len(old) == 0: create object (CreateIdempotent), set key -> nil (E5)
		if len(old) == 0 {
			omap = make(map[string][]byte)
			s.data[oid] = omap
			newCp := make([]byte, len(new))
			copy(newCp, new)
			omap[key] = newCp
			return nil
		}
		// Object absent, old non-empty: ErrObjectNotFound (E6)
		return ErrObjectNotFound
	}

	// Object present:
	// key absent is treated as empty byte slice
	current, keyPresent := omap[key]
	var currentBytes []byte
	if keyPresent {
		currentBytes = current
	}

	// Values must match exactly (E7 vs E8)
	if !bytes.Equal(currentBytes, old) {
		return ErrCASConflict
	}

	newCp := make([]byte, len(new))
	copy(newCp, new)
	omap[key] = newCp
	return nil
}

func (s *FakeStateStore) CASDelete(ctx context.Context, oid, key string, old []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	s.casDeleteCalls++
	n := s.casDeleteCalls
	hook := s.CASDeleteHook
	nextErr := s.NextCASDeleteError
	s.NextCASDeleteError = nil
	s.mu.Unlock()

	if hook != nil {
		if err := hook(n, oid, key, old); err != nil {
			return err
		}
	}
	if nextErr != nil {
		return nextErr
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	omap, exists := s.data[oid]
	if !exists {
		return ErrObjectNotFound
	}

	current, keyPresent := omap[key]
	var currentBytes []byte
	if keyPresent {
		currentBytes = current
	}

	if !bytes.Equal(currentBytes, old) {
		return ErrCASConflict
	}

	delete(omap, key)
	return nil
}

func (s *FakeStateStore) RemoveOID(ctx context.Context, oid string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	s.removeOIDCalls++
	n := s.removeOIDCalls
	hook := s.RemoveOIDHook
	nextErr := s.NextRemoveOIDError
	s.NextRemoveOIDError = nil
	s.mu.Unlock()

	if hook != nil {
		if err := hook(n, oid); err != nil {
			return err
		}
	}
	if nextErr != nil {
		return nextErr
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.data, oid)
	return nil
}

func (s *FakeStateStore) OIDs() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	oids := make([]string, 0, len(s.data))
	for oid := range s.data {
		oids = append(oids, oid)
	}
	sort.Strings(oids)
	return oids
}

func (s *FakeStateStore) ListOIDsCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.listOIDsCalls
}

func (s *FakeStateStore) CreateOID(oid string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.data[oid]; !ok {
		s.data[oid] = make(map[string][]byte)
	}
}

func (s *FakeStateStore) ListOIDs(ctx context.Context, fn func(oid string) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	s.listOIDsCalls++
	n := s.listOIDsCalls
	hook := s.ListHook
	oids := make([]string, 0, len(s.data))
	for oid := range s.data {
		oids = append(oids, oid)
	}
	sort.Strings(oids)
	s.mu.Unlock()

	if hook != nil {
		if err := hook(n); err != nil {
			return err
		}
	}

	for _, oid := range oids {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := fn(oid); err != nil {
			return err
		}
	}
	return nil
}

// FakeScheduleStore implements ScheduleStore in-memory.
type FakeScheduleStore struct {
	mu       sync.Mutex
	dataMu   *sync.Mutex
	data     map[string]map[string]struct{} // oid -> key -> struct{}
	versions map[string]uint64              // oid -> version (PLAN_v1 §4.3)

	listCalls      int
	readPageCalls  int
	insertCalls    int
	deleteKeyCalls int
	removeOIDCalls int
	hasKeyCalls    int

	ListHook      func(n int) error
	ReadPageHook  func(n int, oid, startAfter string, max int) error
	InsertHook    func(n int, oid, key string) error
	DeleteKeyHook func(n int, oid, key string) error
	RemoveOIDHook func(n int, oid string) error
	HasKeyHook    func(n int, oid, key string) error

	NextListError      error
	NextReadPageError  error
	NextInsertError    error
	NextRemoveOIDError error
	NextDeleteKeyError error
	NextHasKeyError    error
}

func NewFakeScheduleStore() *FakeScheduleStore {
	return &FakeScheduleStore{
		data:     make(map[string]map[string]struct{}),
		versions: make(map[string]uint64),
		dataMu:   &sync.Mutex{},
	}
}

// ShareDataFrom configures s to share underlying OMAP data and versions with other.
func (s *FakeScheduleStore) ShareDataFrom(other *FakeScheduleStore) {
	s.mu.Lock()
	defer s.mu.Unlock()
	other.mu.Lock()
	defer other.mu.Unlock()
	s.data = other.data
	s.versions = other.versions
	s.dataMu = other.dataMu
}

func (s *FakeScheduleStore) ListCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.listCalls
}

func (s *FakeScheduleStore) ReadPageCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readPageCalls
}

func (s *FakeScheduleStore) InsertCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.insertCalls
}

func (s *FakeScheduleStore) DeleteKeyCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.deleteKeyCalls
}

func (s *FakeScheduleStore) RemoveOIDCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.removeOIDCalls
}

func (s *FakeScheduleStore) HasKeyCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hasKeyCalls
}

func (s *FakeScheduleStore) ListOIDs(ctx context.Context, fn func(oid string) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	s.listCalls++
	n := s.listCalls
	hook := s.ListHook
	nextErr := s.NextListError
	s.NextListError = nil

	s.dataMu.Lock()
	var oids []string
	for oid := range s.data {
		oids = append(oids, oid)
	}
	s.dataMu.Unlock()
	s.mu.Unlock()

	if hook != nil {
		if err := hook(n); err != nil {
			return err
		}
	}
	if nextErr != nil {
		return nextErr
	}

	for _, oid := range oids {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := fn(oid); err != nil {
			return err
		}
	}
	return nil
}

func (s *FakeScheduleStore) ReadPage(ctx context.Context, oid, startAfter string, max int) (keys []string, more bool, err error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}

	s.mu.Lock()
	s.readPageCalls++
	n := s.readPageCalls
	hook := s.ReadPageHook
	nextErr := s.NextReadPageError
	s.NextReadPageError = nil

	if hook != nil {
		s.mu.Unlock()
		if err := hook(n, oid, startAfter, max); err != nil {
			return nil, false, err
		}
		s.mu.Lock()
	}
	if nextErr != nil {
		s.mu.Unlock()
		return nil, false, nextErr
	}
	defer s.mu.Unlock()

	s.dataMu.Lock()
	omap, ok := s.data[oid]
	if !ok || len(omap) == 0 {
		s.dataMu.Unlock()
		return nil, false, nil
	}

	var allKeys []string
	for k := range omap {
		if startAfter == "" || k > startAfter {
			allKeys = append(allKeys, k)
		}
	}
	s.dataMu.Unlock()
	sort.Strings(allKeys)

	if len(allKeys) <= max {
		return allKeys, false, nil
	}
	return allKeys[:max], true, nil
}

func (s *FakeScheduleStore) Insert(ctx context.Context, oid, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	s.insertCalls++
	n := s.insertCalls
	hook := s.InsertHook
	nextErr := s.NextInsertError
	s.NextInsertError = nil
	s.mu.Unlock()

	if hook != nil {
		if err := hook(n, oid, key); err != nil {
			return err
		}
	}
	if nextErr != nil {
		return nextErr
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.dataMu.Lock()
	omap, ok := s.data[oid]
	if !ok {
		omap = make(map[string]struct{})
		s.data[oid] = omap
		s.versions[oid] = 1
	} else {
		s.versions[oid]++
	}
	omap[key] = struct{}{}
	s.dataMu.Unlock()
	return nil
}

func (s *FakeScheduleStore) DeleteKey(ctx context.Context, oid, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	s.deleteKeyCalls++
	n := s.deleteKeyCalls
	hook := s.DeleteKeyHook
	nextErr := s.NextDeleteKeyError
	s.NextDeleteKeyError = nil
	s.mu.Unlock()

	if hook != nil {
		if err := hook(n, oid, key); err != nil {
			return err
		}
	}
	if nextErr != nil {
		return nextErr
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.dataMu.Lock()
	omap, ok := s.data[oid]
	if !ok {
		s.dataMu.Unlock()
		return nil
	}
	s.versions[oid]++
	delete(omap, key)
	s.dataMu.Unlock()
	return nil
}

func (s *FakeScheduleStore) RemoveOID(ctx context.Context, oid string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	s.removeOIDCalls++
	n := s.removeOIDCalls
	hook := s.RemoveOIDHook
	nextErr := s.NextRemoveOIDError
	s.NextRemoveOIDError = nil
	s.mu.Unlock()

	if hook != nil {
		if err := hook(n, oid); err != nil {
			return err
		}
	}
	if nextErr != nil {
		return nextErr
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.dataMu.Lock()
	delete(s.data, oid)
	delete(s.versions, oid)
	s.dataMu.Unlock()
	return nil
}

func (s *FakeScheduleStore) HasKey(ctx context.Context, oid, key string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}

	s.mu.Lock()
	s.hasKeyCalls++
	n := s.hasKeyCalls
	hook := s.HasKeyHook
	nextErr := s.NextHasKeyError
	s.NextHasKeyError = nil
	s.mu.Unlock()

	if hook != nil {
		if err := hook(n, oid, key); err != nil {
			return false, err
		}
	}
	if nextErr != nil {
		return false, nextErr
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.dataMu.Lock()
	omap, ok := s.data[oid]
	if !ok {
		s.dataMu.Unlock()
		return false, nil
	}
	_, has := omap[key]
	s.dataMu.Unlock()
	return has, nil
}

func (s *FakeScheduleStore) ReadPageVersioned(ctx context.Context, oid, startAfter string, max int) (keys []string, more bool, ver uint64, err error) {
	if err := ctx.Err(); err != nil {
		return nil, false, 0, err
	}

	s.mu.Lock()
	s.readPageCalls++
	n := s.readPageCalls
	hook := s.ReadPageHook
	nextErr := s.NextReadPageError
	s.NextReadPageError = nil

	if hook != nil {
		s.mu.Unlock()
		if err := hook(n, oid, startAfter, max); err != nil {
			return nil, false, 0, err
		}
		s.mu.Lock()
	}
	if nextErr != nil {
		s.mu.Unlock()
		return nil, false, 0, nextErr
	}
	defer s.mu.Unlock()

	s.dataMu.Lock()
	omap, ok := s.data[oid]
	if !ok {
		s.dataMu.Unlock()
		return nil, false, 0, nil
	}
	ver = s.versions[oid]
	if len(omap) == 0 {
		s.dataMu.Unlock()
		return nil, false, ver, nil
	}

	var allKeys []string
	for k := range omap {
		if startAfter == "" || k > startAfter {
			allKeys = append(allKeys, k)
		}
	}
	s.dataMu.Unlock()
	sort.Strings(allKeys)

	if len(allKeys) <= max {
		return allKeys, false, ver, nil
	}
	return allKeys[:max], true, ver, nil
}

func (s *FakeScheduleStore) RemoveOIDIfVersion(ctx context.Context, oid string, ver uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	s.removeOIDCalls++
	n := s.removeOIDCalls
	hook := s.RemoveOIDHook
	nextErr := s.NextRemoveOIDError
	s.NextRemoveOIDError = nil
	s.mu.Unlock()

	if hook != nil {
		if err := hook(n, oid); err != nil {
			return err
		}
	}
	if nextErr != nil {
		return nextErr
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.dataMu.Lock()
	_, ok := s.data[oid]
	if !ok {
		s.dataMu.Unlock()
		return nil
	}
	if s.versions[oid] != ver {
		s.dataMu.Unlock()
		return ErrVersionMismatch
	}

	delete(s.data, oid)
	delete(s.versions, oid)
	s.dataMu.Unlock()
	return nil
}

// FakeCounterStore implements CounterStore in-memory.
type FakeCounterStore struct {
	mu             sync.Mutex
	data           map[string]map[string]string // oid -> key -> string (decimal)
	readCalls      int
	readRawCalls   int
	readPageCalls  int
	cmpDeleteCalls int
	removeOIDCalls int

	ReadHook      func(n int, oid, key string) error
	ReadRawHook   func(n int, oid, key string) error
	ReadPageHook  func(n int, oid, startAfter string, max int) error
	CmpDeleteHook func(n int, oid, key string, expected []byte) error
	RemoveOIDHook func(n int, oid string) error

	NextReadError      error
	NextReadRawError   error
	NextReadPageError  error
	NextCmpDeleteError error
	NextRemoveOIDError error
}

func NewFakeCounterStore() *FakeCounterStore {
	return &FakeCounterStore{
		data: make(map[string]map[string]string),
	}
}

func (s *FakeCounterStore) ReadCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readCalls
}

func (s *FakeCounterStore) ReadRawCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readRawCalls
}

func (s *FakeCounterStore) ReadPageCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readPageCalls
}

func (s *FakeCounterStore) CmpDeleteCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cmpDeleteCalls
}

func (s *FakeCounterStore) RemoveOIDCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.removeOIDCalls
}

func (s *FakeCounterStore) Set(oid, key string, val int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	omap, ok := s.data[oid]
	if !ok {
		omap = make(map[string]string)
		s.data[oid] = omap
	}
	omap[key] = strconv.FormatInt(val, 10)
}

func (s *FakeCounterStore) SetRaw(oid, key, val string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	omap, ok := s.data[oid]
	if !ok {
		omap = make(map[string]string)
		s.data[oid] = omap
	}
	omap[key] = val
}

func (s *FakeCounterStore) Delete(oid, key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if omap, ok := s.data[oid]; ok {
		delete(omap, key)
	}
}

func (s *FakeCounterStore) Read(ctx context.Context, oid, key string) (int64, bool, error) {
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}

	s.mu.Lock()
	s.readCalls++
	n := s.readCalls
	hook := s.ReadHook
	nextErr := s.NextReadError
	s.NextReadError = nil

	if hook != nil {
		s.mu.Unlock()
		if err := hook(n, oid, key); err != nil {
			return 0, false, err
		}
		s.mu.Lock()
	}
	if nextErr != nil {
		s.mu.Unlock()
		return 0, false, nextErr
	}

	omap, ok := s.data[oid]
	if !ok {
		s.mu.Unlock()
		return 0, false, nil
	}
	strVal, ok := omap[key]
	if !ok {
		s.mu.Unlock()
		return 0, false, nil
	}
	s.mu.Unlock()

	val, err := protocol.ParseCanonicalInt64(strVal)
	if err != nil {
		return 0, true, ErrCounterInvalid
	}
	return val, true, nil
}

func (s *FakeCounterStore) ListOIDs(ctx context.Context, fn func(oid string) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	var oids []string
	for oid := range s.data {
		oids = append(oids, oid)
	}
	s.mu.Unlock()

	for _, oid := range oids {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := fn(oid); err != nil {
			return err
		}
	}
	return nil
}

func (s *FakeCounterStore) ReadPage(ctx context.Context, oid, startAfter string, max int) ([]KV, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}

	s.mu.Lock()
	s.readPageCalls++
	n := s.readPageCalls
	hook := s.ReadPageHook
	nextErr := s.NextReadPageError
	s.NextReadPageError = nil

	if hook != nil {
		s.mu.Unlock()
		if err := hook(n, oid, startAfter, max); err != nil {
			return nil, false, err
		}
		s.mu.Lock()
	}
	if nextErr != nil {
		s.mu.Unlock()
		return nil, false, nextErr
	}
	defer s.mu.Unlock()

	omap, ok := s.data[oid]
	if !ok || len(omap) == 0 {
		return nil, false, nil
	}

	var allKeys []string
	for k := range omap {
		if startAfter == "" || k > startAfter {
			allKeys = append(allKeys, k)
		}
	}
	sort.Strings(allKeys)

	limit := len(allKeys)
	more := false
	if limit > max {
		limit = max
		more = true
	}

	res := make([]KV, 0, limit)
	for i := 0; i < limit; i++ {
		k := allKeys[i]
		vStr := omap[k]
		if _, err := protocol.ParseCanonicalInt64(vStr); err != nil {
			return nil, false, ErrCounterInvalid
		}
		res = append(res, KV{Key: k, Val: []byte(vStr)})
	}
	return res, more, nil
}

func (s *FakeCounterStore) ReadRaw(ctx context.Context, oid, key string) ([]byte, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}

	s.mu.Lock()
	s.readRawCalls++
	n := s.readRawCalls
	hook := s.ReadRawHook
	if hook == nil {
		hook = s.ReadHook
	}
	nextErr := s.NextReadRawError
	if nextErr == nil {
		nextErr = s.NextReadError
		s.NextReadError = nil
	} else {
		s.NextReadRawError = nil
	}

	if hook != nil {
		s.mu.Unlock()
		if err := hook(n, oid, key); err != nil {
			return nil, false, err
		}
		s.mu.Lock()
	}
	if nextErr != nil {
		s.mu.Unlock()
		return nil, false, nextErr
	}

	omap, ok := s.data[oid]
	if !ok {
		s.mu.Unlock()
		return nil, false, nil
	}
	strVal, ok := omap[key]
	if !ok {
		s.mu.Unlock()
		return nil, false, nil
	}
	s.mu.Unlock()

	return []byte(strVal), true, nil
}

func (s *FakeCounterStore) CmpDelete(ctx context.Context, oid, key string, expected []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	s.cmpDeleteCalls++
	n := s.cmpDeleteCalls
	hook := s.CmpDeleteHook
	nextErr := s.NextCmpDeleteError
	s.NextCmpDeleteError = nil

	if hook != nil {
		s.mu.Unlock()
		if err := hook(n, oid, key, expected); err != nil {
			return err
		}
		s.mu.Lock()
	}
	if nextErr != nil {
		s.mu.Unlock()
		return nextErr
	}

	defer s.mu.Unlock()

	omap, ok := s.data[oid]
	if !ok {
		return ErrObjectNotFound
	}

	strVal, keyPresent := omap[key]
	var currentBytes []byte
	if keyPresent {
		currentBytes = []byte(strVal)
	}

	if !bytes.Equal(currentBytes, expected) {
		return ErrCASConflict
	}

	delete(omap, key)
	return nil
}

func (s *FakeCounterStore) RemoveOID(ctx context.Context, oid string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	s.removeOIDCalls++
	n := s.removeOIDCalls
	hook := s.RemoveOIDHook
	nextErr := s.NextRemoveOIDError
	s.NextRemoveOIDError = nil

	if hook != nil {
		s.mu.Unlock()
		if err := hook(n, oid); err != nil {
			return err
		}
		s.mu.Lock()
	}
	if nextErr != nil {
		s.mu.Unlock()
		return nextErr
	}

	defer s.mu.Unlock()

	delete(s.data, oid)
	return nil
}

func (s *FakeCounterStore) OIDs() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	oids := make([]string, 0, len(s.data))
	for oid := range s.data {
		oids = append(oids, oid)
	}
	sort.Strings(oids)
	return oids
}

// FakeControlStore implements ControlStore in-memory.
type FakeControlStore struct {
	mu       sync.Mutex
	controls map[string]*protocol.BucketControl // tenant\x00bucketInstance -> ctl
	rawOIDs  []string

	readCalls        int
	markDeletedCalls int
	markPurgedCalls  int
	listOIDsCalls    int

	ReadHook        func(n int, tenant, bucketInstance string) error
	MarkDeletedHook func(n int, tenant, bucketInstance string, day int64) error
	MarkPurgedHook  func(n int, tenant, bucketInstance string) error
	ListHook        func(n int) error

	NextReadError        error
	NextMarkDeletedError error
	NextMarkPurgedError  error
}

func NewFakeControlStore() *FakeControlStore {
	return &FakeControlStore{
		controls: make(map[string]*protocol.BucketControl),
	}
}

func (s *FakeControlStore) ReadCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readCalls
}

func (s *FakeControlStore) MarkDeletedCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.markDeletedCalls
}

func (s *FakeControlStore) MarkPurgedCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.markPurgedCalls
}

func (s *FakeControlStore) ListOIDsCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.listOIDsCalls
}

func (s *FakeControlStore) Set(tenant, bucketInstance string, ctl *protocol.BucketControl) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.controls[tenant+"\x00"+bucketInstance] = ctl
}

func (s *FakeControlStore) AddRawOID(oid string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rawOIDs = append(s.rawOIDs, oid)
}

func (s *FakeControlStore) Read(ctx context.Context, tenant, bucketInstance string) (*protocol.BucketControl, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	s.mu.Lock()
	s.readCalls++
	n := s.readCalls
	hook := s.ReadHook
	nextErr := s.NextReadError
	s.NextReadError = nil

	if hook != nil {
		s.mu.Unlock()
		if err := hook(n, tenant, bucketInstance); err != nil {
			return nil, err
		}
		s.mu.Lock()
	}
	if nextErr != nil {
		s.mu.Unlock()
		return nil, nextErr
	}

	defer s.mu.Unlock()
	ctl, ok := s.controls[tenant+"\x00"+bucketInstance]
	if !ok {
		return nil, ErrObjectNotFound
	}
	cp := *ctl
	return &cp, nil
}

func (s *FakeControlStore) MarkDeleted(ctx context.Context, tenant, bucketInstance string, day int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	s.markDeletedCalls++
	n := s.markDeletedCalls
	hook := s.MarkDeletedHook
	nextErr := s.NextMarkDeletedError
	s.NextMarkDeletedError = nil

	if hook != nil {
		s.mu.Unlock()
		if err := hook(n, tenant, bucketInstance, day); err != nil {
			return err
		}
		s.mu.Lock()
	}
	if nextErr != nil {
		s.mu.Unlock()
		return nextErr
	}

	defer s.mu.Unlock()

	key := tenant + "\x00" + bucketInstance
	ctl, ok := s.controls[key]
	if !ok {
		return ErrObjectNotFound
	}
	if ctl.ReshardStatus != protocol.ControlStatusActive {
		return ErrCASConflict
	}
	newCtl := *ctl
	newCtl.ReshardStatus = protocol.ControlStatusDeleted
	newCtl.DeletedDay = day
	s.controls[key] = &newCtl
	return nil
}

func (s *FakeControlStore) MarkPurged(ctx context.Context, tenant, bucketInstance string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	s.markPurgedCalls++
	n := s.markPurgedCalls
	hook := s.MarkPurgedHook
	nextErr := s.NextMarkPurgedError
	s.NextMarkPurgedError = nil

	if hook != nil {
		s.mu.Unlock()
		if err := hook(n, tenant, bucketInstance); err != nil {
			return err
		}
		s.mu.Lock()
	}
	if nextErr != nil {
		s.mu.Unlock()
		return nextErr
	}

	defer s.mu.Unlock()

	key := tenant + "\x00" + bucketInstance
	ctl, ok := s.controls[key]
	if !ok {
		return ErrObjectNotFound
	}
	if ctl.ReshardStatus != protocol.ControlStatusDeleted {
		return ErrCASConflict
	}
	newCtl := *ctl
	newCtl.ReshardStatus = protocol.ControlStatusPurged
	s.controls[key] = &newCtl
	return nil
}

func (s *FakeControlStore) ListOIDs(ctx context.Context, fn func(oid string) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	s.listOIDsCalls++
	n := s.listOIDsCalls
	hook := s.ListHook

	oidSet := make(map[string]struct{})
	for k := range s.controls {
		parts := strings.SplitN(k, "\x00", 2)
		if len(parts) == 2 {
			oidSet[protocol.ControlOID(parts[0], parts[1])] = struct{}{}
		}
	}
	for _, oid := range s.rawOIDs {
		oidSet[oid] = struct{}{}
	}
	oids := make([]string, 0, len(oidSet))
	for oid := range oidSet {
		oids = append(oids, oid)
	}
	sort.Strings(oids)
	s.mu.Unlock()

	if hook != nil {
		if err := hook(n); err != nil {
			return err
		}
	}

	for _, oid := range oids {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := fn(oid); err != nil {
			return err
		}
	}
	return nil
}

// FakeModeStore implements ModeStore in-memory.
type FakeModeStore struct {
	mu sync.Mutex
	ds int64
}

func NewFakeModeStore(ds int64) *FakeModeStore {
	return &FakeModeStore{ds: ds}
}

func (s *FakeModeStore) ReadDaySeconds(ctx context.Context) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ds == 0 {
		return 86400, nil // default
	}
	return s.ds, nil
}

func (s *FakeModeStore) WriteDaySeconds(ctx context.Context, ds int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if ds < 1 || ds > 86400 {
		return protocol.ErrModeCorrupt
	}
	s.ds = ds
	return nil
}
