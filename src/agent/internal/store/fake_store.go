// Purpose: In-memory fake RADOS store implementations for agent unit testing.
// Spec reference: PLAN_v1.md §4.1, §8.1, §8.3, §21.1 (U-CAS-F).
// Key Invariant: Replicates Ceph OMAP semantics and strict CAS comparison (E6-E8).
// Boundary: In-memory only; no network or librados cgo dependencies.

package store

import (
	"bytes"
	"context"
	"sort"
	"strconv"
	"sync"

	"github.com/strycks/rgw-tiering-ingress/protocol"
)

// FakeStateStore implements StateStore in-memory with strict CAS semantics.
type FakeStateStore struct {
	mu   sync.Mutex
	data map[string]map[string][]byte // oid -> key -> val

	// Fault injection hooks for unit tests
	NextCASError    error
	NextReadError   error
	ReadHook        func(oid, key string)
	CASHook         func(oid, key string, old, new []byte)
}

func NewFakeStateStore() *FakeStateStore {
	return &FakeStateStore{
		data: make(map[string]map[string][]byte),
	}
}

func (s *FakeStateStore) Read(ctx context.Context, oid, key string) ([]byte, error) {
	if s.ReadHook != nil {
		s.ReadHook(oid, key)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.NextReadError != nil {
		err := s.NextReadError
		s.NextReadError = nil
		return nil, err
	}

	omap, ok := s.data[oid]
	if !ok {
		return nil, nil // absent
	}
	val, ok := omap[key]
	if !ok {
		return nil, nil // absent
	}
	// Return a copy so caller mutation does not corrupt store
	cp := make([]byte, len(val))
	copy(cp, val)
	return cp, nil
}

func (s *FakeStateStore) CAS(ctx context.Context, oid, key string, old, new []byte) error {
	if s.CASHook != nil {
		s.CASHook(oid, key, old, new)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.NextCASError != nil {
		err := s.NextCASError
		s.NextCASError = nil
		return err
	}

	omap, exists := s.data[oid]
	var current []byte
	var keyPresent bool
	if exists {
		current, keyPresent = omap[key]
	}

	// CAS rules (PLAN_v1 §8.2 / E6-E8):
	// len(old) == 0: key must be absent
	if len(old) == 0 {
		if keyPresent {
			return ErrCASConflict
		}
	} else {
		// old specified: key must be present and bytes must match exactly
		if !keyPresent || !bytes.Equal(current, old) {
			return ErrCASConflict
		}
	}

	if !exists {
		omap = make(map[string][]byte)
		s.data[oid] = omap
	}
	newCp := make([]byte, len(new))
	copy(newCp, new)
	omap[key] = newCp
	return nil
}

// FakeScheduleStore implements ScheduleStore in-memory.
type FakeScheduleStore struct {
	mu   sync.Mutex
	data map[string]map[string]struct{} // oid -> key -> struct{}
}

func NewFakeScheduleStore() *FakeScheduleStore {
	return &FakeScheduleStore{
		data: make(map[string]map[string]struct{}),
	}
}

func (s *FakeScheduleStore) ListOIDs(ctx context.Context, fn func(oid string) error) error {
	s.mu.Lock()
	var oids []string
	for oid := range s.data {
		oids = append(oids, oid)
	}
	s.mu.Unlock()

	for _, oid := range oids {
		if err := fn(oid); err != nil {
			return err
		}
	}
	return nil
}

func (s *FakeScheduleStore) ReadPage(ctx context.Context, oid, startAfter string, max int) (keys []string, more bool, err error) {
	s.mu.Lock()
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

	if len(allKeys) <= max {
		return allKeys, false, nil
	}
	return allKeys[:max], true, nil
}

func (s *FakeScheduleStore) Insert(ctx context.Context, oid, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	omap, ok := s.data[oid]
	if !ok {
		omap = make(map[string]struct{})
		s.data[oid] = omap
	}
	omap[key] = struct{}{}
	return nil
}

func (s *FakeScheduleStore) DeleteKey(ctx context.Context, oid, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	omap, ok := s.data[oid]
	if !ok {
		return nil
	}
	delete(omap, key)
	return nil
}

func (s *FakeScheduleStore) RemoveOID(ctx context.Context, oid string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.data, oid)
	return nil
}

func (s *FakeScheduleStore) HasKey(ctx context.Context, oid, key string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	omap, ok := s.data[oid]
	if !ok {
		return false, nil
	}
	_, has := omap[key]
	return has, nil
}

// FakeCounterStore implements CounterStore in-memory.
type FakeCounterStore struct {
	mu   sync.Mutex
	data map[string]map[string]string // oid -> key -> string (decimal)
}

func NewFakeCounterStore() *FakeCounterStore {
	return &FakeCounterStore{
		data: make(map[string]map[string]string),
	}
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

func (s *FakeCounterStore) Read(ctx context.Context, oid, key string) (int64, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	omap, ok := s.data[oid]
	if !ok {
		return 0, false, nil
	}
	strVal, ok := omap[key]
	if !ok {
		return 0, false, nil
	}
	val, err := protocol.ParseCanonicalInt64(strVal)
	if err != nil {
		return 0, true, ErrCounterInvalid
	}
	return val, true, nil
}

func (s *FakeCounterStore) ListOIDs(ctx context.Context, fn func(oid string) error) error {
	s.mu.Lock()
	var oids []string
	for oid := range s.data {
		oids = append(oids, oid)
	}
	s.mu.Unlock()

	for _, oid := range oids {
		if err := fn(oid); err != nil {
			return err
		}
	}
	return nil
}

func (s *FakeCounterStore) ReadPage(ctx context.Context, oid, startAfter string, max int) ([]KV, bool, error) {
	s.mu.Lock()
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

// FakeControlStore implements ControlStore in-memory.
type FakeControlStore struct {
	mu       sync.Mutex
	controls map[string]*protocol.BucketControl // tenant\x00bucketInstance -> ctl
	stateOIDs []string
}

func NewFakeControlStore() *FakeControlStore {
	return &FakeControlStore{
		controls: make(map[string]*protocol.BucketControl),
	}
}

func (s *FakeControlStore) Set(tenant, bucketInstance string, ctl *protocol.BucketControl) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.controls[tenant+"\x00"+bucketInstance] = ctl
}

func (s *FakeControlStore) SetStateOIDs(oids []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stateOIDs = append([]string(nil), oids...)
}

func (s *FakeControlStore) Read(ctx context.Context, tenant, bucketInstance string) (*protocol.BucketControl, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ctl, ok := s.controls[tenant+"\x00"+bucketInstance]
	if !ok {
		return nil, ErrObjectNotFound
	}
	return ctl, nil
}

func (s *FakeControlStore) ListStateOIDs(ctx context.Context, fn func(oid string) error) error {
	s.mu.Lock()
	oids := append([]string(nil), s.stateOIDs...)
	s.mu.Unlock()

	for _, oid := range oids {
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
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ds == 0 {
		return 86400, nil // default
	}
	return s.ds, nil
}

func (s *FakeModeStore) WriteDaySeconds(ctx context.Context, ds int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ds < 1 || ds > 86400 {
		return protocol.ErrModeCorrupt
	}
	s.ds = ds
	return nil
}
