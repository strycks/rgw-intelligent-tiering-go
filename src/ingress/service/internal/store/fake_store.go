package store

import (
	"context"
	"sync"
)

type FakeStore struct {
	mu sync.Mutex

	// OID -> Key -> Total
	Counters map[string]map[string]int64
	// OID -> Key -> "1"
	Schedules map[string]map[string]string

	// Call accounting
	ReadCalls     int
	SetCalls      int
	ScheduleCalls int

	// History of absolute totals passed to SetCounters
	SetHistory []map[string]int64

	// Fault injection controls
	ReadFailuresLeft     int
	ReadErrorToReturn    error
	SetFailuresLeft      int
	SetErrorToReturn     error
	ApplyThenErrorOnSet  bool
	ScheduleFailuresLeft int
	ScheduleErrorToReturn error
}

func NewFakeStore() *FakeStore {
	return &FakeStore{
		Counters:             make(map[string]map[string]int64),
		Schedules:            make(map[string]map[string]string),
		SetHistory:           make([]map[string]int64, 0),
		ReadErrorToReturn:    ErrRetryable,
		SetErrorToReturn:     ErrRetryable,
		ScheduleErrorToReturn: ErrRetryable,
	}
}

func (f *FakeStore) ReadCounters(_ context.Context, oid string, keys []string) (map[string]int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.ReadCalls++
	if f.ReadFailuresLeft > 0 {
		f.ReadFailuresLeft--
		return nil, f.ReadErrorToReturn
	}

	res := make(map[string]int64, len(keys))
	obj, exists := f.Counters[oid]
	for _, k := range keys {
		if !exists {
			res[k] = 0
		} else {
			res[k] = obj[k] // 0 if absent
		}
	}

	return res, nil
}

func (f *FakeStore) SetCounters(_ context.Context, oid string, totals map[string]int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.SetCalls++

	// Record snapshot in history
	snap := make(map[string]int64, len(totals))
	for k, v := range totals {
		snap[k] = v
	}
	f.SetHistory = append(f.SetHistory, snap)

	if f.SetFailuresLeft > 0 {
		f.SetFailuresLeft--
		if f.ApplyThenErrorOnSet {
			// Apply data, then return error (simulating network ack failure after OSD commit)
			if f.Counters[oid] == nil {
				f.Counters[oid] = make(map[string]int64)
			}
			for k, v := range totals {
				f.Counters[oid][k] = v
			}
		}
		return f.SetErrorToReturn
	}

	if f.Counters[oid] == nil {
		f.Counters[oid] = make(map[string]int64)
	}
	for k, v := range totals {
		f.Counters[oid][k] = v
	}

	return nil
}

func (f *FakeStore) UpsertSchedule(_ context.Context, oid string, keys []string) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.ScheduleCalls++
	if f.ScheduleFailuresLeft > 0 {
		f.ScheduleFailuresLeft--
		return f.ScheduleErrorToReturn
	}

	if f.Schedules[oid] == nil {
		f.Schedules[oid] = make(map[string]string)
	}
	for _, k := range keys {
		f.Schedules[oid][k] = "1"
	}

	return nil
}

func (f *FakeStore) Close() error {
	return nil
}

func (f *FakeStore) GetCounter(oid, key string) int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	if obj, ok := f.Counters[oid]; ok {
		return obj[key]
	}
	return 0
}

func (f *FakeStore) HasSchedule(oid, key string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if obj, ok := f.Schedules[oid]; ok {
		return obj[key] == "1"
	}
	return false
}
