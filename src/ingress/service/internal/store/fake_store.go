// SPDX-License-Identifier: LGPL-2.1-or-later

package store

import (
	"bytes"
	"context"
	"fmt"
	"strconv"
	"sync"

	"github.com/strycks/rgw-tiering-ingress/protocol"
)

type CASResult int

const (
	CASApply CASResult = iota
	CASUnknownApplied
	CASUnknownNotApplied
	CASTransient
	CASPermanent
)

type FakeStore struct {
	mu sync.Mutex

	// Bucket Controls: BucketID.String() -> BucketControl
	Controls map[string]*BucketControl

	// OID -> Key -> Total (Counter Pool)
	Counters map[string]map[string]int64
	// OID -> Key -> Raw String (Allows testing malformed / invalid counter representations)
	RawCounters map[string]map[string]string
	// OID -> Key -> "1" (Schedule Pool)
	Schedules map[string]map[string]string

	// Call accounting
	ControlReadCalls   int
	ControlCreateCalls int
	NameRepairCalls    int
	ReadCalls          int
	SetCalls           int
	ScheduleCalls      int
	CloseCalls         int

	// History of absolute totals passed to SetCounters
	SetHistory []map[string]int64

	// History of expect map passed to CASCounters (FIX_v1 section 6.2)
	ExpectHistory []map[string]string

	CASCalls int

	// Fault injection controls
	ControlReadFailuresLeft    int
	ControlReadErrorToReturn   error
	ControlCreateFailuresLeft  int
	ControlCreateErrorToReturn error
	ControlCreateEexistTrigger bool
	EexistControlToSet         *BucketControl

	NameRepairFailuresLeft  int
	NameRepairErrorToReturn error

	ReadFailuresLeft      int
	ReadErrorToReturn     error
	SetFailuresLeft       int
	SetErrorToReturn      error
	ApplyThenErrorOnSet   bool
	ScheduleFailuresLeft  int
	ScheduleErrorToReturn error

	FailControlReadForBucket string
	FailRead                 bool
	FailSched                bool

	// Blocking channels for shutdown and concurrency tests (sections 25.6, 27.1)
	BlockReadCh        chan struct{}
	BlockControlReadCh chan struct{}

	// Hooks and CAS controls
	OnSetCounters func()
	CASHook       func(n int, oid string) error
	CASResults    []CASResult
	ReadHook      func(n int, oid string) error
}

func NewFakeStore() *FakeStore {
	return &FakeStore{
		Controls:                make(map[string]*BucketControl),
		Counters:                make(map[string]map[string]int64),
		RawCounters:             make(map[string]map[string]string),
		Schedules:               make(map[string]map[string]string),
		SetHistory:              make([]map[string]int64, 0),
		ExpectHistory:           make([]map[string]string, 0),
		ControlReadErrorToReturn: ErrTransient,
		ReadErrorToReturn:       ErrTransient,
		SetErrorToReturn:        ErrTransient,
		ScheduleErrorToReturn:   ErrTransient,
		NameRepairErrorToReturn: ErrTransient,
	}
}

func (f *FakeStore) GetSetCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.SetCalls
}

func (f *FakeStore) GetReadCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.ReadCalls
}

func (f *FakeStore) ReadBucketControl(ctx context.Context, bucket protocol.BucketID) (*BucketControl, error) {
	if f.BlockControlReadCh != nil {
		<-f.BlockControlReadCh
	}

	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	f.ControlReadCalls++
	if f.FailControlReadForBucket != "" && bucket.Instance == f.FailControlReadForBucket {
		return nil, ErrTransient
	}
	if f.ControlReadFailuresLeft > 0 {
		f.ControlReadFailuresLeft--
		return nil, f.ControlReadErrorToReturn
	}

	key := bucket.String()
	ctrl, exists := f.Controls[key]
	if !exists {
		return nil, ErrObjectNotFound
	}

	// Return an independent deep copy
	cp := *ctrl
	return &cp, nil
}

func (f *FakeStore) CreateBucketControlExclusive(ctx context.Context, bucket protocol.BucketID, ctrl BucketControl) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	f.ControlCreateCalls++
	if f.ControlCreateFailuresLeft > 0 {
		f.ControlCreateFailuresLeft--
		return f.ControlCreateErrorToReturn
	}

	if f.ControlCreateEexistTrigger {
		if f.EexistControlToSet != nil {
			cp := *f.EexistControlToSet
			f.Controls[bucket.String()] = &cp
		}
		return ErrAlreadyExists
	}

	key := bucket.String()
	if _, exists := f.Controls[key]; exists {
		return ErrAlreadyExists
	}

	cp := ctrl
	f.Controls[key] = &cp
	return nil
}

func (f *FakeStore) RepairBucketName(ctx context.Context, bucket protocol.BucketID, newName string) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	f.NameRepairCalls++
	if f.NameRepairFailuresLeft > 0 {
		f.NameRepairFailuresLeft--
		return f.NameRepairErrorToReturn
	}

	key := bucket.String()
	ctrl, exists := f.Controls[key]
	if !exists {
		// Assert-exists fails if object does not exist (section 25.4, 29.5)
		return fmt.Errorf("%w: %w: control object missing during name repair", ErrPermanent, ErrObjectNotFound)
	}

	// Update only bucket_name field; routing fields are preserved
	ctrl.BucketName = newName
	return nil
}

func (f *FakeStore) ReadCounters(ctx context.Context, oid string, keys []string) (map[string]CounterValue, error) {
	if f.BlockReadCh != nil {
		<-f.BlockReadCh
	}

	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}

	f.mu.Lock()
	f.ReadCalls++
	n := f.ReadCalls
	f.mu.Unlock()

	if f.ReadHook != nil {
		if err := f.ReadHook(n, oid); err != nil {
			return nil, err
		}
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	if f.FailRead {
		return nil, f.ReadErrorToReturn
	}
	if f.ReadFailuresLeft > 0 {
		f.ReadFailuresLeft--
		return nil, f.ReadErrorToReturn
	}

	res := make(map[string]CounterValue, len(keys))
	rawObj := f.RawCounters[oid]
	intObj := f.Counters[oid]

	for _, k := range keys {
		// Check raw counters map first (allows testing malformed string representations)
		if rawObj != nil {
			if rawStr, present := rawObj[k]; present {
				val, err := ParseCanonicalInt64(rawStr)
				if err != nil {
					res[k] = CounterValue{Status: CounterInvalid, Value: 0, Raw: rawStr}
				} else {
					res[k] = CounterValue{Status: CounterValid, Value: val, Raw: rawStr}
				}
				continue
			}
		}

		// Fallback to numeric counters map
		if intObj != nil {
			if val, present := intObj[k]; present {
				res[k] = CounterValue{Status: CounterValid, Value: val, Raw: strconv.FormatInt(val, 10)}
				continue
			}
		}

		// Key absent in pool: baseline 0
		res[k] = CounterValue{Status: CounterAbsent, Value: 0}
	}

	return res, nil
}

// DeleteCounterKey deletes a counter key from both Counters and RawCounters maps.
func (f *FakeStore) DeleteCounterKey(oid, key string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.Counters[oid] != nil {
		delete(f.Counters[oid], key)
	}
	if f.RawCounters[oid] != nil {
		delete(f.RawCounters[oid], key)
	}
}

// CASCounters implements Store.CASCounters with atomic CAS simulation (docs/PLANS/gc/PLAN_v1.md section 7.3).
func (f *FakeStore) CASCounters(ctx context.Context, oid string, expect map[string][]byte, totals map[string]int64) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}

	if len(expect) == 0 || len(expect) != len(totals) {
		return fmt.Errorf("%w: CASCounters keys(expect) must equal keys(totals) and be non-empty", ErrPermanent)
	}
	for k := range totals {
		if _, ok := expect[k]; !ok {
			return fmt.Errorf("%w: CASCounters key %q in totals missing from expect", ErrPermanent, k)
		}
	}

	f.mu.Lock()
	f.CASCalls++
	f.SetCalls++
	n := f.CASCalls
	expectCopy := make(map[string]string, len(expect))
	for k, v := range expect {
		expectCopy[k] = string(v)
	}
	f.ExpectHistory = append(f.ExpectHistory, expectCopy)
	if f.OnSetCounters != nil {
		f.OnSetCounters()
	}
	f.mu.Unlock()

	if f.CASHook != nil {
		if err := f.CASHook(n, oid); err != nil {
			return err
		}
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	recordHistory := func() {
		snap := make(map[string]int64, len(totals))
		for k, v := range totals {
			snap[k] = v
		}
		f.SetHistory = append(f.SetHistory, snap)
	}

	hasCASQueue := len(f.CASResults) > 0
	var casResult CASResult = CASApply
	if hasCASQueue {
		casResult = f.CASResults[0]
		f.CASResults = f.CASResults[1:]

		switch casResult {
		case CASTransient:
			recordHistory()
			return ErrTransient
		case CASPermanent:
			recordHistory()
			return ErrPermanent
		case CASUnknownNotApplied:
			recordHistory()
			return ErrUnknownOutcome
		}
	} else if f.SetFailuresLeft > 0 && !f.ApplyThenErrorOnSet {
		f.SetFailuresLeft--
		recordHistory()
		return f.SetErrorToReturn
	}

	// Compare
	rawObj := f.RawCounters[oid]
	intObj := f.Counters[oid]

	for k, exp := range expect {
		var cur []byte
		present := false
		if rawObj != nil {
			if rawStr, ok := rawObj[k]; ok {
				cur = []byte(rawStr)
				present = true
			}
		}
		if !present && intObj != nil {
			if val, ok := intObj[k]; ok {
				cur = []byte(strconv.FormatInt(val, 10))
				present = true
			}
		}

		if len(exp) == 0 {
			if present {
				return ErrCASConflict
			}
		} else {
			if !present || !bytes.Equal(cur, exp) {
				return ErrCASConflict
			}
		}
	}

	// All matched -> record history and apply
	recordHistory()
	if f.Counters[oid] == nil {
		f.Counters[oid] = make(map[string]int64)
	}
	for k, v := range totals {
		f.Counters[oid][k] = v
		if f.RawCounters[oid] != nil {
			delete(f.RawCounters[oid], k)
		}
	}

	if hasCASQueue && casResult == CASUnknownApplied {
		return ErrUnknownOutcome
	}
	if !hasCASQueue && f.SetFailuresLeft > 0 && f.ApplyThenErrorOnSet {
		f.SetFailuresLeft--
		return f.SetErrorToReturn
	}

	return nil
}

func (f *FakeStore) SetCounters(ctx context.Context, oid string, totals map[string]int64) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	f.SetCalls++
	if f.OnSetCounters != nil {
		f.OnSetCounters()
	}

	// Record snapshot in history
	snap := make(map[string]int64, len(totals))
	for k, v := range totals {
		snap[k] = v
	}
	f.SetHistory = append(f.SetHistory, snap)

	if f.SetFailuresLeft > 0 {
		f.SetFailuresLeft--
		if f.ApplyThenErrorOnSet {
			// Apply data, then return error (simulates client-side timeout after OSD commit)
			if f.Counters[oid] == nil {
				f.Counters[oid] = make(map[string]int64)
			}
			if f.RawCounters[oid] == nil {
				f.RawCounters[oid] = make(map[string]string)
			}
			for k, v := range totals {
				f.Counters[oid][k] = v
				f.RawCounters[oid][k] = strconv.FormatInt(v, 10)
			}
		}
		return f.SetErrorToReturn
	}

	if f.Counters[oid] == nil {
		f.Counters[oid] = make(map[string]int64)
	}
	if f.RawCounters[oid] == nil {
		f.RawCounters[oid] = make(map[string]string)
	}
	for k, v := range totals {
		f.Counters[oid][k] = v
		f.RawCounters[oid][k] = strconv.FormatInt(v, 10)
	}

	return nil
}

func (f *FakeStore) UpsertSchedule(ctx context.Context, oid string, keys []string) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	f.ScheduleCalls++
	if f.FailSched {
		return ErrTransient
	}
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
	f.mu.Lock()
	defer f.mu.Unlock()
	f.CloseCalls++
	return nil
}

func (f *FakeStore) SetRawCounter(oid, key, raw string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.RawCounters[oid] == nil {
		f.RawCounters[oid] = make(map[string]string)
	}
	f.RawCounters[oid][key] = raw
}

func (f *FakeStore) GetCounter(oid, key string) int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	if obj, ok := f.Counters[oid]; ok {
		return obj[key]
	}
	if rawObj, ok := f.RawCounters[oid]; ok {
		if rawStr, present := rawObj[key]; present {
			val, _ := ParseCanonicalInt64(rawStr)
			return val
		}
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
