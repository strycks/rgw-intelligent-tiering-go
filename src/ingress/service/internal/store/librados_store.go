//go:build librados

package store

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"syscall"

	"github.com/ceph/go-ceph/rados"
	"github.com/strycks/rgw-tiering-ingress/protocol"
	"github.com/strycks/rgw-tiering-ingress/radosop"
)

// RadosConfig holds all cluster connection and pool configuration settings
type RadosConfig struct {
	ClusterName     string
	CephConf        string
	CephIdentity    string
	KeyringPath     string
	StatePool       string
	CounterPool     string
	SchedulePool    string
	BaseNamespace   string
	RadosOsdTimeout int
	RadosMonTimeout int
	WorkerShardCnt  int
}

// workerIoCtxPair holds dedicated counter and schedule ioctx handles for a single worker (section 25.5)
type workerIoCtxPair struct {
	counterIoctx *rados.IOContext
	schedIoctx   *rados.IOContext
	mu           sync.Mutex
}

// LibradosStore implements the Store interface using official go-ceph bindings (section 29)
type LibradosStore struct {
	conn        *rados.Conn
	statePool   string
	counterPool string
	schedPool   string
	daySeconds  int64
	namespace   string

	// Control pool handle (only utilized on cache miss / bootstrap / repair)
	controlMu    sync.Mutex
	controlIoctx *rados.IOContext

	// Dedicated worker handles sized to WorkerShardCnt (section 25.5)
	workers  []workerIoCtxPair
	allIoctx []*rados.IOContext
	closed   bool
	closeMu  sync.Mutex
}

// mapError translates go-ceph / librados errors to canonical domain errors (section 29.5)
func (s *LibradosStore) mapError(err error, op string, isWrite bool) error {
	if err == nil {
		return nil
	}

	if errors.Is(err, rados.ErrNotFound) || errors.Is(err, syscall.ENOENT) {
		return fmt.Errorf("%w: %s: %w", ErrObjectNotFound, op, err)
	}
	if errors.Is(err, rados.ErrObjectExists) || errors.Is(err, syscall.EEXIST) {
		return fmt.Errorf("%w: %s: %w", ErrAlreadyExists, op, err)
	}
	if errors.Is(err, syscall.EAGAIN) || errors.Is(err, syscall.EBUSY) || errors.Is(err, syscall.ENOMEM) {
		return fmt.Errorf("%w: %s: %w", ErrTransient, op, err)
	}
	if errors.Is(err, syscall.ETIMEDOUT) {
		if isWrite {
			return fmt.Errorf("%w: %s: %w", ErrUnknownOutcome, op, err)
		}
		return fmt.Errorf("%w: %s: %w", ErrTransient, op, err)
	}
	if errors.Is(err, rados.ErrPermissionDenied) || errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.EACCES) ||
		errors.Is(err, syscall.EINVAL) || errors.Is(err, syscall.E2BIG) || errors.Is(err, syscall.EOPNOTSUPP) {
		return fmt.Errorf("%w: %s: %w", ErrPermanent, op, err)
	}

	// Conservative fallback (section 29.5): unproven write outcomes are unknown, reads are permanent
	if isWrite {
		return fmt.Errorf("%w: %s: %w", ErrUnknownOutcome, op, err)
	}
	return fmt.Errorf("%w: %s: %w", ErrPermanent, op, err)
}

// ReadModeDaySeconds reads day_seconds from tiering.mode in state pool without namespace per PLAN_v1 section 5.1
func ReadModeDaySeconds(ioctx *rados.IOContext) (int64, error) {
	op := rados.CreateReadOp()
	defer op.Release()
	it := op.GetOmapValuesByKeys([]string{protocol.ModeKeyDaySeconds})
	err := op.Operate(ioctx, protocol.ModeOID, rados.OperationNoFlag)
	if err != nil {
		if errors.Is(err, rados.ErrNotFound) || errors.Is(err, syscall.ENOENT) {
			return 86400, nil
		}
		return 0, err
	}
	entry, err := it.Next()
	if err != nil {
		return 0, err
	}
	if entry == nil {
		return 0, protocol.ErrModeCorrupt
	}
	ds, err := protocol.ParseDaySeconds(string(entry.Value))
	if err != nil {
		return 0, protocol.ErrModeCorrupt
	}
	return ds, nil
}

// NewLibradosStore initializes connection and creates dedicated ioctx handles for all pools (section 25.5, 29.1)
func NewLibradosStore(cfg RadosConfig) (*LibradosStore, error) {
	if cfg.WorkerShardCnt <= 0 {
		cfg.WorkerShardCnt = 1
	}

	var conn *rados.Conn
	var err error
	if cfg.CephIdentity != "" {
		conn, err = rados.NewConnWithClusterAndUser(cfg.ClusterName, cfg.CephIdentity)
	} else {
		conn, err = rados.NewConn()
	}
	if err != nil {
		return nil, fmt.Errorf("rados.NewConn error: %w", err)
	}

	if cfg.CephConf != "" {
		if err := conn.ReadConfigFile(cfg.CephConf); err != nil {
			conn.Shutdown()
			return nil, fmt.Errorf("conn.ReadConfigFile(%s) error: %w", cfg.CephConf, err)
		}
	}

	if cfg.KeyringPath != "" {
		if err := conn.SetConfigOption("keyring", cfg.KeyringPath); err != nil {
			conn.Shutdown()
			return nil, fmt.Errorf("conn.SetConfigOption(keyring) error: %w", err)
		}
	}

	if cfg.RadosOsdTimeout > 0 {
		if err := conn.SetConfigOption("rados_osd_op_timeout", strconv.Itoa(cfg.RadosOsdTimeout)); err != nil {
			conn.Shutdown()
			return nil, fmt.Errorf("conn.SetConfigOption(rados_osd_op_timeout) error: %w", err)
		}
	}

	if cfg.RadosMonTimeout > 0 {
		if err := conn.SetConfigOption("rados_mon_op_timeout", strconv.Itoa(cfg.RadosMonTimeout)); err != nil {
			conn.Shutdown()
			return nil, fmt.Errorf("conn.SetConfigOption(rados_mon_op_timeout) error: %w", err)
		}
	}

	if err := conn.Connect(); err != nil {
		conn.Shutdown()
		return nil, fmt.Errorf("conn.Connect error: %w", err)
	}

	var allCreated []*rados.IOContext
	cleanupHandles := func() {
		for _, h := range allCreated {
			if h != nil {
				h.Destroy()
			}
		}
		conn.Shutdown()
	}

	// 1. Read mode from state pool (no namespace) per PLAN_v1 section 5.1, section 19.3
	modeIoctx, err := conn.OpenIOContext(cfg.StatePool)
	if err != nil {
		cleanupHandles()
		return nil, fmt.Errorf("conn.OpenIOContext(%s) for mode: %w", cfg.StatePool, err)
	}
	ds, err := ReadModeDaySeconds(modeIoctx)
	modeIoctx.Destroy()
	if err != nil {
		cleanupHandles()
		return nil, err
	}

	effectiveNamespace := protocol.EffectiveNamespace(cfg.BaseNamespace, ds)

	// 2. Initialize control ioctx in state pool with effective namespace
	controlIoctx, err := conn.OpenIOContext(cfg.StatePool)
	if err != nil {
		cleanupHandles()
		return nil, fmt.Errorf("conn.OpenIOContext(%s) error: %w", cfg.StatePool, err)
	}
	allCreated = append(allCreated, controlIoctx)
	if effectiveNamespace != "" {
		controlIoctx.SetNamespace(effectiveNamespace)
	}

	// 3. Open all dedicated worker handles for counter and schedule pools with effective namespace
	workers := make([]workerIoCtxPair, cfg.WorkerShardCnt)
	for i := 0; i < cfg.WorkerShardCnt; i++ {
		cIo, err := conn.OpenIOContext(cfg.CounterPool)
		if err != nil {
			cleanupHandles()
			return nil, fmt.Errorf("conn.OpenIOContext(%s) for counter pool (worker %d) error: %w", cfg.CounterPool, i, err)
		}
		allCreated = append(allCreated, cIo)

		sIo, err := conn.OpenIOContext(cfg.SchedulePool)
		if err != nil {
			cleanupHandles()
			return nil, fmt.Errorf("conn.OpenIOContext(%s) for schedule pool (worker %d) error: %w", cfg.SchedulePool, i, err)
		}
		allCreated = append(allCreated, sIo)

		if effectiveNamespace != "" {
			cIo.SetNamespace(effectiveNamespace)
			sIo.SetNamespace(effectiveNamespace)
		}

		workers[i] = workerIoCtxPair{
			counterIoctx: cIo,
			schedIoctx:   sIo,
		}
	}

	return &LibradosStore{
		conn:         conn,
		statePool:    cfg.StatePool,
		counterPool:  cfg.CounterPool,
		schedPool:    cfg.SchedulePool,
		daySeconds:   ds,
		namespace:    effectiveNamespace,
		controlIoctx: controlIoctx,
		workers:      workers,
		allIoctx:     allCreated,
	}, nil
}

func (s *LibradosStore) DaySeconds() int64 {
	return s.daySeconds
}

func (s *LibradosStore) Namespace() string {
	return s.namespace
}

func (s *LibradosStore) getWorker(ctx context.Context) *workerIoCtxPair {
	id, ok := WorkerIDFromContext(ctx)
	if !ok || id < 0 || id >= len(s.workers) {
		id = 0
	}
	return &s.workers[id]
}

// ReadBucketControl reads the 5 required control fields atomically via a single ReadOp (sections 9.1, 29.2)
func (s *LibradosStore) ReadBucketControl(ctx context.Context, bucket protocol.BucketID) (*BucketControl, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}

	oid := protocol.ControlOID(bucket.Tenant, bucket.Instance)

	s.controlMu.Lock()
	defer s.controlMu.Unlock()

	reqKeys := protocol.ControlFields

	op := rados.CreateReadOp()
	defer op.Release()

	it := op.GetOmapValuesByKeys(reqKeys)
	err := op.Operate(s.controlIoctx, oid, rados.OperationNoFlag)
	if err != nil {
		if errors.Is(err, rados.ErrNotFound) {
			return nil, ErrObjectNotFound
		}
		return nil, s.mapError(err, "ReadBucketControl", false)
	}

	results := make(map[string][]byte, len(reqKeys))
	for {
		entry, err := it.Next()
		if err != nil {
			return nil, s.mapError(err, "ReadBucketControl.iterate", false)
		}
		if entry == nil {
			break
		}
		results[entry.Key] = entry.Value
	}

	return protocol.ParseBucketControl(results)
}

// CreateBucketControlExclusive executes CREATE_EXCLUSIVE + SetOmap atomically in a single WriteOp (sections 9.2, 29.2)
func (s *LibradosStore) CreateBucketControlExclusive(ctx context.Context, bucket protocol.BucketID, ctrl BucketControl) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}

	oid := protocol.ControlOID(bucket.Tenant, bucket.Instance)

	s.controlMu.Lock()
	defer s.controlMu.Unlock()

	op := rados.CreateWriteOp()
	defer op.Release()

	op.Create(rados.CreateExclusive)

	omapPairs := map[string][]byte{
		"bucket_name":       []byte(ctrl.BucketName),
		"shard_version":     []byte(strconv.FormatUint(ctrl.ShardVersion, 10)),
		"num_shards":        []byte(strconv.FormatUint(ctrl.NumShards, 10)),
		"reshard_status":    []byte(ctrl.ReshardStatus),
		"target_num_shards": []byte(strconv.FormatUint(ctrl.TargetNumShards, 10)),
	}
	op.SetOmap(omapPairs)

	err := op.Operate(s.controlIoctx, oid, rados.OperationNoFlag)
	if err != nil {
		if errors.Is(err, rados.ErrObjectExists) {
			return ErrAlreadyExists
		}
		return s.mapError(err, "CreateBucketControlExclusive", true)
	}

	return nil
}

// RepairBucketName updates ONLY bucket_name via AssertExists + SetOmap atomically in a single WriteOp (sections 25.4, 29.2, 29.5)
func (s *LibradosStore) RepairBucketName(ctx context.Context, bucket protocol.BucketID, newName string) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}

	oid := protocol.ControlOID(bucket.Tenant, bucket.Instance)

	s.controlMu.Lock()
	defer s.controlMu.Unlock()

	op := rados.CreateWriteOp()
	defer op.Release()

	// Assert-exists is mandatory: fail if object does not exist (section 25.4)
	op.AssertExists()
	op.SetOmap(map[string][]byte{
		"bucket_name": []byte(newName),
	})

	err := op.Operate(s.controlIoctx, oid, rados.OperationNoFlag)
	if err != nil {
		if errors.Is(err, rados.ErrNotFound) {
			// Section 29.5: ENOENT in name repair is contextual permanent error
			return fmt.Errorf("%w: %w: control object missing during name repair", ErrPermanent, ErrObjectNotFound)
		}
		return s.mapError(err, "RepairBucketName", true)
	}

	return nil
}

// ReadCounters reads counter values via GetOmapValuesByKeys in a single ReadOp (sections 25.2, 29.2)
func (s *LibradosStore) ReadCounters(ctx context.Context, oid string, keys []string) (map[string]CounterValue, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}

	w := s.getWorker(ctx)
	w.mu.Lock()
	defer w.mu.Unlock()

	res := make(map[string]CounterValue, len(keys))
	if len(keys) == 0 {
		return res, nil
	}

	op := rados.CreateReadOp()
	defer op.Release()

	it := op.GetOmapValuesByKeys(keys)
	err := op.Operate(w.counterIoctx, oid, rados.OperationNoFlag)
	if err != nil {
		if errors.Is(err, rados.ErrNotFound) {
			// Counter object absent in pool: default all requested keys to baseline 0 (section 29.5)
			for _, k := range keys {
				res[k] = CounterValue{Status: CounterAbsent, Value: 0, Raw: ""}
			}
			return res, nil
		}
		return nil, s.mapError(err, "ReadCounters", false)
	}

	foundMap := make(map[string][]byte, len(keys))
	for {
		entry, err := it.Next()
		if err != nil {
			return nil, s.mapError(err, "ReadCounters.iterate", false)
		}
		if entry == nil {
			break
		}
		foundMap[entry.Key] = entry.Value
	}

	// Strictly parse values
	for _, k := range keys {
		valBytes, present := foundMap[k]
		if !present {
			res[k] = CounterValue{Status: CounterAbsent, Value: 0, Raw: ""}
			continue
		}

		rawStr := string(valBytes)
		val, err := ParseCanonicalInt64(rawStr)
		if err != nil {
			// Invalid counter representation: reset baseline 0, write accumulated delta (section 25.2)
			res[k] = CounterValue{Status: CounterInvalid, Value: 0, Raw: rawStr}
		} else {
			res[k] = CounterValue{Status: CounterValid, Value: val, Raw: rawStr}
		}
	}

	return res, nil
}

func mapRadosopError(op, oid string, err error) error {
	if err == nil {
		return nil
	}
	var cat error
	switch {
	case errors.Is(err, radosop.ErrCASConflict):
		cat = ErrCASConflict
	case errors.Is(err, radosop.ErrObjectNotFound):
		cat = ErrCASConflict
	case errors.Is(err, radosop.ErrTransient):
		cat = ErrTransient
	case errors.Is(err, radosop.ErrUnknownOutcome):
		cat = ErrUnknownOutcome
	case errors.Is(err, radosop.ErrPermanent):
		cat = ErrPermanent
	default:
		cat = ErrUnknownOutcome
	}
	return fmt.Errorf("%s %s: %w: %w", op, oid, cat, err)
}

// CASCounters executes ONE compound write op on counter oid in the cnt pool via radosop.Operate (docs/PLANS/gc/PLAN_v1.md section 7.2)
func (s *LibradosStore) CASCounters(ctx context.Context, oid string, expect map[string][]byte, totals map[string]int64) error {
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

	keys := make([]string, 0, len(totals))
	for k := range totals {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	cmpEq := make([]radosop.KV, len(keys))
	set := make([]radosop.KV, len(keys))
	for i, k := range keys {
		cmpEq[i] = radosop.KV{Key: k, Val: expect[k]}
		set[i] = radosop.KV{Key: k, Val: []byte(strconv.FormatInt(totals[k], 10))}
	}

	w := s.getWorker(ctx)
	w.mu.Lock()
	defer w.mu.Unlock()

	// Invariant: I1: every ingress counter write is a CAS against the value just read (or "must be absent" when it was read as absent).
	err := radosop.Operate(w.counterIoctx, oid, radosop.CmpSet{
		CreateIdempotent: true,
		CmpEq:            cmpEq,
		Set:              set,
	})
	if err != nil {
		return mapRadosopError("CASCounters", oid, err)
	}

	return nil
}

// UpsertSchedule writes schedule markers via CreateIdempotent + SetOmap in a single WriteOp (sections 15.1, 29.2)
func (s *LibradosStore) UpsertSchedule(ctx context.Context, oid string, keys []string) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}

	w := s.getWorker(ctx)
	w.mu.Lock()
	defer w.mu.Unlock()

	if len(keys) == 0 {
		return nil
	}

	op := rados.CreateWriteOp()
	defer op.Release()

	op.Create(rados.CreateIdempotent)

	pairs := make(map[string][]byte, len(keys))
	val := []byte("1")
	for _, k := range keys {
		pairs[k] = val
	}
	op.SetOmap(pairs)

	err := op.Operate(w.schedIoctx, oid, rados.OperationNoFlag)
	if err != nil {
		return s.mapError(err, "UpsertSchedule", true)
	}

	return nil
}

// Close gracefully releases all ioctx handles and disconnects from the Ceph cluster (sections 25.5, 29.4)
func (s *LibradosStore) Close() error {
	s.closeMu.Lock()
	defer s.closeMu.Unlock()

	if s.closed {
		return nil
	}
	s.closed = true

	for _, ioctx := range s.allIoctx {
		if ioctx != nil {
			ioctx.Destroy()
		}
	}
	s.allIoctx = nil

	if s.conn != nil {
		s.conn.Shutdown()
		s.conn = nil
	}

	return nil
}
