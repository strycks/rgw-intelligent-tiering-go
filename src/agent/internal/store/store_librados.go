// Purpose: librados backed store implementations for State, Schedule, Counter, Control, and Mode.
// Spec reference: PLAN_v1.md section 5.1, section 8.1, section 8.3; docs/PLANS/agent/FIX_v3.md §5.5; docs/PLANS/sched-recon/PLAN_v1.md §6.1; docs/PLANS/sched-scale/PLAN_v1.md §4.2.
// Key Invariant: Dedicated ioctx per worker/scheduler/reconciler; strict error mapping and CAS semantics.
// Boundary: Interacts with Ceph cluster through go-ceph and radosop; requires librados build tag.

//go:build librados

package store

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"syscall"

	"github.com/ceph/go-ceph/rados"
	"github.com/strycks/rgw-tiering-agent/internal/config"
	"github.com/strycks/rgw-tiering-ingress/protocol"
	"github.com/strycks/rgw-tiering-ingress/radosop"
)

func mapReadError(op, oid string, err error) error {
	return MapReadError(op, oid, err)
}

func mapWriteError(op, oid string, err error) error {
	return MapWriteError(op, oid, err)
}

type LibradosConn struct {
	conn      *rados.Conn
	cfg       *config.ResolvedConfig
	mu        sync.Mutex
	allIoctx  []*rados.IOContext
	modeIoctx *rados.IOContext
}

func NewLibradosConn(cfg *config.ResolvedConfig) (*LibradosConn, error) {
	conn, err := rados.NewConnWithClusterAndUser(cfg.CephCluster, cfg.CephIdentity)
	if err != nil {
		return nil, fmt.Errorf("rados.NewConnWithClusterAndUser error: %w", err)
	}

	if cfg.CephConf != "" {
		if err := conn.ReadConfigFile(cfg.CephConf); err != nil {
			conn.Shutdown()
			return nil, fmt.Errorf("conn.ReadConfigFile error: %w", err)
		}
	}
	if cfg.KeyringPath != "" {
		if err := conn.SetConfigOption("keyring", cfg.KeyringPath); err != nil {
			conn.Shutdown()
			return nil, fmt.Errorf("conn.SetConfigOption(keyring) error: %w", err)
		}
	}
	if cfg.RadosOsdOpTimeoutSeconds > 0 {
		_ = conn.SetConfigOption("rados_osd_op_timeout", strconv.Itoa(cfg.RadosOsdOpTimeoutSeconds))
	}
	if cfg.RadosMonOpTimeoutSeconds > 0 {
		_ = conn.SetConfigOption("rados_mon_op_timeout", strconv.Itoa(cfg.RadosMonOpTimeoutSeconds))
	}

	if err := conn.Connect(); err != nil {
		conn.Shutdown()
		return nil, fmt.Errorf("conn.Connect error: %w", err)
	}

	modeIoctx, err := conn.OpenIOContext(cfg.StatePool)
	if err != nil {
		conn.Shutdown()
		return nil, fmt.Errorf("conn.OpenIOContext(mode pool) error: %w", err)
	}
	// Note: mode ioctx has empty namespace per PLAN_v1 section 5.1

	return &LibradosConn{
		conn:      conn,
		cfg:       cfg,
		modeIoctx: modeIoctx,
		allIoctx:  []*rados.IOContext{modeIoctx},
	}, nil
}

func (c *LibradosConn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	for _, ioctx := range c.allIoctx {
		if ioctx != nil {
			ioctx.Destroy()
		}
	}
	c.allIoctx = nil
	if c.conn != nil {
		c.conn.Shutdown()
		c.conn = nil
	}
	return nil
}

func (c *LibradosConn) ModeStore() ModeStore {
	return &libradosModeStore{ioctx: c.modeIoctx}
}

type WorkerStores struct {
	State    StateStore
	Counter  CounterStore
	Schedule ScheduleStore
	Control  ControlStore
}

func (c *LibradosConn) NewWorkerStores(effectiveNS string) (*WorkerStores, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	ioctxState, err := c.conn.OpenIOContext(c.cfg.StatePool)
	if err != nil {
		return nil, fmt.Errorf("open state pool %q: %w", c.cfg.StatePool, err)
	}
	ioctxState.SetNamespace(effectiveNS)

	ioctxCnt, err := c.conn.OpenIOContext(c.cfg.CounterPool)
	if err != nil {
		ioctxState.Destroy()
		return nil, fmt.Errorf("open counter pool %q: %w", c.cfg.CounterPool, err)
	}
	ioctxCnt.SetNamespace(effectiveNS)

	ioctxSched, err := c.conn.OpenIOContext(c.cfg.SchedulePool)
	if err != nil {
		ioctxState.Destroy()
		ioctxCnt.Destroy()
		return nil, fmt.Errorf("open schedule pool %q: %w", c.cfg.SchedulePool, err)
	}
	ioctxSched.SetNamespace(effectiveNS)

	ioctxControl, err := c.conn.OpenIOContext(c.cfg.ControlPool)
	if err != nil {
		ioctxState.Destroy()
		ioctxCnt.Destroy()
		ioctxSched.Destroy()
		return nil, fmt.Errorf("open control pool %q: %w", c.cfg.ControlPool, err)
	}
	ioctxControl.SetNamespace(effectiveNS)

	c.allIoctx = append(c.allIoctx, ioctxState, ioctxCnt, ioctxSched, ioctxControl)

	return &WorkerStores{
		State:    &libradosStateStore{ioctx: ioctxState},
		Counter:  &libradosCounterStore{ioctx: ioctxCnt},
		Schedule: &libradosScheduleStore{ioctx: ioctxSched},
		Control:  &libradosControlStore{ioctx: ioctxControl},
	}, nil
}

func (c *LibradosConn) NewSchedulerStores(effectiveNS string) (ScheduleStore, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	ioctxSched, err := c.conn.OpenIOContext(c.cfg.SchedulePool)
	if err != nil {
		return nil, fmt.Errorf("open schedule pool %q: %w", c.cfg.SchedulePool, err)
	}
	ioctxSched.SetNamespace(effectiveNS)
	c.allIoctx = append(c.allIoctx, ioctxSched)

	return &libradosScheduleStore{ioctx: ioctxSched}, nil
}

func (c *LibradosConn) NewReconcilerStores(effectiveNS string) (*WorkerStores, error) {
	return c.NewWorkerStores(effectiveNS)
}

// // libradosStateStore
type libradosStateStore struct {
	ioctx *rados.IOContext
}

func (s *libradosStateStore) Read(ctx context.Context, oid, key string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	op := rados.CreateReadOp()
	defer op.Release()
	it := op.GetOmapValuesByKeys([]string{key})
	err := op.Operate(s.ioctx, oid, rados.OperationNoFlag)
	if err != nil {
		if errors.Is(err, rados.ErrNotFound) || errors.Is(err, syscall.ENOENT) {
			return nil, nil // absent
		}
		return nil, mapReadError("read_state", oid, err)
	}
	entry, err := it.Next()
	if err != nil {
		return nil, mapReadError("read_state", oid, err)
	}
	if entry == nil {
		return nil, nil // absent
	}
	return entry.Value, nil
}

func (s *libradosStateStore) ReadPage(ctx context.Context, oid, startAfter string, max int) ([]KV, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	op := rados.CreateReadOp()
	defer op.Release()
	step := op.GetOmapValues(startAfter, "", uint64(max))
	err := op.Operate(s.ioctx, oid, rados.OperationNoFlag)
	if err != nil {
		if errors.Is(err, rados.ErrNotFound) || errors.Is(err, syscall.ENOENT) {
			return nil, false, nil
		}
		return nil, false, mapReadError("read_state_page", oid, err)
	}
	var kvs []KV
	for {
		entry, err := step.Next()
		if err != nil {
			return nil, false, mapReadError("read_state_page", oid, err)
		}
		if entry == nil {
			break
		}
		kvs = append(kvs, KV{Key: entry.Key, Val: entry.Value})
	}
	return kvs, step.More(), nil
}

func (s *libradosStateStore) CAS(ctx context.Context, oid, key string, old, new []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return radosop.Operate(s.ioctx, oid, radosop.CmpSet{
		CreateIdempotent: len(old) == 0,
		CmpEq:            []radosop.KV{{Key: key, Val: old}},
		Set:              []radosop.KV{{Key: key, Val: new}},
	})
}

func (s *libradosStateStore) CASDelete(ctx context.Context, oid, key string, old []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(old) == 0 {
		return fmt.Errorf("%w: CASDelete old must be non-empty", ErrPermanent)
	}
	return radosop.Operate(s.ioctx, oid, radosop.CmpSet{
		CreateIdempotent: false,
		CmpEq:            []radosop.KV{{Key: key, Val: old}},
		Rm:               []string{key},
	})
}

func (s *libradosStateStore) RemoveOID(ctx context.Context, oid string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	err := s.ioctx.Delete(oid)
	if err != nil {
		if errors.Is(err, rados.ErrNotFound) || errors.Is(err, syscall.ENOENT) {
			return nil
		}
		return mapWriteError("remove_state_oid", oid, err)
	}
	return nil
}

func (s *libradosStateStore) ListOIDs(ctx context.Context, fn func(oid string) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	iter, err := s.ioctx.Iter()
	if err != nil {
		return mapReadError("list_state_oids", "", err)
	}
	defer iter.Close()
	for iter.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		oid := iter.Value()
		if err := fn(oid); err != nil {
			return err
		}
	}
	if err := iter.Err(); err != nil {
		return mapReadError("list_state_oids", "", err)
	}
	return nil
}

// libradosScheduleStore
type libradosScheduleStore struct {
	ioctx *rados.IOContext
}

func (s *libradosScheduleStore) ListOIDs(ctx context.Context, fn func(oid string) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	iter, err := s.ioctx.Iter()
	if err != nil {
		return mapReadError("list_schedule_oids", "", err)
	}
	defer iter.Close()
	for iter.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		oid := iter.Value()
		if err := fn(oid); err != nil {
			return err
		}
	}
	if err := iter.Err(); err != nil {
		return mapReadError("list_schedule_oids", "", err)
	}
	return nil
}

func (s *libradosScheduleStore) ReadPage(ctx context.Context, oid, startAfter string, max int) (keys []string, more bool, err error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	op := rados.CreateReadOp()
	defer op.Release()
	step := op.GetOmapValues(startAfter, "", uint64(max))
	err = op.Operate(s.ioctx, oid, rados.OperationNoFlag)
	if err != nil {
		if errors.Is(err, rados.ErrNotFound) || errors.Is(err, syscall.ENOENT) {
			return nil, false, nil
		}
		return nil, false, mapReadError("read_schedule_page", oid, err)
	}
	for {
		entry, err := step.Next()
		if err != nil {
			return nil, false, mapReadError("read_schedule_page", oid, err)
		}
		if entry == nil {
			break
		}
		keys = append(keys, entry.Key)
	}
	return keys, step.More(), nil
}

func (s *libradosScheduleStore) Insert(ctx context.Context, oid, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	op := rados.CreateWriteOp()
	defer op.Release()
	op.Create(rados.CreateIdempotent)
	op.SetOmap(map[string][]byte{key: []byte("1")})
	err := op.Operate(s.ioctx, oid, rados.OperationNoFlag)
	return mapWriteError("insert_schedule", oid, err)
}

func (s *libradosScheduleStore) DeleteKey(ctx context.Context, oid, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	err := s.ioctx.RmOmapKeys(oid, []string{key})
	if err != nil {
		if errors.Is(err, rados.ErrNotFound) || errors.Is(err, syscall.ENOENT) {
			return nil
		}
		return mapWriteError("delete_schedule_key", oid, err)
	}
	return nil
}

func (s *libradosScheduleStore) RemoveOID(ctx context.Context, oid string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	err := s.ioctx.Delete(oid)
	if err != nil {
		if errors.Is(err, rados.ErrNotFound) || errors.Is(err, syscall.ENOENT) {
			return nil
		}
		return mapWriteError("remove_schedule_oid", oid, err)
	}
	return nil
}

func (s *libradosScheduleStore) HasKey(ctx context.Context, oid, key string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	op := rados.CreateReadOp()
	defer op.Release()
	it := op.GetOmapValuesByKeys([]string{key})
	err := op.Operate(s.ioctx, oid, rados.OperationNoFlag)
	if err != nil {
		if errors.Is(err, rados.ErrNotFound) || errors.Is(err, syscall.ENOENT) {
			return false, nil
		}
		return false, mapReadError("has_schedule_key", oid, err)
	}
	entry, err := it.Next()
	if err != nil {
		return false, mapReadError("has_schedule_key", oid, err)
	}
	return entry != nil, nil
}

func (s *libradosScheduleStore) ReadPageVersioned(ctx context.Context, oid, startAfter string, max int) (keys []string, more bool, ver uint64, err error) {
	if err := ctx.Err(); err != nil {
		return nil, false, 0, err
	}
	op := rados.CreateReadOp()
	defer op.Release()
	step := op.GetOmapValues(startAfter, "", uint64(max))
	err = op.Operate(s.ioctx, oid, rados.OperationNoFlag)
	if err != nil {
		if errors.Is(err, rados.ErrNotFound) || errors.Is(err, syscall.ENOENT) {
			return nil, false, 0, nil
		}
		return nil, false, 0, mapReadError("read_schedule_page", oid, err)
	}
	v, err := s.ioctx.GetLastVersion()
	if err != nil {
		return nil, false, 0, mapReadError("read_schedule_page", oid, err)
	}
	for {
		entry, err := step.Next()
		if err != nil {
			return nil, false, 0, mapReadError("read_schedule_page", oid, err)
		}
		if entry == nil {
			break
		}
		keys = append(keys, entry.Key)
	}
	return keys, step.More(), v, nil
}

func (s *libradosScheduleStore) RemoveOIDIfVersion(ctx context.Context, oid string, ver uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	op := rados.CreateWriteOp()
	defer op.Release()
	op.AssertVersion(ver)
	op.Remove()
	err := op.Operate(s.ioctx, oid, rados.OperationNoFlag)
	if err != nil {
		if errors.Is(err, rados.ErrNotFound) || errors.Is(err, syscall.ENOENT) {
			return nil
		}
		if errno, ok := radosop.Errno(err); ok {
			if errno == syscall.ERANGE {
				return ErrVersionMismatch
			}
			if errno == syscall.EOVERFLOW {
				if _, statErr := s.ioctx.Stat(oid); statErr != nil {
					if errors.Is(statErr, rados.ErrNotFound) || errors.Is(statErr, syscall.ENOENT) {
						return nil
					}
					if se, sok := radosop.Errno(statErr); sok && se == syscall.ENOENT {
						return nil
					}
				}
				return ErrVersionMismatch
			}
		}
		if errors.Is(err, syscall.ERANGE) {
			return ErrVersionMismatch
		}
		if errors.Is(err, syscall.EOVERFLOW) {
			if _, statErr := s.ioctx.Stat(oid); statErr != nil {
				if errors.Is(statErr, rados.ErrNotFound) || errors.Is(statErr, syscall.ENOENT) {
					return nil
				}
				if se, sok := radosop.Errno(statErr); sok && se == syscall.ENOENT {
					return nil
				}
			}
			return ErrVersionMismatch
		}
		return mapWriteError("remove_schedule_oid", oid, err)
	}
	return nil
}

// libradosCounterStore
type libradosCounterStore struct {
	ioctx *rados.IOContext
}

func (s *libradosCounterStore) Read(ctx context.Context, oid, key string) (int64, bool, error) {
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	op := rados.CreateReadOp()
	defer op.Release()
	it := op.GetOmapValuesByKeys([]string{key})
	err := op.Operate(s.ioctx, oid, rados.OperationNoFlag)
	if err != nil {
		if errors.Is(err, rados.ErrNotFound) || errors.Is(err, syscall.ENOENT) {
			return 0, false, nil
		}
		return 0, false, mapReadError("read_counter", oid, err)
	}
	entry, err := it.Next()
	if err != nil {
		return 0, false, mapReadError("read_counter", oid, err)
	}
	if entry == nil {
		return 0, false, nil
	}
	val, err := protocol.ParseCanonicalInt64(string(entry.Value))
	if err != nil {
		return 0, true, ErrCounterInvalid
	}
	return val, true, nil
}

func (s *libradosCounterStore) ListOIDs(ctx context.Context, fn func(oid string) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	iter, err := s.ioctx.Iter()
	if err != nil {
		return mapReadError("list_counter_oids", "", err)
	}
	defer iter.Close()
	for iter.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		oid := iter.Value()
		if err := fn(oid); err != nil {
			return err
		}
	}
	if err := iter.Err(); err != nil {
		return mapReadError("list_counter_oids", "", err)
	}
	return nil
}

func (s *libradosCounterStore) ReadPage(ctx context.Context, oid, startAfter string, max int) ([]KV, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	op := rados.CreateReadOp()
	defer op.Release()
	step := op.GetOmapValues(startAfter, "", uint64(max))
	err := op.Operate(s.ioctx, oid, rados.OperationNoFlag)
	if err != nil {
		if errors.Is(err, rados.ErrNotFound) || errors.Is(err, syscall.ENOENT) {
			return nil, false, nil
		}
		return nil, false, mapReadError("read_counter_page", oid, err)
	}
	var kvs []KV
	for {
		entry, err := step.Next()
		if err != nil {
			return nil, false, mapReadError("read_counter_page", oid, err)
		}
		if entry == nil {
			break
		}
		if _, err := protocol.ParseCanonicalInt64(string(entry.Value)); err != nil {
			return nil, false, ErrCounterInvalid
		}
		kvs = append(kvs, KV{Key: entry.Key, Val: entry.Value})
	}
	return kvs, step.More(), nil
}

func (s *libradosCounterStore) ReadRaw(ctx context.Context, oid, key string) ([]byte, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	op := rados.CreateReadOp()
	defer op.Release()
	it := op.GetOmapValuesByKeys([]string{key})
	err := op.Operate(s.ioctx, oid, rados.OperationNoFlag)
	if err != nil {
		if errors.Is(err, rados.ErrNotFound) || errors.Is(err, syscall.ENOENT) {
			return nil, false, nil
		}
		return nil, false, mapReadError("read_counter_raw", oid, err)
	}
	entry, err := it.Next()
	if err != nil {
		return nil, false, mapReadError("read_counter_raw", oid, err)
	}
	if entry == nil {
		return nil, false, nil
	}
	return entry.Value, true, nil
}

func (s *libradosCounterStore) CmpDelete(ctx context.Context, oid, key string, expected []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return radosop.Operate(s.ioctx, oid, radosop.CmpSet{
		CreateIdempotent: false,
		CmpEq:            []radosop.KV{{Key: key, Val: expected}},
		Rm:               []string{key},
	})
}

func (s *libradosCounterStore) RemoveOID(ctx context.Context, oid string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	err := s.ioctx.Delete(oid)
	if err != nil {
		if errors.Is(err, rados.ErrNotFound) || errors.Is(err, syscall.ENOENT) {
			return nil
		}
		return mapWriteError("remove_counter_oid", oid, err)
	}
	return nil
}

// libradosControlStore
type libradosControlStore struct {
	ioctx *rados.IOContext
}

func (s *libradosControlStore) Read(ctx context.Context, tenant, bucketInstance string) (*protocol.BucketControl, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	controlOID := protocol.ControlOID(tenant, bucketInstance)
	op := rados.CreateReadOp()
	defer op.Release()
	fields := protocol.ControlFields
	it := op.GetOmapValuesByKeys(fields)
	err := op.Operate(s.ioctx, controlOID, rados.OperationNoFlag)
	if err != nil {
		if errors.Is(err, rados.ErrNotFound) || errors.Is(err, syscall.ENOENT) {
			return nil, ErrObjectNotFound
		}
		return nil, mapReadError("read_control", controlOID, err)
	}
	m := make(map[string][]byte)
	for {
		entry, err := it.Next()
		if err != nil {
			return nil, mapReadError("read_control", controlOID, err)
		}
		if entry == nil {
			break
		}
		m[entry.Key] = entry.Value
	}
	return protocol.ParseBucketControl(m)
}

func (s *libradosControlStore) ListOIDs(ctx context.Context, fn func(oid string) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	iter, err := s.ioctx.Iter()
	if err != nil {
		return mapReadError("list_control_oids", "", err)
	}
	defer iter.Close()
	for iter.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		oid := iter.Value()
		if err := fn(oid); err != nil {
			return err
		}
	}
	if err := iter.Err(); err != nil {
		return mapReadError("list_control_oids", "", err)
	}
	return nil
}

func (s *libradosControlStore) MarkDeleted(ctx context.Context, tenant, bucketInstance string, day int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if day < 0 {
		return fmt.Errorf("%w: deleted_day cannot be negative", ErrPermanent)
	}
	controlOID := protocol.ControlOID(tenant, bucketInstance)
	return radosop.Operate(s.ioctx, controlOID, radosop.CmpSet{
		CreateIdempotent: false,
		CmpEq: []radosop.KV{
			{Key: protocol.ControlKeyReshardStatus, Val: []byte(protocol.ControlStatusActive)},
		},
		Set: []radosop.KV{
			{Key: protocol.ControlKeyReshardStatus, Val: []byte(protocol.ControlStatusDeleted)},
			{Key: protocol.ControlKeyDeletedDay, Val: []byte(strconv.FormatInt(day, 10))},
		},
	})
}

func (s *libradosControlStore) MarkPurged(ctx context.Context, tenant, bucketInstance string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	controlOID := protocol.ControlOID(tenant, bucketInstance)
	return radosop.Operate(s.ioctx, controlOID, radosop.CmpSet{
		CreateIdempotent: false,
		CmpEq: []radosop.KV{
			{Key: protocol.ControlKeyReshardStatus, Val: []byte(protocol.ControlStatusDeleted)},
		},
		Set: []radosop.KV{
			{Key: protocol.ControlKeyReshardStatus, Val: []byte(protocol.ControlStatusPurged)},
		},
	})
}

// libradosModeStore
type libradosModeStore struct {
	ioctx *rados.IOContext
}

func (s *libradosModeStore) ReadDaySeconds(ctx context.Context) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	op := rados.CreateReadOp()
	defer op.Release()
	it := op.GetOmapValuesByKeys([]string{protocol.ModeKeyDaySeconds})
	err := op.Operate(s.ioctx, protocol.ModeOID, rados.OperationNoFlag)
	if err != nil {
		if errors.Is(err, rados.ErrNotFound) || errors.Is(err, syscall.ENOENT) {
			return 86400, nil
		}
		return 0, mapReadError("read_mode", protocol.ModeOID, err)
	}
	entry, err := it.Next()
	if err != nil {
		return 0, mapReadError("read_mode", protocol.ModeOID, err)
	}
	if entry == nil {
		return 0, ErrModeCorrupt
	}
	ds, err := protocol.ParseDaySeconds(string(entry.Value))
	if err != nil {
		return 0, ErrModeCorrupt
	}
	return ds, nil
}

func (s *libradosModeStore) WriteDaySeconds(ctx context.Context, ds int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if ds < 1 || ds > 86400 {
		return ErrModeCorrupt
	}
	op := rados.CreateWriteOp()
	defer op.Release()
	op.Create(rados.CreateIdempotent)
	op.SetOmap(map[string][]byte{
		protocol.ModeKeyDaySeconds: []byte(strconv.FormatInt(ds, 10)),
	})
	err := op.Operate(s.ioctx, protocol.ModeOID, rados.OperationNoFlag)
	return mapWriteError("write_mode", protocol.ModeOID, err)
}
