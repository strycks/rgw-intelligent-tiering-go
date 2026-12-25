// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Tiering agent Scheduler service (time indexing, schedule scanning, and job dispatch).
// Spec reference: PLAN_v1.md §5.3, §12.1, §12.2, §12.3; docs/PLANS/sched-recon/PLAN_v1.md §4; docs/PLANS/sched-recon/FIX_v1.md §3.2; docs/PLANS/sched-recon/FIX_v2.md §2.3; docs/PLANS/agent-backoff/PLAN_v1.md §6.1; docs/PLANS/sched-scale/PLAN_v1.md §6.1, §6.3, §6.4; docs/PLANS/sched-scale/FIX_v1.md §3.2.
// Key Invariant: Enqueues jobs in ascending day order; suppresses in-flight duplicates; removes only empty closed OIDs; SRI1, SRI2, SSI1, SSI2, SSI3, SSI5, SSI6.
// Boundary: Scans ScheduleStore and pushes to JobQueue; does not read StateStore or perform transitions.

package scheduler

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/strycks/rgw-tiering-agent/internal/clock"
	"github.com/strycks/rgw-tiering-agent/internal/config"
	"github.com/strycks/rgw-tiering-agent/internal/dispatch"
	"github.com/strycks/rgw-tiering-agent/internal/inflight"
	"github.com/strycks/rgw-tiering-agent/internal/job"
	"github.com/strycks/rgw-tiering-agent/internal/observability"
	"github.com/strycks/rgw-tiering-agent/internal/queue"
	"github.com/strycks/rgw-tiering-agent/internal/store"
	"github.com/strycks/rgw-tiering-ingress/protocol"
)

var (
	ErrInvalidOID = errors.New("invalid schedule oid format")
)

type ScheduleOIDInfo struct {
	Raw            string
	Day            int64
	Tenant         string
	BucketInstance string
	ShardVersion   uint64
	Shard          uint64
}

// ClosedDay calculates the last closed day index: DayIndex(nowSec - closeGraceMs/1000, ds) - 1.
func ClosedDay(nowSec int64, closeGraceMs int, ds int64) (int64, error) {
	graceSec := int64(closeGraceMs / 1000)
	adjustedSec := nowSec - graceSec
	if adjustedSec < 0 {
		return 0, errors.New("negative time after subtracting close grace")
	}
	day, err := protocol.DayIndex(adjustedSec, ds)
	if err != nil {
		return 0, err
	}
	return day - 1, nil
}

// ParseScheduleOID parses an OID of the form D.T.B.V.S per PLAN_v1 §12.3.
func ParseScheduleOID(oid string) (*ScheduleOIDInfo, error) {
	parts := strings.Split(oid, ".")
	n := len(parts)
	if n < 5 {
		return nil, fmt.Errorf("%w: expected at least 5 tokens, got %d", ErrInvalidOID, n)
	}

	day, err := protocol.ParseCanonicalInt64(parts[0])
	if err != nil || day < 0 {
		return nil, fmt.Errorf("%w: invalid day token %q", ErrInvalidOID, parts[0])
	}

	tenant := parts[1]

	shardVer, err := protocol.ParseCanonicalUint64(parts[n-2], 0, 18446744073709551615)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid shard version %q", ErrInvalidOID, parts[n-2])
	}

	shardNum, err := protocol.ParseCanonicalUint64(parts[n-1], 0, 18446744073709551615)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid shard number %q", ErrInvalidOID, parts[n-1])
	}

	bucketInstance := strings.Join(parts[2:n-2], ".")
	if bucketInstance == "" {
		return nil, fmt.Errorf("%w: empty bucket instance token", ErrInvalidOID)
	}

	return &ScheduleOIDInfo{
		Raw:            oid,
		Day:            day,
		Tenant:         tenant,
		BucketInstance: bucketInstance,
		ShardVersion:   shardVer,
		Shard:          shardNum,
	}, nil
}

type Selection struct {
	ClosedDay      int64
	FilterDay      *int64
	IncludeOpenDay bool
}

type dueSet struct {
	valid      bool
	closed     int64
	listedAtMs int64
	oids       []*ScheduleOIDInfo // sorted by (Day, Raw)
}

// Guard holds in-memory rate limiting, breaker, and holdoff guards for job dispatching.
type Guard struct {
	Limiter *dispatch.Limiter
	Breaker *dispatch.Breaker
	Holdoff *dispatch.Holdoff
}

type Scheduler struct {
	cfg        *config.ResolvedConfig
	ds         int64
	clk        clock.Clock
	store      store.ScheduleStore
	queue      queue.JobQueue
	inflight   *inflight.Set
	metrics    *observability.Metrics
	logger     *observability.Logger
	passMu     sync.Mutex
	due        dueSet
	guard      Guard
	scanStores []store.ScheduleStore
	reaper     *Reaper
}

func NewScheduler(
	cfg *config.ResolvedConfig,
	ds int64,
	clk clock.Clock,
	s store.ScheduleStore,
	q queue.JobQueue,
	inf *inflight.Set,
	m *observability.Metrics,
	l *observability.Logger,
) *Scheduler {
	return &Scheduler{
		cfg:      cfg,
		ds:       ds,
		clk:      clk,
		store:    s,
		queue:    q,
		inflight: inf,
		metrics:  m,
		logger:   l,
	}
}

// SetGuard configures the dispatch guards for the scheduler.
func (s *Scheduler) SetGuard(g Guard) {
	s.guard = g
}

// SetScanStores configures reader stores for Tick (len = window K).
func (s *Scheduler) SetScanStores(stores []store.ScheduleStore) {
	s.scanStores = stores
}

// SetReaper configures the background reaper for empty schedule OIDs.
func (s *Scheduler) SetReaper(r *Reaper) {
	s.reaper = r
}

// listDue lists the schedule pool and returns OIDs with Day <= maxDay (and == FilterDay when set),
// sorted by (Day, Raw). It counts schedule_oid_listings, oid_unparsed and, on error, list_error + diag list_oids.
func (s *Scheduler) listDue(ctx context.Context, sel Selection, maxDay int64) ([]*ScheduleOIDInfo, error) {
	if s.metrics != nil {
		s.metrics.IncScheduleOidListings()
	}

	var oids []*ScheduleOIDInfo
	listErr := s.store.ListOIDs(ctx, func(oid string) error {
		info, err := ParseScheduleOID(oid)
		if err != nil {
			if s.metrics != nil {
				s.metrics.IncOidUnparsed()
			}
			return nil // skip unparsed
		}

		// Invariant: SSI3: Agent only lists/dispatches OIDs with S mod agent_shard_count == agent_shard_index (when agent_shard_count > 1).
		if c := s.cfg.AgentShardCount; c > 1 && info.Shard%uint64(c) != uint64(s.cfg.AgentShardIndex) {
			if s.metrics != nil {
				s.metrics.IncScheduleOidForeign()
			}
			return nil
		}
		if s.reaper != nil && s.reaper.Pending(info.Raw) {
			return nil
		}

		if sel.FilterDay != nil && info.Day != *sel.FilterDay {
			return nil
		}
		if info.Day <= maxDay {
			oids = append(oids, info)
		}
		return nil
	})

	if listErr != nil {
		if s.metrics != nil {
			s.metrics.IncListError()
		}
		if s.logger != nil {
			_ = s.logger.Diag(observability.DiagLog{
				Component: "scheduler",
				Op:        "list_oids",
				Level:     "error",
				Error:     listErr.Error(),
			})
		}
		return nil, listErr
	}

	// Sort oids by (Day ascending, OID raw bytes ascending)
	sort.Slice(oids, func(i, j int) bool {
		if oids[i].Day != oids[j].Day {
			return oids[i].Day < oids[j].Day
		}
		return oids[i].Raw < oids[j].Raw
	})

	return oids, nil
}

// isCtxErr reports whether err is a context cancellation or deadline error.
func isCtxErr(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

func (s *Scheduler) pushKeys(ctx context.Context, info *ScheduleOIDInfo, keys []string) error {
	nowMs := uint64(s.clk.Now().UnixNano() / int64(time.Millisecond))
	for _, k := range keys {
		j := job.Job{
			Day:            info.Day,
			Tenant:         info.Tenant,
			BucketInstance: info.BucketInstance,
			ShardVersion:   info.ShardVersion,
			Shard:          info.Shard,
			Key:            k,
		}

		// Invariant: ABI3: Holdoff only delays dispatch: does not delete, modify schedule entry, state or counter.
		if s.guard.Holdoff.Blocked(j.InflightKey(), nowMs) {
			if s.metrics != nil {
				s.metrics.IncHoldoffSkipped()
			}
			continue
		}

		if !s.inflight.TryAdd(j.InflightKey()) {
			continue
		}

		if err := s.guard.Breaker.WaitClosed(ctx); err != nil {
			s.inflight.Remove(j.InflightKey())
			return err
		}

		slept, err := s.guard.Limiter.Wait(ctx)
		if err != nil {
			s.inflight.Remove(j.InflightKey())
			return err
		}
		if slept && s.metrics != nil {
			s.metrics.IncDispatchThrottled()
		}

		if err := s.queue.Push(ctx, j); err != nil {
			s.inflight.Remove(j.InflightKey())
			return err
		}
		if s.metrics != nil {
			s.metrics.IncJobsPushed()
		}
	}
	return nil
}

// processFirstPage handles the first page result for one OID.
// Returns (keepInCache, err).
func (s *Scheduler) processFirstPage(ctx context.Context, info *ScheduleOIDInfo, keys []string, more bool, ver uint64, readErr error, useReaper bool) (bool, error) {
	if readErr != nil {
		if isCtxErr(readErr) {
			return true, readErr
		}
		if s.metrics != nil {
			s.metrics.IncListError()
		}
		if s.logger != nil {
			_ = s.logger.Diag(observability.DiagLog{
				Component: "scheduler",
				Op:        "read_page",
				Level:     "warn",
				Oid:       info.Raw,
				Error:     readErr.Error(),
			})
		}
		return true, nil
	}

	pageSize := s.cfg.SchedulePageSize
	if pageSize <= 0 {
		pageSize = 256
	}

	if len(keys) == 0 && !more {
		// Empty OID: remove only if closed_day(now) covers it
		currentNowSec := s.clk.Now().Unix()
		currentClosed, cErr := ClosedDay(currentNowSec, s.cfg.CloseGraceMs, s.ds)
		if cErr == nil && info.Day <= currentClosed {
			if useReaper && s.reaper != nil {
				res := s.reaper.Enqueue(info.Raw, ver)
				if res == ReapAccepted || res == ReapAlreadyPending {
					return false, nil
				}
				// ReapFull -> keep in cache
				return true, nil
			}

			// Invariant: SSI1: Scheduler only removes schedule OID via RemoveOIDIfVersion with version observed from empty first page, when Day <= closed_day(now).
			rErr := s.store.RemoveOIDIfVersion(ctx, info.Raw, ver)
			if rErr == nil {
				if s.metrics != nil {
					s.metrics.IncScheduleOidRemoved()
				}
				return false, nil
			}
			if errors.Is(rErr, store.ErrVersionMismatch) {
				if s.metrics != nil {
					s.metrics.IncScheduleReapVersionMismatch()
				}
				return true, nil
			}
			if isCtxErr(rErr) {
				return true, rErr
			}
			if s.logger != nil {
				_ = s.logger.Diag(observability.DiagLog{
					Component: "scheduler",
					Op:        "remove_oid",
					Level:     "warn",
					Oid:       info.Raw,
					Error:     rErr.Error(),
				})
			}
			return true, nil
		}
		// Day > closed(now) -> keep in cache
		return true, nil
	}

	if err := s.pushKeys(ctx, info, keys); err != nil {
		return true, err
	}

	if more {
		startAfter := ""
		if len(keys) > 0 {
			startAfter = keys[len(keys)-1]
		}
		for {
			if err := ctx.Err(); err != nil {
				return true, err
			}
			nextKeys, nextMore, err := s.store.ReadPage(ctx, info.Raw, startAfter, pageSize)
			if err != nil {
				if isCtxErr(err) {
					return true, err
				}
				if s.metrics != nil {
					s.metrics.IncListError()
				}
				if s.logger != nil {
					_ = s.logger.Diag(observability.DiagLog{
						Component: "scheduler",
						Op:        "read_page",
						Level:     "warn",
						Oid:       info.Raw,
						Error:     err.Error(),
					})
				}
				return true, nil
			}

			if err := s.pushKeys(ctx, info, nextKeys); err != nil {
				return true, err
			}

			if !nextMore || len(nextKeys) == 0 {
				break
			}
			startAfter = nextKeys[len(nextKeys)-1]
		}
	}

	return true, nil
}

// RunPass executes a single scheduler scan over schedule OIDs per FIX_v1 §5.1.
func (s *Scheduler) RunPass(ctx context.Context, sel Selection) error {
	s.passMu.Lock()
	defer s.passMu.Unlock()

	if err := ctx.Err(); err != nil {
		return err
	}

	if s.metrics != nil {
		s.metrics.IncPasses()
	}

	nowSec := s.clk.Now().Unix()
	today, err := protocol.DayIndex(nowSec, s.ds)
	if err != nil {
		if s.logger != nil {
			_ = s.logger.Diag(observability.DiagLog{
				Component: "scheduler",
				Op:        "day_index",
				Level:     "error",
				Error:     err.Error(),
			})
		}
		return err
	}

	maxDay := sel.ClosedDay
	if sel.IncludeOpenDay {
		maxDay = today
	}

	oids, err := s.listDue(ctx, sel, maxDay)
	if err != nil {
		return err
	}

	pageSize := s.cfg.SchedulePageSize
	if pageSize <= 0 {
		pageSize = 256
	}

	for _, info := range oids {
		if err := ctx.Err(); err != nil {
			return err
		}
		keys, more, ver, err := s.store.ReadPageVersioned(ctx, info.Raw, "", pageSize)
		_, pErr := s.processFirstPage(ctx, info, keys, more, ver, err, false)
		if pErr != nil {
			return pErr
		}
	}

	return nil
}

// Tick runs one pass of the run loop for closed day closed, using the cached due set (D1).
func (s *Scheduler) Tick(ctx context.Context, closed int64) error {
	s.passMu.Lock()
	defer s.passMu.Unlock()

	if err := ctx.Err(); err != nil {
		return err
	}

	if s.metrics != nil {
		s.metrics.IncPasses()
	}

	nowMs := s.clk.Now().UnixMilli()
	// Invariant: SRI2: Tick lists pool when no valid cache, closed day changes, or relist interval expires; listing error invalidates cache.
	relist := !s.due.valid || closed != s.due.closed ||
		(s.cfg.SchedulerRelistIntervalMs > 0 && nowMs-s.due.listedAtMs >= int64(s.cfg.SchedulerRelistIntervalMs))
	if relist {
		oids, err := s.listDue(ctx, Selection{ClosedDay: closed}, closed)
		if err != nil {
			s.due.valid = false
			if s.metrics != nil {
				s.metrics.SetScheduleDueOids(0)
			}
			return err
		}
		s.due = dueSet{valid: true, closed: closed, listedAtMs: nowMs, oids: oids}
	}

	n := len(s.due.oids)
	if n == 0 {
		if s.metrics != nil {
			s.metrics.SetScheduleDueOids(0)
		}
		return nil
	}

	pageSize := s.cfg.SchedulePageSize
	if pageSize <= 0 {
		pageSize = 256
	}

	K := len(s.scanStores)
	var poolStores []store.ScheduleStore
	if K <= 0 {
		K = 1
		poolStores = []store.ScheduleStore{s.store}
	} else {
		poolStores = s.scanStores
	}

	sem := make(chan struct{}, K)
	jobCh := make(chan int)
	type pageResult struct {
		keys []string
		more bool
		ver  uint64
		err  error
	}
	results := make([]chan pageResult, n)
	for i := range results {
		results[i] = make(chan pageResult, 1)
	}

	readerCtx, cancelReaders := context.WithCancel(ctx)
	defer cancelReaders()

	var readerWg sync.WaitGroup
	var producerWg sync.WaitGroup

	// Start K reader workers upfront
	for w := 0; w < K; w++ {
		st := poolStores[w]
		readerWg.Add(1)
		go func(workerStore store.ScheduleStore) {
			defer readerWg.Done()
			for {
				select {
				case <-readerCtx.Done():
					return
				case idx, ok := <-jobCh:
					if !ok {
						return
					}
					// Invariant: SSI5: Each ScheduleStore used to read/assert version is used by at most one goroutine at a time.
					keys, more, ver, rErr := workerStore.ReadPageVersioned(readerCtx, s.due.oids[idx].Raw, "", pageSize)
					select {
					case results[idx] <- pageResult{keys: keys, more: more, ver: ver, err: rErr}:
					case <-readerCtx.Done():
						return
					}
				}
			}
		}(st)
	}

	producerWg.Add(1)
	go func() {
		defer producerWg.Done()
		for i := 0; i < n; i++ {
			select {
			case <-readerCtx.Done():
				return
			case sem <- struct{}{}:
			}
			select {
			case <-readerCtx.Done():
				return
			case jobCh <- i:
			}
		}
	}()

	keep := make([]*ScheduleOIDInfo, 0, n)
	var tickErr error
	var processedCount int

	for next := 0; next < n; next++ {
		var res pageResult
		select {
		case <-ctx.Done():
			tickErr = ctx.Err()
		case res = <-results[next]:
		}

		if tickErr != nil {
			break
		}

		// Invariant: SSI2: Jobs pushed in (D, OID) order then key order in each pass, independent of concurrency.
		keepInCache, pErr := s.processFirstPage(ctx, s.due.oids[next], res.keys, res.more, res.ver, res.err, true)
		if pErr != nil {
			tickErr = pErr
			break
		}
		if keepInCache {
			// Invariant: SRI1: Due schedule OIDs retain only unremoved OIDs with Day <= closed_day.
			keep = append(keep, s.due.oids[next])
		}
		processedCount++

		// Free slot in window
		select {
		case <-sem:
		default:
		}
	}

	cancelReaders()
	producerWg.Wait()
	readerWg.Wait()

	// Invariant: SSI6: Due cache only holds OIDs not removed and not handed to reaper, with Day <= closed.
	if tickErr != nil {
		s.due.oids = append(keep, s.due.oids[processedCount:]...)
	} else {
		s.due.oids = keep
	}
	if s.metrics != nil {
		s.metrics.SetScheduleDueOids(len(s.due.oids))
	}

	return tickErr
}

// Run starts the periodic scheduler tick loop until ctx is canceled.
func (s *Scheduler) Run(ctx context.Context) error {
	tickDuration := time.Duration(s.cfg.SchedulerTickMs) * time.Millisecond
	if tickDuration <= 0 {
		tickDuration = 60 * time.Second
	}

	ticker := time.NewTicker(tickDuration)
	defer ticker.Stop()

	// Initial pass
	nowSec := s.clk.Now().Unix()
	closed, err := ClosedDay(nowSec, s.cfg.CloseGraceMs, s.ds)
	if err != nil {
		if s.logger != nil {
			_ = s.logger.Diag(observability.DiagLog{
				Component: "scheduler",
				Op:        "day_index",
				Level:     "error",
				Error:     err.Error(),
			})
		}
	} else {
		_ = s.Tick(ctx, closed)
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			nowSec := s.clk.Now().Unix()
			closed, err := ClosedDay(nowSec, s.cfg.CloseGraceMs, s.ds)
			if err != nil {
				if s.logger != nil {
					_ = s.logger.Diag(observability.DiagLog{
						Component: "scheduler",
						Op:        "day_index",
						Level:     "error",
						Error:     err.Error(),
					})
				}
				continue
			}
			_ = s.Tick(ctx, closed)
		}
	}
}
