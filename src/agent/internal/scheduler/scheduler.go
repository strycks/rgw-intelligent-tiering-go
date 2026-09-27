// Purpose: Tiering agent Scheduler service (time indexing, schedule scanning, and job dispatch).
// Spec reference: PLAN_v1.md §5.3, §12.1, §12.2, §12.3.
// Key Invariant: Enqueues jobs in ascending day order; suppresses in-flight duplicates; removes only empty closed OIDs.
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

type Scheduler struct {
	cfg      *config.ResolvedConfig
	ds       int64
	clk      clock.Clock
	store    store.ScheduleStore
	queue    queue.JobQueue
	inflight *inflight.Set
	metrics  *observability.Metrics
	logger   *observability.Logger
	passMu   sync.Mutex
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

	var oids []*ScheduleOIDInfo
	listErr := s.store.ListOIDs(ctx, func(oid string) error {
		info, err := ParseScheduleOID(oid)
		if err != nil {
			if s.metrics != nil {
				s.metrics.IncOidUnparsed()
			}
			return nil // skip unparsed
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
		return listErr
	}

	// Sort oids by (Day ascending, OID raw bytes ascending)
	sort.Slice(oids, func(i, j int) bool {
		if oids[i].Day != oids[j].Day {
			return oids[i].Day < oids[j].Day
		}
		return oids[i].Raw < oids[j].Raw
	})

	pageSize := s.cfg.SchedulePageSize
	if pageSize <= 0 {
		pageSize = 256
	}

	for _, info := range oids {
		if err := ctx.Err(); err != nil {
			return err
		}
		startAfter := ""
		firstPage := true

		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			keys, more, err := s.store.ReadPage(ctx, info.Raw, startAfter, pageSize)
			if err != nil {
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
				break
			}

			if firstPage && len(keys) == 0 && !more {
				// Empty OID: remove only if closed_day(now) covers it
				currentNowSec := s.clk.Now().Unix()
				currentClosed, cErr := ClosedDay(currentNowSec, s.cfg.CloseGraceMs, s.ds)
				if cErr == nil && info.Day <= currentClosed {
					rErr := s.store.RemoveOID(ctx, info.Raw)
					if rErr != nil {
						if s.logger != nil {
							_ = s.logger.Diag(observability.DiagLog{
								Component: "scheduler",
								Op:        "remove_oid",
								Level:     "warn",
								Oid:       info.Raw,
								Error:     rErr.Error(),
							})
						}
					} else {
						if s.metrics != nil {
							s.metrics.IncScheduleOidRemoved()
						}
					}
				}
				break
			}
			firstPage = false

			for _, k := range keys {
				j := job.Job{
					Day:            info.Day,
					Tenant:         info.Tenant,
					BucketInstance: info.BucketInstance,
					ShardVersion:   info.ShardVersion,
					Shard:          info.Shard,
					Key:            k,
				}

				if !s.inflight.TryAdd(j.InflightKey()) {
					continue
				}

				if err := s.queue.Push(ctx, j); err != nil {
					s.inflight.Remove(j.InflightKey())
					return err
				}
				if s.metrics != nil {
					s.metrics.IncJobsPushed()
				}
			}

			if !more || len(keys) == 0 {
				break
			}
			startAfter = keys[len(keys)-1]
		}
	}

	return nil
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
		_ = s.RunPass(ctx, Selection{ClosedDay: closed})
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
			_ = s.RunPass(ctx, Selection{ClosedDay: closed})
		}
	}
}
