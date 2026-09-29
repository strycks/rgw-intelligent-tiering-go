// Purpose: Tiering agent Reconciler service (discovering lost hints and repairing schedule entries).
// Spec reference: docs/PLANS/agent/FIX_v1.md §5.11, §5.8, PLAN_v1.md §16.
// Key Invariant: Inserts hints only for un-evaluated or un-indexed delta; rate-limited token budget on all RADOS boundaries.
// Boundary: Subcommand reconcile logic; accesses ControlStore, CounterStore, StateStore, ScheduleStore.

package reconcile

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/strycks/rgw-tiering-agent/internal/clock"
	"github.com/strycks/rgw-tiering-agent/internal/config"
	"github.com/strycks/rgw-tiering-agent/internal/countersum"
	"github.com/strycks/rgw-tiering-agent/internal/observability"
	"github.com/strycks/rgw-tiering-agent/internal/state"
	"github.com/strycks/rgw-tiering-agent/internal/store"
	"github.com/strycks/rgw-tiering-ingress/protocol"
)

type Summary struct {
	Event       string `json:"event"`
	Controls    int    `json:"controls"`
	CounterOIDs int    `json:"counter_oids"`
	Keys        int    `json:"keys"`
	Hints       int    `json:"hints"`
	Errors      int    `json:"errors"`
}

type ReconcileHintLog struct {
	Ts             string `json:"ts"`
	Event          string `json:"event"`
	DryRun         bool   `json:"dry_run"`
	Tenant         string `json:"tenant"`
	BucketInstance string `json:"bucket_instance"`
	ShardVersion   uint64 `json:"shard_version"`
	Shard          uint64 `json:"shard"`
	KeyHex         string `json:"key_hex"`
	Day            int64  `json:"day"`
	Inserted       bool   `json:"inserted"`
}

type Limiter interface {
	Wait(ctx context.Context) error
}

type tokenBucket struct {
	rate       float64
	capacity   float64
	tokens     float64
	lastUpdate time.Time
}

func newTokenBucket(opsPerSec int) *tokenBucket {
	if opsPerSec <= 0 {
		opsPerSec = 100
	}
	return &tokenBucket{
		rate:       float64(opsPerSec),
		capacity:   float64(opsPerSec),
		tokens:     float64(opsPerSec),
		lastUpdate: time.Now(),
	}
}

func (tb *tokenBucket) Wait(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		now := time.Now()
		elapsed := now.Sub(tb.lastUpdate).Seconds()
		tb.lastUpdate = now
		tb.tokens += elapsed * tb.rate
		if tb.tokens > tb.capacity {
			tb.tokens = tb.capacity
		}

		if tb.tokens >= 1.0 {
			tb.tokens -= 1.0
			return nil
		}

		sleepSec := (1.0 - tb.tokens) / tb.rate
		time.Sleep(time.Duration(sleepSec * float64(time.Second)))
	}
}

type rateLimitedCounterStore struct {
	cs      store.CounterStore
	limiter Limiter
}

func (s *rateLimitedCounterStore) Read(ctx context.Context, oid, key string) (int64, bool, error) {
	if err := s.limiter.Wait(ctx); err != nil {
		return 0, false, err
	}
	return s.cs.Read(ctx, oid, key)
}

func (s *rateLimitedCounterStore) ListOIDs(ctx context.Context, fn func(oid string) error) error {
	return s.cs.ListOIDs(ctx, fn)
}

func (s *rateLimitedCounterStore) ReadPage(ctx context.Context, oid, startAfter string, max int) ([]store.KV, bool, error) {
	return s.cs.ReadPage(ctx, oid, startAfter, max)
}

func (s *rateLimitedCounterStore) ReadRaw(ctx context.Context, oid, key string) ([]byte, bool, error) {
	if err := s.limiter.Wait(ctx); err != nil {
		return nil, false, err
	}
	return s.cs.ReadRaw(ctx, oid, key)
}

func (s *rateLimitedCounterStore) CmpDelete(ctx context.Context, oid, key string, expected []byte) error {
	return s.cs.CmpDelete(ctx, oid, key, expected)
}

func (s *rateLimitedCounterStore) RemoveOID(ctx context.Context, oid string) error {
	return s.cs.RemoveOID(ctx, oid)
}

type Reconciler struct {
	cfg          *config.ResolvedConfig
	ds           int64
	ingressIDs   []uint32
	ingressSet   map[uint32]struct{}
	clk          clock.Clock
	stateStore   store.StateStore
	counterStore store.CounterStore
	schedStore   store.ScheduleStore
	ctlStore     store.ControlStore
	limiter      Limiter
}

func NewReconciler(
	cfg *config.ResolvedConfig,
	ds int64,
	ingressIDs []uint32,
	clk clock.Clock,
	stateStore store.StateStore,
	counterStore store.CounterStore,
	schedStore store.ScheduleStore,
	ctlStore store.ControlStore,
) *Reconciler {
	set := make(map[uint32]struct{}, len(ingressIDs))
	for _, id := range ingressIDs {
		set[id] = struct{}{}
	}
	return &Reconciler{
		cfg:          cfg,
		ds:           ds,
		ingressIDs:   ingressIDs,
		ingressSet:   set,
		clk:          clk,
		stateStore:   stateStore,
		counterStore: counterStore,
		schedStore:   schedStore,
		ctlStore:     ctlStore,
		limiter:      newTokenBucket(cfg.ReconcileOpsPerSec),
	}
}

func (r *Reconciler) SetLimiter(l Limiter) {
	r.limiter = l
}

type controlEntry struct {
	tenant         string
	bucketInstance string
	ctl            *protocol.BucketControl
}

func (r *Reconciler) Run(ctx context.Context, dryRun bool, out io.Writer) (*Summary, error) {
	if out == nil {
		out = os.Stdout
	}

	summary := &Summary{
		Event: "reconcile_summary",
	}

	nowSec := r.clk.Now().Unix()
	today, err := protocol.DayIndex(nowSec, r.ds)
	if err != nil {
		return summary, fmt.Errorf("failed to compute today day index: %w", err)
	}

	// 1. Controls discovery
	controls := make(map[string]*controlEntry)

	// Listing state OIDs: 1 token before opening iterator per FIX_v1 §5.11
	if err := r.limiter.Wait(ctx); err != nil {
		return summary, err
	}
	stateOidCount := 0
	listStateErr := r.ctlStore.ListStateOIDs(ctx, func(oid string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		stateOidCount++
		if stateOidCount%1000 == 0 {
			if err := r.limiter.Wait(ctx); err != nil {
				return err
			}
		}

		parts := strings.SplitN(oid, ".", 2)
		if len(parts) != 2 {
			return nil
		}
		t := parts[0]
		b := parts[1]

		// 1 token for ControlStore.Read
		if err := r.limiter.Wait(ctx); err != nil {
			return err
		}
		ctl, err := r.ctlStore.Read(ctx, t, b)
		if err == nil && ctl != nil {
			key := t + "\x00" + b
			controls[key] = &controlEntry{
				tenant:         t,
				bucketInstance: b,
				ctl:            ctl,
			}
		}
		return nil
	})
	if listStateErr != nil {
		return summary, fmt.Errorf("error listing state oids: %w", listStateErr)
	}
	summary.Controls = len(controls)

	// 2. Scan counter OIDs
	var matchedCounterOIDs []struct {
		oid            string
		tenant         string
		bucketInstance string
		shardVersion   uint64
		shardNumber    uint64
	}

	// Listing counter OIDs: 1 token before opening iterator
	if err := r.limiter.Wait(ctx); err != nil {
		return summary, err
	}
	cntOidCount := 0
	listCntErr := r.counterStore.ListOIDs(ctx, func(oid string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		cntOidCount++
		if cntOidCount%1000 == 0 {
			if err := r.limiter.Wait(ctx); err != nil {
				return err
			}
		}

		// Find matching control (T, B)
		for _, entry := range controls {
			prefix := entry.tenant + "." + entry.bucketInstance + "."
			if strings.HasPrefix(oid, prefix) {
				rem := oid[len(prefix):]
				subParts := strings.Split(rem, ".")
				if len(subParts) == 3 {
					v, err1 := protocol.ParseCanonicalUint64(subParts[0], 0, 18446744073709551615)
					i, err2 := protocol.ParseCanonicalUint64(subParts[1], 1, 4294967295)
					s, err3 := protocol.ParseCanonicalUint64(subParts[2], 0, 18446744073709551615)

					if err1 == nil && err2 == nil && err3 == nil {
						if v == entry.ctl.ShardVersion && s < entry.ctl.NumShards {
							if _, ok := r.ingressSet[uint32(i)]; ok {
								matchedCounterOIDs = append(matchedCounterOIDs, struct {
									oid            string
									tenant         string
									bucketInstance string
									shardVersion   uint64
									shardNumber    uint64
								}{
									oid:            oid,
									tenant:         entry.tenant,
									bucketInstance: entry.bucketInstance,
									shardVersion:   v,
									shardNumber:    s,
								})
								break
							}
						}
					}
				}
			}
		}
		return nil
	})
	if listCntErr != nil {
		return summary, fmt.Errorf("error listing counter oids: %w", listCntErr)
	}
	summary.CounterOIDs = len(matchedCounterOIDs)

	seenKeys := make(map[string]struct{})
	pageSize := r.cfg.SchedulePageSize
	if pageSize <= 0 {
		pageSize = 256
	}

	rateLimitedCS := &rateLimitedCounterStore{
		cs:      r.counterStore,
		limiter: r.limiter,
	}

	for _, cntInfo := range matchedCounterOIDs {
		startAfter := ""
		for {
			if err := ctx.Err(); err != nil {
				return summary, err
			}
			// 1 token for ReadPage
			if err := r.limiter.Wait(ctx); err != nil {
				return summary, err
			}
			kvs, more, err := r.counterStore.ReadPage(ctx, cntInfo.oid, startAfter, pageSize)
			if err != nil {
				summary.Errors++
				break
			}

			for _, kv := range kvs {
				if err := ctx.Err(); err != nil {
					return summary, err
				}

				keyDedup := fmt.Sprintf("%s\x00%s\x00%d\x00%d\x00%s",
					cntInfo.tenant, cntInfo.bucketInstance, cntInfo.shardVersion, cntInfo.shardNumber, kv.Key)

				if _, seen := seenKeys[keyDedup]; seen {
					continue
				}
				seenKeys[keyDedup] = struct{}{}
				summary.Keys++

				// Aggregate total counter across all ingress IDs via countersum.Total (charges 1 token per Read)
				tot, err := countersum.Total(ctx, rateLimitedCS, r.ingressIDs, cntInfo.tenant, cntInfo.bucketInstance, cntInfo.shardVersion, cntInfo.shardNumber, kv.Key)
				if err != nil {
					if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
						return summary, err
					}
					summary.Errors++
					continue
				}

				// Read state: 1 token for StateStore.Read
				oidState := protocol.StateOID(cntInfo.tenant, cntInfo.bucketInstance, cntInfo.shardVersion, cntInfo.shardNumber)
				if err := r.limiter.Wait(ctx); err != nil {
					return summary, err
				}
				raw, err := r.stateStore.Read(ctx, oidState, kv.Key)
				if err != nil {
					summary.Errors++
					continue
				}

				needsHint := false
				if raw == nil {
					needsHint = true
				} else {
					st, err := state.Decode(raw)
					if err != nil {
						summary.Errors++
						continue
					}
					if tot > st.LastCnt {
						needsHint = true
					}
				}

				if needsHint {
					summary.Hints++
					inserted := false
					if !dryRun {
						todayOID, _ := protocol.ScheduleOID(today, cntInfo.tenant, cntInfo.bucketInstance, cntInfo.shardVersion, cntInfo.shardNumber)
						// 1 token for Insert
						if err := r.limiter.Wait(ctx); err != nil {
							return summary, err
						}
						if err := r.schedStore.Insert(ctx, todayOID, kv.Key); err != nil {
							summary.Errors++
						} else {
							inserted = true
						}
					}
					hintLog := ReconcileHintLog{
						Ts:             r.clk.Now().UTC().Format(time.RFC3339Nano),
						Event:          "reconcile_hint",
						DryRun:         dryRun,
						Tenant:         cntInfo.tenant,
						BucketInstance: cntInfo.bucketInstance,
						ShardVersion:   cntInfo.shardVersion,
						Shard:          cntInfo.shardNumber,
						KeyHex:         observability.KeyToHex(kv.Key),
						Day:            today,
						Inserted:       inserted,
					}
					data, err := json.Marshal(hintLog)
					if err == nil {
						fmt.Fprintf(out, "%s\n", data)
					}
				}
			}

			if !more || len(kvs) == 0 {
				break
			}
			startAfter = kvs[len(kvs)-1].Key
		}
	}

	data, err := json.Marshal(summary)
	if err == nil {
		fmt.Fprintf(out, "%s\n", data)
	}
	return summary, nil
}
