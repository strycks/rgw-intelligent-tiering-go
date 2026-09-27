// Purpose: Tiering agent Reconciler service (discovering lost hints and repairing schedule entries).
// Spec reference: PLAN_v1.md §16, §21.1 (U-RC-01).
// Key Invariant: Inserts hints only for un-evaluated or un-indexed delta; never mutates state, cnt, or control.
// Boundary: Subcommand reconcile logic; accesses ControlStore, CounterStore, StateStore, ScheduleStore.

package reconcile

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/strycks/rgw-tiering-agent/internal/clock"
	"github.com/strycks/rgw-tiering-agent/internal/config"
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
	limiter      *tokenBucket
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

type controlEntry struct {
	tenant         string
	bucketInstance string
	ctl            *protocol.BucketControl
}

func (r *Reconciler) Run(ctx context.Context, dryRun bool, out io.Writer) (*Summary, error) {
	if out == nil {
		out = os.Stdout
	}

	nowSec := r.clk.Now().Unix()
	today, err := protocol.DayIndex(nowSec, r.ds)
	if err != nil {
		return nil, fmt.Errorf("failed to compute today day index: %w", err)
	}

	summary := &Summary{
		Event: "reconcile_summary",
	}

	// 1. Controls discovery
	controls := make(map[string]*controlEntry)
	listStateErr := r.ctlStore.ListStateOIDs(ctx, func(oid string) error {
		parts := strings.SplitN(oid, ".", 2)
		if len(parts) != 2 {
			return nil
		}
		t := parts[0]
		b := parts[1]

		_ = r.limiter.Wait(ctx)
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
		return nil, fmt.Errorf("error listing state oids: %w", listStateErr)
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

	listCntErr := r.counterStore.ListOIDs(ctx, func(oid string) error {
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
		return nil, fmt.Errorf("error listing counter oids: %w", listCntErr)
	}
	summary.CounterOIDs = len(matchedCounterOIDs)

	seenKeys := make(map[string]struct{})
	pageSize := r.cfg.SchedulePageSize
	if pageSize <= 0 {
		pageSize = 256
	}

	for _, cntInfo := range matchedCounterOIDs {
		startAfter := ""
		for {
			_ = r.limiter.Wait(ctx)
			kvs, more, err := r.counterStore.ReadPage(ctx, cntInfo.oid, startAfter, pageSize)
			if err != nil {
				summary.Errors++
				break
			}

			for _, kv := range kvs {
				keyDedup := fmt.Sprintf("%s\x00%s\x00%d\x00%d\x00%s",
					cntInfo.tenant, cntInfo.bucketInstance, cntInfo.shardVersion, cntInfo.shardNumber, kv.Key)

				if _, seen := seenKeys[keyDedup]; seen {
					continue
				}
				seenKeys[keyDedup] = struct{}{}
				summary.Keys++

				// Aggregate total counter across all ingress IDs
				var tot int64
				var cntReadErr error
				for _, ingID := range r.ingressIDs {
					cOID := protocol.CounterOID(cntInfo.tenant, cntInfo.bucketInstance, cntInfo.shardVersion, ingID, cntInfo.shardNumber)
					_ = r.limiter.Wait(ctx)
					v, present, err := r.counterStore.Read(ctx, cOID, kv.Key)
					if err != nil {
						cntReadErr = err
						break
					}
					if present {
						tot += v
					}
				}

				if cntReadErr != nil {
					summary.Errors++
					continue
				}

				// Read state
				oidState := protocol.StateOID(cntInfo.tenant, cntInfo.bucketInstance, cntInfo.shardVersion, cntInfo.shardNumber)
				_ = r.limiter.Wait(ctx)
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
					if !dryRun {
						todayOID, _ := protocol.ScheduleOID(today, cntInfo.tenant, cntInfo.bucketInstance, cntInfo.shardVersion, cntInfo.shardNumber)
						_ = r.limiter.Wait(ctx)
						if err := r.schedStore.Insert(ctx, todayOID, kv.Key); err != nil {
							summary.Errors++
						}
					} else {
						fmt.Fprintf(out, "dry-run: insert hint for key %q into day %d\n", kv.Key, today)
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
