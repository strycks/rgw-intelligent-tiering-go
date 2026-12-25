// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Tiering agent Reconciler service (discovering lost hints and repairing schedule entries).
// Spec reference: docs/PLANS/agent/FIX_v1.md section 5.11, section 5.8, PLAN_v1.md section 16; docs/PLANS/agent/FIX_v2.md §5.3; docs/PLANS/agent/FIX_v3.md §5.6, §6; docs/PLANS/sched-recon/PLAN_v1.md §5, §6.
// Key Invariant: Inserts hints only for un-evaluated or un-indexed delta; rate-limited token budget on all RADOS boundaries; SRI3, SRI4, SRI5.
// Boundary: Subcommand reconcile logic; accesses ControlStore, CounterStore, StateStore, ScheduleStore.

package reconcile

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/strycks/rgw-tiering-agent/internal/clock"
	"github.com/strycks/rgw-tiering-agent/internal/config"
	"github.com/strycks/rgw-tiering-agent/internal/observability"
	"github.com/strycks/rgw-tiering-agent/internal/policy"
	"github.com/strycks/rgw-tiering-agent/internal/scheduler"
	"github.com/strycks/rgw-tiering-agent/internal/state"
	"github.com/strycks/rgw-tiering-agent/internal/store"
	"github.com/strycks/rgw-tiering-ingress/protocol"
)

func isCtxErr(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

type Summary struct {
	Event           string `json:"event"`
	Controls        int    `json:"controls"`
	CounterOIDs     int    `json:"counter_oids"`
	Keys            int    `json:"keys"`
	Hints           int    `json:"hints"`
	Errors          int    `json:"errors"`
	DeletedBuckets  int    `json:"deleted_buckets"`
	PurgeDueBuckets int    `json:"purge_due_buckets"`
	PurgedBuckets   int    `json:"purged_buckets"`
	RemovedOIDs     int    `json:"removed_oids"`
	CounterPages    int    `json:"counter_pages"`
	StatePages      int    `json:"state_pages"`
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

type ReconcilePurgeLog struct {
	Ts             string `json:"ts"`
	Event          string `json:"event"`
	DryRun         bool   `json:"dry_run"`
	Tenant         string `json:"tenant"`
	BucketInstance string `json:"bucket_instance"`
	DeletedDay     int64  `json:"deleted_day"`
	StateOIDs      int    `json:"state_oids"`
	CounterOIDs    int    `json:"counter_oids"`
	ScheduleOIDs   int    `json:"schedule_oids"`
	Removed        int    `json:"removed"`
	Errors         int    `json:"errors"`
	Purged         bool   `json:"purged"`
}

type Limiter interface {
	Wait(ctx context.Context) error
}

type tokenBucket struct {
	mu         sync.Mutex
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
		if err := ctx.Err(); err != nil {
			return err
		}
		tb.mu.Lock()
		now := time.Now()
		elapsed := now.Sub(tb.lastUpdate).Seconds()
		tb.lastUpdate = now
		tb.tokens += elapsed * tb.rate
		if tb.tokens > tb.capacity {
			tb.tokens = tb.capacity
		}

		if tb.tokens >= 1.0 {
			tb.tokens -= 1.0
			tb.mu.Unlock()
			return nil
		}

		sleepSec := (1.0 - tb.tokens) / tb.rate
		tb.mu.Unlock()

		timer := time.NewTimer(time.Duration(sleepSec * float64(time.Second)))
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

type counterStream struct {
	ingressID uint32
	oid       string
}

type counterGroup struct {
	tenant, bucketInstance string
	shardVersion, shard    uint64
	stateOID               string          // protocol.StateOID(T, B, V, S)
	streams                []counterStream // sorted by position of ingressID in r.ingressIDs
}

type cursor struct {
	oid   string
	buf   []store.KV
	pos   int
	after string // last key read; "" before the first page
	more  bool   // true before the first page
}

func (r *Reconciler) fillCursor(ctx context.Context, c *cursor, isCounter bool, read func(ctx context.Context, oid, startAfter string, max int) ([]store.KV, bool, error), pageSize int, summary *Summary) error {
	if c.pos == len(c.buf) && c.more {
		// Invariant: SRI5: rate-limited token budget on all RADOS boundaries. 1 token per ReadPage.
		if err := r.limiter.Wait(ctx); err != nil {
			return err
		}
		if isCounter {
			summary.CounterPages++
		} else {
			summary.StatePages++
		}
		kvs, more, err := read(ctx, c.oid, c.after, pageSize)
		if err != nil {
			return err
		}
		c.buf = kvs
		c.pos = 0
		c.more = more && len(kvs) > 0
		if len(kvs) > 0 {
			c.after = kvs[len(kvs)-1].Key
		}
	}
	return nil
}

// repairGroup repairs hints of one group. It returns only context errors; other errors are counted in summary.
func (r *Reconciler) repairGroup(ctx context.Context, g *counterGroup, today int64, dryRun bool,
	out io.Writer, summary *Summary) error {
	pageSize := r.cfg.SchedulePageSize
	if pageSize <= 0 {
		pageSize = 256
	}

	counters := make([]*cursor, len(g.streams))
	for idx, s := range g.streams {
		counters[idx] = &cursor{
			oid:  s.oid,
			more: true,
		}
	}
	st := &cursor{
		oid:  g.stateOID,
		more: true,
	}

	readCounter := r.counterStore.ReadPage
	readState := r.stateStore.ReadPage

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		for _, c := range counters {
			if err := r.fillCursor(ctx, c, true, readCounter, pageSize, summary); err != nil {
				if isCtxErr(err) {
					return err
				}
				summary.Errors++
				return nil // (C5)
			}
		}

		allDone := true
		for _, c := range counters {
			if c.pos < len(c.buf) || c.more {
				allDone = false
				break
			}
		}
		if allDone {
			return nil
		}

		// Invariant: SRI3: a key K is processed only when every counter stream of the group is exhausted or has read up
		// to a key >= K; hi is the smallest last-read key among streams that still have more pages.
		bounded := false
		var hi string
		for _, c := range counters {
			if c.more {
				if !bounded || c.after < hi {
					hi = c.after
				}
				bounded = true
			}
		}

		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			var K string
			foundK := false
			for _, c := range counters {
				if c.pos < len(c.buf) {
					k := c.buf[c.pos].Key
					if !foundK || k < K {
						K = k
						foundK = true
					}
				}
			}
			if !foundK {
				break
			}
			if bounded && K > hi {
				break
			}

			// Invariant: SRI4: tot is the overflow-checked sum, in ingress-file order, of K's value in every counter stream of
			// the group; K's state is taken from the state stream only after it has read up to a key >= K or is exhausted.
			type streamVal struct {
				val []byte
			}
			var vals []streamVal
			for _, c := range counters {
				if c.pos < len(c.buf) && c.buf[c.pos].Key == K {
					vals = append(vals, streamVal{val: c.buf[c.pos].Val})
					c.pos++
				}
			}

			summary.Keys++

			var tot int64
			overflow := false
			parseErr := false
			for _, sv := range vals {
				valInt, err := protocol.ParseCanonicalInt64(string(sv.val))
				if err != nil {
					parseErr = true
					break
				}
				if (valInt > 0 && tot > math.MaxInt64-valInt) || (valInt < 0 && tot < math.MinInt64-valInt) {
					overflow = true
					break
				}
				tot += valInt
			}
			if parseErr || overflow {
				summary.Errors++
				continue
			}
			if tot == 0 {
				continue
			}

			// state lookup:
			stateLookupErr := false
			for {
				for st.pos < len(st.buf) && st.buf[st.pos].Key < K {
					st.pos++
				}
				if st.pos < len(st.buf) || !st.more {
					break
				}
				if err := r.fillCursor(ctx, st, false, readState, pageSize, summary); err != nil {
					if isCtxErr(err) {
						return err
					}
					summary.Errors++
					stateLookupErr = true
					break
				}
			}
			if stateLookupErr {
				return nil // (C5)
			}

			var raw []byte
			if st.pos < len(st.buf) && st.buf[st.pos].Key == K {
				raw = st.buf[st.pos].Val
			}

			needsHint := false
			if raw == nil {
				needsHint = true
			} else {
				stObj, err := state.Decode(raw)
				if err != nil {
					summary.Errors++
					continue
				}
				if tot > stObj.LastCnt {
					needsHint = true
				}
			}

			if needsHint {
				summary.Hints++
				inserted := false
				if !dryRun {
					todayOID, err := protocol.ScheduleOID(today, g.tenant, g.bucketInstance, g.shardVersion, g.shard)
					if err != nil {
						summary.Errors++
						continue
					}
					// 1 token for Insert
					if err := r.limiter.Wait(ctx); err != nil {
						return err
					}
					if err := r.schedStore.Insert(ctx, todayOID, K); err != nil {
						if isCtxErr(err) {
							return err
						}
						summary.Errors++
					} else {
						inserted = true
					}
				}
				hintLog := ReconcileHintLog{
					Ts:             r.clk.Now().UTC().Format(time.RFC3339Nano),
					Event:          "reconcile_hint",
					DryRun:         dryRun,
					Tenant:         g.tenant,
					BucketInstance: g.bucketInstance,
					ShardVersion:   g.shardVersion,
					Shard:          g.shard,
					KeyHex:         observability.KeyToHex(K),
					Day:            today,
					Inserted:       inserted,
				}
				data, err := json.Marshal(hintLog)
				if err == nil {
					fmt.Fprintf(out, "%s\n", data)
				}
			}
		}
	}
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

	// 1. Controls discovery. The control pool holds only Bucket Control objects (FIX_v3 §5.1, K2).
	controls := make(map[string]*controlEntry)

	// Listing control OIDs: 1 token before opening the iterator, 1 more per 1000 OIDs (FIX_v1 §5.11)
	if err := r.limiter.Wait(ctx); err != nil {
		return summary, err
	}
	ctlOidCount := 0
	listCtlErr := r.ctlStore.ListOIDs(ctx, func(oid string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		ctlOidCount++
		if ctlOidCount%1000 == 0 {
			if err := r.limiter.Wait(ctx); err != nil {
				return err
			}
		}
		t, b, ok := splitControlOID(oid)
		if !ok {
			// Invariant: every object of the control pool is a Bucket Control T.B; any other OID is an error.
			summary.Errors++
			return nil
		}
		// 1 token for ControlStore.Read
		if err := r.limiter.Wait(ctx); err != nil {
			return err
		}
		ctl, err := r.ctlStore.Read(ctx, t, b)
		if isCtxErr(err) {
			return err
		}
		if err != nil {
			// Invariant: a control read error (absent, corrupt or backend) skips the bucket and is always counted.
			summary.Errors++
			return nil
		}
		if ctl == nil {
			return nil
		}
		controls[t+"\x00"+b] = &controlEntry{tenant: t, bucketInstance: b, ctl: ctl}
		return nil
	})
	if listCtlErr != nil {
		if isCtxErr(listCtlErr) {
			return summary, listCtlErr
		}
		return summary, fmt.Errorf("error listing control oids: %w", listCtlErr)
	}
	summary.Controls = len(controls)

	// Identify deleted and purge-due buckets per PLAN_v1 section 11.2
	type dueBucket struct {
		tenant         string
		bucketInstance string
		deletedDay     int64
	}
	dueMap := make(map[string]*dueBucket)
	var dueList []*dueBucket

	for _, entry := range controls {
		status := entry.ctl.ReshardStatus
		if status == protocol.ControlStatusDeleted || status == protocol.ControlStatusPurged {
			summary.DeletedBuckets++
		}
		if status == protocol.ControlStatusDeleted {
			dueDay, err := policy.AddDays(entry.ctl.DeletedDay, int64(r.cfg.GCAfterDays))
			if err != nil {
				summary.Errors++
				continue
			}
			if today >= dueDay {
				bKey := entry.tenant + "\x00" + entry.bucketInstance
				db := &dueBucket{
					tenant:         entry.tenant,
					bucketInstance: entry.bucketInstance,
					deletedDay:     entry.ctl.DeletedDay,
				}
				dueMap[bKey] = db
				dueList = append(dueList, db)
			}
		}
	}
	summary.PurgeDueBuckets = len(dueList)

	// Sort due buckets stably by tenant then bucketInstance per PLAN_v1 section 11.2
	sort.Slice(dueList, func(i, j int) bool {
		if dueList[i].tenant != dueList[j].tenant {
			return dueList[i].tenant < dueList[j].tenant
		}
		return dueList[i].bucketInstance < dueList[j].bucketInstance
	})

	// 2. Scan counter OIDs
	groups := make(map[string]*counterGroup)
	counterOIDsByDue := make(map[string][]string)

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

		t, b, v, i, s, ok := splitCounterOID(oid)
		if !ok {
			return nil
		}
		bKey := t + "\x00" + b
		entry, exists := controls[bKey]
		if !exists {
			return nil
		}

		// If bucket is due for purge, record for counter purge per PLAN_v1 section 11.2
		if _, isDue := dueMap[bKey]; isDue {
			counterOIDsByDue[bKey] = append(counterOIDsByDue[bKey], oid)
			return nil
		}

		// Skip counter OIDs for buckets with status DELETED / PURGED during hint processing
		if entry.ctl.ReshardStatus == protocol.ControlStatusDeleted || entry.ctl.ReshardStatus == protocol.ControlStatusPurged {
			return nil
		}

		if v == entry.ctl.ShardVersion && s < entry.ctl.NumShards {
			if _, ok := r.ingressSet[i]; ok {
				summary.CounterOIDs++
				stOID := protocol.StateOID(t, b, v, s)
				g, exists := groups[stOID]
				if !exists {
					g = &counterGroup{
						tenant:         entry.tenant,
						bucketInstance: entry.bucketInstance,
						shardVersion:   v,
						shard:          s,
						stateOID:       stOID,
					}
					groups[stOID] = g
				}
				g.streams = append(g.streams, counterStream{
					ingressID: i,
					oid:       oid,
				})
			}
		}
		return nil
	})
	if listCntErr != nil {
		if isCtxErr(listCntErr) {
			return summary, listCntErr
		}
		return summary, fmt.Errorf("error listing counter oids: %w", listCntErr)
	}

	ingressPos := make(map[uint32]int, len(r.ingressIDs))
	for idx, id := range r.ingressIDs {
		ingressPos[id] = idx
	}

	var stateOIDs []string
	for stOID, g := range groups {
		sort.Slice(g.streams, func(i, j int) bool {
			return ingressPos[g.streams[i].ingressID] < ingressPos[g.streams[j].ingressID]
		})
		stateOIDs = append(stateOIDs, stOID)
	}
	sort.Strings(stateOIDs)

	for _, stOID := range stateOIDs {
		g := groups[stOID]
		if err := r.repairGroup(ctx, g, today, dryRun, out, summary); err != nil {
			return summary, err
		}
	}

	// 3. Purge deleted buckets (PLAN_v1 section 11.2)
	if len(dueList) > 0 {
		stateOIDsByDue := make(map[string][]string)

		// Listing state OIDs second time: 1 token before opening iterator
		if err := r.limiter.Wait(ctx); err != nil {
			return summary, err
		}
		stateOidCount2 := 0
		listStateErr2 := r.stateStore.ListOIDs(ctx, func(oid string) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			stateOidCount2++
			if stateOidCount2%1000 == 0 {
				if err := r.limiter.Wait(ctx); err != nil {
					return err
				}
			}

			// Invariant: I9: only OIDs of DELETED buckets that are due are removed. The state pool holds only state OIDs
			// T.B.V.S (controls live in the control pool, FIX_v3 §5.1) and a match needs exactly two canonical tokens after
			// "T.B."; parsing from the right ensures a bucket ID extending another bucket ID never matches incorrectly.
			t, b, _, _, ok := splitStateOID(oid)
			if !ok {
				return nil
			}
			bKey := t + "\x00" + b
			if _, isDue := dueMap[bKey]; isDue {
				stateOIDsByDue[bKey] = append(stateOIDsByDue[bKey], oid)
			}
			return nil
		})
		if listStateErr2 != nil {
			if isCtxErr(listStateErr2) {
				return summary, listStateErr2
			}
			return summary, fmt.Errorf("error listing state oids for purge: %w", listStateErr2)
		}

		schedOIDsByDue := make(map[string][]string)

		// Listing schedule OIDs: 1 token before opening iterator
		if err := r.limiter.Wait(ctx); err != nil {
			return summary, err
		}
		schedOidCount := 0
		listSchedErr := r.schedStore.ListOIDs(ctx, func(oid string) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			schedOidCount++
			if schedOidCount%1000 == 0 {
				if err := r.limiter.Wait(ctx); err != nil {
					return err
				}
			}

			info, err := scheduler.ParseScheduleOID(oid)
			if err == nil {
				bKey := info.Tenant + "\x00" + info.BucketInstance
				if _, isDue := dueMap[bKey]; isDue {
					schedOIDsByDue[bKey] = append(schedOIDsByDue[bKey], oid)
				}
			}
			return nil
		})
		if listSchedErr != nil {
			if isCtxErr(listSchedErr) {
				return summary, listSchedErr
			}
			return summary, fmt.Errorf("error listing schedule oids for purge: %w", listSchedErr)
		}

		for _, db := range dueList {
			if err := ctx.Err(); err != nil {
				return summary, err
			}
			bKey := db.tenant + "\x00" + db.bucketInstance
			schedOIDs := schedOIDsByDue[bKey]
			cntOIDs := counterOIDsByDue[bKey]
			stateOIDs := stateOIDsByDue[bKey]

			bucketStateCount := len(stateOIDs)
			bucketCntCount := len(cntOIDs)
			bucketSchedCount := len(schedOIDs)

			bucketErrors := 0
			bucketRemoved := 0
			purged := false

			if !dryRun {
				// Remove order: schedule, counter, state
				for _, oid := range schedOIDs {
					if err := r.limiter.Wait(ctx); err != nil {
						return summary, err
					}
					if err := r.schedStore.RemoveOID(ctx, oid); err != nil {
						if isCtxErr(err) {
							return summary, err
						}
						summary.Errors++
						bucketErrors++
					} else {
						bucketRemoved++
						summary.RemovedOIDs++
					}
				}
				for _, oid := range cntOIDs {
					if err := r.limiter.Wait(ctx); err != nil {
						return summary, err
					}
					if err := r.counterStore.RemoveOID(ctx, oid); err != nil {
						if isCtxErr(err) {
							return summary, err
						}
						summary.Errors++
						bucketErrors++
					} else {
						bucketRemoved++
						summary.RemovedOIDs++
					}
				}
				for _, oid := range stateOIDs {
					if err := r.limiter.Wait(ctx); err != nil {
						return summary, err
					}
					if err := r.stateStore.RemoveOID(ctx, oid); err != nil {
						if isCtxErr(err) {
							return summary, err
						}
						summary.Errors++
						bucketErrors++
					} else {
						bucketRemoved++
						summary.RemovedOIDs++
					}
				}

				if bucketErrors == 0 {
					if err := r.limiter.Wait(ctx); err != nil {
						return summary, err
					}
					if err := r.ctlStore.MarkPurged(ctx, db.tenant, db.bucketInstance); err != nil {
						if isCtxErr(err) {
							return summary, err
						}
						summary.Errors++
						bucketErrors++ // the failed PURGED mark is an error of this bucket's purge
					} else {
						summary.PurgedBuckets++
						purged = true
					}
				}
			}

			purgeLog := ReconcilePurgeLog{
				Ts:             r.clk.Now().UTC().Format(time.RFC3339Nano),
				Event:          "reconcile_purge",
				DryRun:         dryRun,
				Tenant:         db.tenant,
				BucketInstance: db.bucketInstance,
				DeletedDay:     db.deletedDay,
				StateOIDs:      bucketStateCount,
				CounterOIDs:    bucketCntCount,
				ScheduleOIDs:   bucketSchedCount,
				Removed:        bucketRemoved,
				Errors:         bucketErrors,
				Purged:         purged,
			}
			data, err := json.Marshal(purgeLog)
			if err == nil {
				fmt.Fprintf(out, "%s\n", data)
			}
		}
	}

	if err := ctx.Err(); err != nil {
		return summary, err
	}
	data, err := json.Marshal(summary)
	if err == nil {
		fmt.Fprintf(out, "%s\n", data)
	}
	return summary, nil
}

// splitControlOID splits a control OID T.B at the first '.'; the tenant may be empty, the bucket instance may not.
func splitControlOID(oid string) (tenant, bucketInstance string, ok bool) {
	parts := strings.SplitN(oid, ".", 2)
	if len(parts) != 2 || parts[1] == "" {
		return "", "", false
	}
	return parts[0], parts[1], true
}

// splitCounterOID parses T.B.V.I.S from the right: T = first token, B = middle tokens joined by ".",
// V, S canonical uint64, I canonical in 1..4294967295. B must be non-empty.
func splitCounterOID(oid string) (tenant, bucketInstance string, shardVersion uint64, ingressID uint32, shard uint64, ok bool) {
	parts := strings.Split(oid, ".")
	n := len(parts)
	if n < 5 {
		return "", "", 0, 0, 0, false
	}
	tenant = parts[0]
	bucketInstance = strings.Join(parts[1:n-3], ".")
	if bucketInstance == "" {
		return "", "", 0, 0, 0, false
	}
	v, err := protocol.ParseCanonicalUint64(parts[n-3], 0, 18446744073709551615)
	if err != nil {
		return "", "", 0, 0, 0, false
	}
	i, err := protocol.ParseCanonicalUint64(parts[n-2], 1, 4294967295)
	if err != nil {
		return "", "", 0, 0, 0, false
	}
	s, err := protocol.ParseCanonicalUint64(parts[n-1], 0, 18446744073709551615)
	if err != nil {
		return "", "", 0, 0, 0, false
	}
	return tenant, bucketInstance, v, uint32(i), s, true
}

// splitStateOID parses T.B.V.S the same way (two trailing canonical uint64 tokens).
func splitStateOID(oid string) (tenant, bucketInstance string, shardVersion, shard uint64, ok bool) {
	parts := strings.Split(oid, ".")
	n := len(parts)
	if n < 4 {
		return "", "", 0, 0, false
	}
	tenant = parts[0]
	bucketInstance = strings.Join(parts[1:n-2], ".")
	if bucketInstance == "" {
		return "", "", 0, 0, false
	}
	v, err := protocol.ParseCanonicalUint64(parts[n-2], 0, 18446744073709551615)
	if err != nil {
		return "", "", 0, 0, false
	}
	s, err := protocol.ParseCanonicalUint64(parts[n-1], 0, 18446744073709551615)
	if err != nil {
		return "", "", 0, 0, false
	}
	return tenant, bucketInstance, v, s, true
}
