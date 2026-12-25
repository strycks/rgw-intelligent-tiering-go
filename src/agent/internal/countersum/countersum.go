// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Aggregate cumulative access counters across ingress instances.
// Spec reference: docs/PLANS/agent/FIX_v1.md section 5.8, PLAN_v1.md section 7.3; docs/PLANS/worker-v1/PLAN_v1.md §4.1.
// Key Invariant: Checked addition over ingress IDs in file order; overflow returns ErrCounterOverflow.
// Boundary: Shared logic across worker, inspect, and reconcile; delegates I/O to store.CounterStore (worker uses TakeSnapshotParallel; reconcile and inspect use sequential TakeSnapshot).

package countersum

import (
	"context"
	"fmt"
	"math"
	"sync"

	"github.com/strycks/rgw-tiering-agent/internal/store"
	"github.com/strycks/rgw-tiering-ingress/protocol"
)

// Item represents one ingress counter record in a Snapshot.
type Item struct {
	IngressID uint32
	OID       string
	Present   bool
	Raw       []byte
	Value     int64
}

// Snapshot holds the access counter records and sum across all ingress instances.
type Snapshot struct {
	Items []Item
	Total int64
}

// TakeSnapshot reads every ingress counter of key in ingress-file order with ReadRaw,
// parses with protocol.ParseCanonicalInt64 (invalid -> ErrCounterInvalid) and checked-adds (ErrCounterOverflow).
func TakeSnapshot(
	ctx context.Context,
	cs store.CounterStore,
	ingressIDs []uint32,
	tenant, bucketInstance string,
	shardVersion, shard uint64,
	key string,
) (Snapshot, error) {
	snap := Snapshot{
		Items: make([]Item, 0, len(ingressIDs)),
	}
	var tot int64
	for _, ingressID := range ingressIDs {
		oidCnt := protocol.CounterOID(tenant, bucketInstance, shardVersion, ingressID, shard)
		raw, present, err := cs.ReadRaw(ctx, oidCnt, key)
		if err != nil {
			return Snapshot{}, fmt.Errorf("read counter raw %s: %w", oidCnt, err)
		}
		if !present {
			snap.Items = append(snap.Items, Item{
				IngressID: ingressID,
				OID:       oidCnt,
				Present:   false,
			})
			continue
		}
		val, err := protocol.ParseCanonicalInt64(string(raw))
		if err != nil {
			return Snapshot{}, store.ErrCounterInvalid
		}
		if tot > math.MaxInt64-val {
			return Snapshot{}, store.ErrCounterOverflow
		}
		tot += val
		snap.Items = append(snap.Items, Item{
			IngressID: ingressID,
			OID:       oidCnt,
			Present:   true,
			Raw:       raw,
			Value:     val,
		})
	}
	snap.Total = tot
	return snap, nil
}

// TakeSnapshotParallel is TakeSnapshot with the ReadRaw calls issued concurrently.
func TakeSnapshotParallel(
	ctx context.Context,
	cs store.CounterStore,
	ingressIDs []uint32,
	tenant, bucketInstance string,
	shardVersion, shard uint64,
	key string,
) (Snapshot, error) {
	if len(ingressIDs) <= 1 {
		return TakeSnapshot(ctx, cs, ingressIDs, tenant, bucketInstance, shardVersion, shard, key)
	}

	type slot struct {
		raw     []byte
		present bool
		err     error
	}

	type result struct {
		idx     int
		raw     []byte
		present bool
		err     error
	}

	results := make(chan result, len(ingressIDs))
	var wg sync.WaitGroup
	wg.Add(len(ingressIDs))

	for i, ingressID := range ingressIDs {
		oidCnt := protocol.CounterOID(tenant, bucketInstance, shardVersion, ingressID, shard)
		go func(idx int, oid, k string) {
			defer wg.Done()
			raw, present, err := cs.ReadRaw(ctx, oid, k)
			results <- result{idx: idx, raw: raw, present: present, err: err}
		}(i, oidCnt, key)
	}

	wg.Wait()
	close(results)

	slots := make([]slot, len(ingressIDs))
	for r := range results {
		slots[r.idx] = slot{raw: r.raw, present: r.present, err: r.err}
	}

	snap := Snapshot{
		Items: make([]Item, 0, len(ingressIDs)),
	}
	var tot int64

	for i, ingressID := range ingressIDs {
		oidCnt := protocol.CounterOID(tenant, bucketInstance, shardVersion, ingressID, shard)
		s := slots[i]
		if s.err != nil {
			return Snapshot{}, fmt.Errorf("read counter raw %s: %w", oidCnt, s.err)
		}
		if !s.present {
			snap.Items = append(snap.Items, Item{
				IngressID: ingressID,
				OID:       oidCnt,
				Present:   false,
			})
			continue
		}
		val, err := protocol.ParseCanonicalInt64(string(s.raw))
		if err != nil {
			return Snapshot{}, store.ErrCounterInvalid
		}
		if tot > math.MaxInt64-val {
			return Snapshot{}, store.ErrCounterOverflow
		}
		tot += val
		snap.Items = append(snap.Items, Item{
			IngressID: ingressID,
			OID:       oidCnt,
			Present:   true,
			Raw:       s.raw,
			Value:     val,
		})
	}
	snap.Total = tot
	return snap, nil
}

// Total sums counters for identity over ingressIDs in file order (PLAN_v1 section 7.3, FIX_v1 section 5.8).
func Total(
	ctx context.Context,
	cs store.CounterStore,
	ingressIDs []uint32,
	tenant, bucketInstance string,
	shardVersion, shard uint64,
	key string,
) (int64, error) {
	snap, err := TakeSnapshot(ctx, cs, ingressIDs, tenant, bucketInstance, shardVersion, shard, key)
	if err != nil {
		return 0, err
	}
	return snap.Total, nil
}
