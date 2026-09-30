// Purpose: Aggregate cumulative access counters across ingress instances.
// Spec reference: docs/PLANS/agent/FIX_v1.md section 5.8, PLAN_v1.md section 7.3.
// Key Invariant: Checked addition over ingress IDs in file order; overflow returns ErrCounterOverflow.
// Boundary: Shared logic across worker, inspect, and reconcile; delegates I/O to store.CounterStore.

package countersum

import (
	"context"
	"fmt"
	"math"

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
