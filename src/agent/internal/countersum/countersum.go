// Purpose: Aggregate cumulative access counters across ingress instances.
// Spec reference: docs/PLANS/agent/FIX_v1.md §5.8, PLAN_v1.md §7.3.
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

// Total sums counters for identity over ingressIDs in file order (PLAN_v1 §7.3, FIX_v1 §5.8).
func Total(
	ctx context.Context,
	cs store.CounterStore,
	ingressIDs []uint32,
	tenant, bucketInstance string,
	shardVersion, shard uint64,
	key string,
) (int64, error) {
	var tot int64
	for _, ingressID := range ingressIDs {
		oidCnt := protocol.CounterOID(tenant, bucketInstance, shardVersion, ingressID, shard)
		v, present, err := cs.Read(ctx, oidCnt, key)
		if err != nil {
			return 0, fmt.Errorf("read counter %s: %w", oidCnt, err)
		}
		if !present {
			continue
		}
		if v < 0 {
			return 0, store.ErrCounterInvalid
		}
		if tot > math.MaxInt64-v {
			return 0, store.ErrCounterOverflow
		}
		tot += v
	}
	return tot, nil
}
