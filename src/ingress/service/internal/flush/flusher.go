package flush

import (
	"context"
	"errors"
	"math"
	"math/rand"
	"time"

	"github.com/strycks/rgw-tiering-ingress/internal/config"
	"github.com/strycks/rgw-tiering-ingress/internal/observability"
	"github.com/strycks/rgw-tiering-ingress/internal/retry"
	"github.com/strycks/rgw-tiering-ingress/internal/store"
	"github.com/strycks/rgw-tiering-ingress/protocol"
)

// DeltaEntry stores accumulated access delta for a given object identity
type DeltaEntry struct {
	BucketName string
	Count      int64
}

// DeltaBatch maps full ObjectID to DeltaEntry
type DeltaBatch map[protocol.ObjectID]*DeltaEntry

// GroupInfo holds shard routing metadata for a target counter OID group
type GroupInfo struct {
	CounterOID     string
	Tenant         string
	BucketInstance string
	ShardVersion   uint64
	ShardNumber    uint64
	Keys           []string
}

type Flusher struct {
	workerID     int
	cfg          *config.Config
	store        store.Store
	cache        *store.BucketControlCache
	collector    *observability.Collector
	rng          *rand.Rand
	preparedHeld int64
}

func NewFlusher(workerID int, cfg *config.Config, s store.Store, cache *store.BucketControlCache, c *observability.Collector) *Flusher {
	// Initialize worker-local PRNG to avoid lock contention and race conditions (sections 14, 19)
	seed := time.Now().UnixNano() + int64(workerID*10007)
	return &Flusher{
		workerID:  workerID,
		cfg:       cfg,
		store:     s,
		cache:     cache,
		collector: c,
		rng:       rand.New(rand.NewSource(seed)),
	}
}

// ReleasePreparedChunks decrements PendingPreparedChunks for any chunks held while parked (sections 28.2 item 5).
func (f *Flusher) ReleasePreparedChunks() {
	if f.preparedHeld > 0 {
		f.collector.AddPendingPreparedChunks(-f.preparedHeld)
		f.preparedHeld = 0
	}
}

// FlushBatch processes a frozen batch through a strict multi-phase state machine (sections 13, 25.1, 27.2, 28.2, 28.3):
// Group by full destination bucket/shard -> Chunk by keys/bytes -> Read -> Prepare -> Set Retry -> Schedule -> Done
func (f *Flusher) FlushBatch(ctx context.Context, batch DeltaBatch) error {
	if len(batch) == 0 {
		return nil
	}

	if ctx.Err() != nil {
		return ctx.Err()
	}

	startTime := time.Now()
	f.collector.SetLastBatchSize(int64(len(batch)))

	// 1. Group by full destination counter OID (section 13.1)
	resolvedBuckets := make(map[protocol.BucketID]*store.BucketControl)
	bucketErrors := make(map[protocol.BucketID]error)
	for objID, entry := range batch {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if _, exists := resolvedBuckets[objID.Bucket]; exists {
			continue
		}
		ctrl, err := f.resolveBucketWithRetry(ctx, objID.Bucket, entry.BucketName)
		if err != nil {
			bucketErrors[objID.Bucket] = err
			if store.IsPermanent(err) || errors.Is(err, store.ErrControlCorrupt) {
				// Section 28.3: Schema/routing corrupt or permanent error -> mark unhealthy, park worker
				f.collector.SetReadyState(false)
				return err
			}
			if errors.Is(err, store.ErrControlResharding) {
				// Explicit allowed blocked-bucket drop (sections 25.3, 28.3)
				resolvedBuckets[objID.Bucket] = nil
				continue
			}
			if errors.Is(err, store.ErrBudgetExhausted) {
				// Section 26.3, 27.1: Drop delta of this bucket only, continue with other buckets
				resolvedBuckets[objID.Bucket] = nil
				continue
			}
			// Shutdown / ctx cancellation: retain batch, return error
			return err
		}
		resolvedBuckets[objID.Bucket] = ctrl
	}

	groups := make(map[string]*GroupInfo)
	for objID, entry := range batch {
		ctrl := resolvedBuckets[objID.Bucket]
		if ctrl == nil {
			err := bucketErrors[objID.Bucket]
			if errors.Is(err, store.ErrBudgetExhausted) {
				f.collector.AddDroppedDeltaControl(uint64(entry.Count))
			} else if errors.Is(err, store.ErrControlResharding) {
				f.collector.AddDroppedDeltasBlockedBucket(uint64(entry.Count))
			} else {
				// Unclassified or unexpected error resolving bucket: fail closed (section 29.6)
				f.collector.SetReadyState(false)
				return err
			}
			delete(batch, objID)
			continue
		}

		// Shard calculation: DJB32(K) % cached_num_shards
		kBytes := []byte(objID.Key)
		shardNumber := protocol.ObjectShardID(protocol.DJB32(kBytes), ctrl.NumShards)

		// Construct destination counter OID: T.B.V.I.S
		cntOID := protocol.CounterOID(
			objID.Bucket.Tenant,
			objID.Bucket.Instance,
			ctrl.ShardVersion,
			f.cfg.IngressID,
			shardNumber,
		)

		g, exists := groups[cntOID]
		if !exists {
			g = &GroupInfo{
				CounterOID:     cntOID,
				Tenant:         objID.Bucket.Tenant,
				BucketInstance: objID.Bucket.Instance,
				ShardVersion:   ctrl.ShardVersion,
				ShardNumber:    shardNumber,
				Keys:           nil,
			}
			groups[cntOID] = g
		}
		g.Keys = append(g.Keys, objID.Key)
	}

	// 2. Process each group sequentially within this worker
	for _, g := range groups {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		chunks := f.splitIntoChunks(g.Keys)
		for _, chunkKeys := range chunks {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			err := f.processChunk(ctx, g, chunkKeys, batch)
			if err != nil {
				return err
			}
		}
	}

	durMs := time.Since(startTime).Milliseconds()
	f.collector.SetLastFlushDurationMs(durMs)
	f.collector.IncCompletedBatches()
	return nil
}

// resolveBucketWithRetry resolves bucket control from cache with a single shared budget (sections 25.1, 26.3, 27.1).
func (f *Flusher) resolveBucketWithRetry(ctx context.Context, bucket protocol.BucketID, bucketName string) (*store.BucketControl, error) {
	budget := retry.NewRetryBudget(f.cfg.ControlMaxAttempts, f.cfg.ControlMaxElapsed(), f.cfg.RetryBase(), f.cfg.RetryMax())
	ctrl, err := f.cache.GetOrCreateWithBudget(ctx, bucket, bucketName, budget, f.rng)
	if err != nil {
		if errors.Is(err, store.ErrBudgetExhausted) {
			f.collector.IncControlRetryExhausted()
		} else if store.IsPermanent(err) || errors.Is(err, store.ErrControlCorrupt) {
			f.collector.IncPermanentErrors()
			f.collector.SetReadyState(false)
		}
		return nil, err
	}
	return ctrl, nil
}

func (f *Flusher) splitIntoChunks(keys []string) [][]string {
	var chunks [][]string
	var curChunk []string
	curBytes := 0

	for _, k := range keys {
		// Approximate size: key bytes + decimal string ~20 bytes + overhead ~32 bytes
		entryBytes := len(k) + 20 + 32
		if len(curChunk) >= f.cfg.BatchMaxKeys || (curBytes+entryBytes > f.cfg.BatchMaxBytes && len(curChunk) > 0) {
			chunks = append(chunks, curChunk)
			curChunk = nil
			curBytes = 0
		}
		curChunk = append(curChunk, k)
		curBytes += entryBytes
	}

	if len(curChunk) > 0 {
		chunks = append(chunks, curChunk)
	}

	return chunks
}

func (f *Flusher) processChunk(
	ctx context.Context,
	g *GroupInfo,
	chunkKeys []string,
	batch DeltaBatch,
) error {
	ctx = store.WithWorkerID(ctx, f.workerID)
	bucketID := protocol.BucketID{Tenant: g.Tenant, Instance: g.BucketInstance}

	var chunkDelta uint64
	for _, k := range chunkKeys {
		objID := protocol.ObjectID{Bucket: bucketID, Key: k}
		if entry, exists := batch[objID]; exists && entry.Count > 0 {
			chunkDelta = retry.SaturatingAdd(chunkDelta, uint64(entry.Count))
		}
	}

	// ==========================================
	// Phase 1: UNREAD -> READ_RETRY -> PREPARED (sections 26.3, 27.2)
	// ==========================================
	var existingTotals map[string]store.CounterValue
	readBudget := retry.NewRetryBudget(f.cfg.CounterReadMaxAttempts, f.cfg.CounterReadMaxElapsed(), f.cfg.RetryBase(), f.cfg.RetryMax())

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !readBudget.CanAttempt() {
			f.collector.IncReadRetryExhausted()
			f.collector.AddDroppedDeltaRead(chunkDelta)
			for _, k := range chunkKeys {
				delete(batch, protocol.ObjectID{Bucket: bucketID, Key: k})
			}
			return nil // Drop unread chunk, continue to next chunk
		}

		readBudget.RecordAttempt()
		f.collector.IncReadAttempts()
		totals, err := f.store.ReadCounters(ctx, g.CounterOID, chunkKeys)
		if err == nil {
			existingTotals = totals
			break
		}

		f.collector.IncReadErrors()
		if store.IsPermanent(err) {
			f.collector.IncPermanentErrors()
			f.collector.SetReadyState(false)
			return store.WithPhase("counter_read", err) // Worker parks
		}

		if !errors.Is(err, store.ErrTransient) {
			// Section 29.6: Unclassified error during counter read: fail closed, do not retry blindly
			f.collector.SetReadyState(false)
			return store.WithPhase("counter_read", err)
		}

		if ctx.Err() != nil {
			return ctx.Err()
		}

		if !readBudget.Sleep(ctx, f.rng) {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			f.collector.IncReadRetryExhausted()
			f.collector.AddDroppedDeltaRead(chunkDelta)
			for _, k := range chunkKeys {
				delete(batch, protocol.ObjectID{Bucket: bucketID, Key: k})
			}
			return nil // Drop unread chunk
		}
	}

	// Section 27.2: If context was canceled while/after read completed, do not start set!
	if ctx.Err() != nil {
		return ctx.Err()
	}

	// Compute prepared immutable totals: checked_add(old, delta) (sections 13.2, 25.2, 28.2)
	prepared := make(map[string]int64, len(chunkKeys))
	validChunkKeys := make([]string, 0, len(chunkKeys))
	var chunkCommittedDelta uint64

	for _, k := range chunkKeys {
		objID := protocol.ObjectID{Bucket: bucketID, Key: k}
		entry, exists := batch[objID]
		if !exists || entry.Count <= 0 {
			continue
		}

		var oldTotal int64
		if cv, present := existingTotals[k]; present {
			switch cv.Status {
			case store.CounterAbsent:
				oldTotal = 0
			case store.CounterValid:
				oldTotal = cv.Value
			case store.CounterInvalid:
				// Invalid persisted counter: baseline 0, write accumulated delta (section 25.2)
				f.collector.IncInvalidCounterResets()
				oldTotal = 0
			}
		} else {
			oldTotal = 0
		}

		// Checked addition against integer overflow (section 25.2, 28.2 item 4)
		if entry.Count > math.MaxInt64-oldTotal {
			f.collector.AddInvalidCounterDeltaDropped(uint64(entry.Count))
			delete(batch, objID) // Mark terminal immediately so it won't be recounted on shutdown!
			continue
		}

		newTotal := oldTotal + entry.Count
		prepared[k] = newTotal
		validChunkKeys = append(validChunkKeys, k)
		chunkCommittedDelta = retry.SaturatingAdd(chunkCommittedDelta, uint64(entry.Count))
	}

	if len(prepared) == 0 {
		for _, k := range chunkKeys {
			delete(batch, protocol.ObjectID{Bucket: bucketID, Key: k})
		}
		return nil
	}

	// ==========================================
	// Phase 2: PREPARED -> SET_RETRY -> COUNTER_COMMITTED (sections 26.3, 27.2, 28.2)
	// ==========================================
	f.collector.AddPendingPreparedChunks(1)
	f.preparedHeld++

	setBudget := retry.NewRetryBudget(f.cfg.CounterSetMaxAttempts, f.cfg.CounterSetMaxElapsed(), f.cfg.RetryBase(), f.cfg.RetryMax())
	for {
		if ctx.Err() != nil {
			f.collector.AddPendingPreparedChunks(-1)
			f.preparedHeld--
			return ctx.Err()
		}
		if !setBudget.CanAttempt() {
			// All attempts completed and confirmed not-applied (section 26.3, 27.2)
			f.collector.IncSetRetryExhausted()
			f.collector.AddDroppedDeltaSet(chunkCommittedDelta)
			f.collector.AddPendingPreparedChunks(-1)
			f.preparedHeld--
			for _, k := range validChunkKeys {
				delete(batch, protocol.ObjectID{Bucket: bucketID, Key: k})
			}
			return nil // Drop delta chunk, continue with next chunk
		}

		setBudget.RecordAttempt()
		f.collector.IncSetAttempts()
		err := f.store.SetCounters(ctx, g.CounterOID, prepared)
		if err == nil {
			// Counter commit confirmed success (section 27.2)
			f.collector.AddCommittedCounterDelta(chunkCommittedDelta)
			f.collector.AddPendingPreparedChunks(-1)
			f.preparedHeld--
			for _, k := range validChunkKeys {
				delete(batch, protocol.ObjectID{Bucket: bucketID, Key: k})
			}
			break
		}

		f.collector.IncSetErrors()
		if store.IsPermanent(err) {
			f.collector.IncPermanentErrors()
			f.collector.SetReadyState(false)
			// Park worker, retain f.preparedHeld (section 28.2 item 5)!
			return store.WithPhase("counter_set", err)
		}
		if errors.Is(err, store.ErrUnknownOutcome) {
			f.collector.IncSetUnknown()
			f.collector.AddUnresolvedDelta(chunkCommittedDelta)
			f.collector.SetReadyState(false)
			for _, k := range validChunkKeys {
				delete(batch, protocol.ObjectID{Bucket: bucketID, Key: k})
			}
			// Park worker, retain f.preparedHeld (section 28.2 item 5)!
			return store.WithPhase("counter_set", err)
		}

		if !errors.Is(err, store.ErrTransient) {
			// Section 29.6: Unclassified write error lacking proof: treat conservatively as unresolved
			f.collector.IncSetUnknown()
			f.collector.AddUnresolvedDelta(chunkCommittedDelta)
			f.collector.SetReadyState(false)
			for _, k := range validChunkKeys {
				delete(batch, protocol.ObjectID{Bucket: bucketID, Key: k})
			}
			// Park worker, retain f.preparedHeld (section 28.2 item 5)!
			return store.WithPhase("counter_set", err)
		}

		if ctx.Err() != nil {
			f.collector.AddPendingPreparedChunks(-1)
			f.preparedHeld--
			return ctx.Err()
		}

		// Confirmed transient not-applied: retry with exact prepared totals
		if !setBudget.Sleep(ctx, f.rng) {
			if ctx.Err() != nil {
				f.collector.AddPendingPreparedChunks(-1)
				f.preparedHeld--
				return ctx.Err()
			}
			f.collector.IncSetRetryExhausted()
			f.collector.AddDroppedDeltaSet(chunkCommittedDelta)
			f.collector.AddPendingPreparedChunks(-1)
			f.preparedHeld--
			for _, k := range validChunkKeys {
				delete(batch, protocol.ObjectID{Bucket: bucketID, Key: k})
			}
			return nil
		}
	}

	// ==========================================
	// Phase 3: SCHEDULE_PENDING -> DONE (sections 15.1, 26.3, 27.2)
	// ==========================================
	// Counter is committed! If stopped before schedule runs, record ScheduleMissing.
	if ctx.Err() != nil {
		f.collector.IncScheduleMissing()
		return ctx.Err()
	}

	nowSec := time.Now().UTC().Unix()
	dayIndex, err := protocol.DayIndex(nowSec, f.cfg.DaySeconds)
	if err != nil {
		f.collector.IncScheduleErrors()
		f.collector.IncScheduleMissing()
		return nil
	}

	scheduleOID, err := protocol.ScheduleOID(dayIndex, g.Tenant, g.BucketInstance, g.ShardVersion, g.ShardNumber)
	if err != nil {
		f.collector.IncScheduleErrors()
		f.collector.IncScheduleMissing()
		return nil
	}

	schBudget := retry.NewRetryBudget(f.cfg.ScheduleMaxAttempts, f.cfg.ScheduleMaxElapsed(), f.cfg.RetryBase(), f.cfg.RetryMax())
	for {
		if ctx.Err() != nil {
			f.collector.IncScheduleMissing()
			return ctx.Err()
		}
		if !schBudget.CanAttempt() {
			f.collector.IncScheduleMissing()
			f.collector.IncScheduleRetryExhausted()
			break
		}

		schBudget.RecordAttempt()
		f.collector.IncScheduleAttempts()

		err := f.store.UpsertSchedule(ctx, scheduleOID, validChunkKeys)
		if err == nil {
			// Schedule confirmed success: do not increment ScheduleMissing (section 27.2)
			break
		}

		f.collector.IncScheduleErrors()
		if errors.Is(err, store.ErrPermanent) {
			f.collector.IncScheduleMissing()
			f.collector.IncPermanentErrors()
			f.collector.SetReadyState(false)
			return nil // Counter committed, do not undo, complete chunk
		}

		if ctx.Err() != nil {
			f.collector.IncScheduleMissing()
			return ctx.Err()
		}

		if !schBudget.Sleep(ctx, f.rng) {
			f.collector.IncScheduleMissing()
			f.collector.IncScheduleRetryExhausted()
			break
		}
	}

	return nil
}
