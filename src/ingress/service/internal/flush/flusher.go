package flush

import (
	"context"
	"math"
	"math/rand"
	"time"

	"github.com/strycks/rgw-tiering-ingress/internal/config"
	"github.com/strycks/rgw-tiering-ingress/internal/observability"
	"github.com/strycks/rgw-tiering-ingress/internal/protocol"
	"github.com/strycks/rgw-tiering-ingress/internal/store"
)

type DeltaEntry struct {
	Canonical string
	Hash      uint32
	Count     int64
}

// DeltaBatch maps Base64url OMAP key -> DeltaEntry
type DeltaBatch map[string]*DeltaEntry

type Flusher struct {
	cfg       *config.Config
	store     store.Store
	collector *observability.Collector
	rng       *rand.Rand
}

func NewFlusher(cfg *config.Config, s store.Store, c *observability.Collector) *Flusher {
	return &Flusher{
		cfg:       cfg,
		store:     s,
		collector: c,
		rng:       rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

// FlushBatch processes a frozen DeltaBatch through the strict state machine:
// Group by OMAP shard -> Chunk by keys/bytes -> Read -> Prepare -> Frozen Set Retries -> Schedule -> Done
func (f *Flusher) FlushBatch(ctx context.Context, batch DeltaBatch) error {
	if len(batch) == 0 {
		return nil
	}

	startTime := time.Now()
	f.collector.SetLastBatchSize(int64(len(batch)))

	// 1. Group keys by OMAP shard ID (Hash % omap_shard_cnt)
	groups := make(map[uint64][]string)
	for omapKey, entry := range batch {
		omapID := protocol.OmapShardID(entry.Hash, f.cfg.OmapShardCnt)
		groups[omapID] = append(groups[omapID], omapKey)
	}

	// 2. Process each OMAP shard sequentially
	for omapID, omapKeys := range groups {
		counterOID := protocol.CounterOID(f.cfg.IngressID, omapID)

		// Split omapKeys into bounded chunks (by batch_max_keys and batch_max_bytes)
		chunks := f.splitIntoChunks(omapKeys, batch)

		for _, chunkKeys := range chunks {
			if err := f.processChunk(ctx, counterOID, omapID, chunkKeys, batch); err != nil {
				return err
			}
		}
	}

	durMs := time.Since(startTime).Milliseconds()
	f.collector.SetLastFlushDurationMs(durMs)
	f.collector.IncCompletedBatches()
	return nil
}

func (f *Flusher) splitIntoChunks(keys []string, batch DeltaBatch) [][]string {
	var chunks [][]string
	var curChunk []string
	curBytes := 0

	for _, k := range keys {
		entry := batch[k]
		// Estimate entry payload: key length + canonical length + ~32 bytes overhead
		entryBytes := len(k) + len(entry.Canonical) + 32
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
	counterOID string,
	omapID uint64,
	chunkKeys []string,
	batch DeltaBatch,
) error {
	// ==========================================
	// Phase 1: UNREAD -> READ_RETRY -> PREPARED
	// ==========================================
	var existingTotals map[string]int64
	backoff := f.cfg.RetryBase()

	for {
		f.collector.IncReadAttempts()
		totals, err := f.store.ReadCounters(ctx, counterOID, chunkKeys)
		if err == nil {
			existingTotals = totals
			break
		}

		f.collector.IncReadErrors()
		if ctx.Err() != nil {
			return ctx.Err()
		}

		f.sleepBackoff(ctx, backoff)
		backoff = f.nextBackoff(backoff)
	}

	// Compute prepared immutable totals: checked_add(existing, delta)
	prepared := make(map[string]int64, len(chunkKeys))
	validChunkKeys := make([]string, 0, len(chunkKeys))
	var chunkCommittedDelta uint64

	for _, k := range chunkKeys {
		entry := batch[k]
		oldTotal := existingTotals[k] // 0 if absent

		// Checked addition
		if oldTotal < 0 || entry.Count < 0 {
			f.collector.AddInvalidCounterDeltaDropped(uint64(entry.Count))
			continue
		}
		if entry.Count > math.MaxInt64-oldTotal {
			// Overflow!
			f.collector.AddInvalidCounterDeltaDropped(uint64(entry.Count))
			continue
		}

		newTotal := oldTotal + entry.Count
		prepared[k] = newTotal
		validChunkKeys = append(validChunkKeys, k)
		chunkCommittedDelta += uint64(entry.Count)
	}

	if len(prepared) == 0 {
		return nil
	}

	// ==========================================
	// Phase 2: PREPARED -> SET_RETRY -> COUNTER_COMMITTED
	// ==========================================
	f.collector.AddPendingPreparedChunks(1)
	defer f.collector.AddPendingPreparedChunks(-1)

	backoff = f.cfg.RetryBase()
	for {
		f.collector.IncSetAttempts()
		err := f.store.SetCounters(ctx, counterOID, prepared)
		if err == nil {
			// Committed successfully!
			f.collector.AddCommittedCounterDelta(chunkCommittedDelta)
			break
		}

		f.collector.IncSetErrors()
		if ctx.Err() != nil {
			return ctx.Err()
		}

		// Strictly retry with EXACT SAME prepared totals. Do NOT re-read or re-add!
		f.sleepBackoff(ctx, backoff)
		backoff = f.nextBackoff(backoff)
	}

	// ==========================================
	// Phase 3: SCHEDULE_PENDING -> DONE
	// ==========================================
	// Date is frozen at the moment counter commit succeeded
	nowUTC := time.Now().UTC().Format("2006-01-02")
	scheduleOID := protocol.ScheduleOID(nowUTC, omapID)

	attempts := 0
	schBackoff := f.cfg.RetryBase()
	for attempts < f.cfg.ScheduleMaxAttempts {
		attempts++
		f.collector.IncScheduleAttempts()

		err := f.store.UpsertSchedule(ctx, scheduleOID, validChunkKeys)
		if err == nil {
			break
		}

		f.collector.IncScheduleErrors()
		if attempts >= f.cfg.ScheduleMaxAttempts {
			// Budget exhausted: record metric and rely on future reconciler
			f.collector.IncScheduleMissing()
			break
		}

		if ctx.Err() != nil {
			return ctx.Err()
		}

		f.sleepBackoff(ctx, schBackoff)
		schBackoff = f.nextBackoff(schBackoff)
	}

	return nil
}

func (f *Flusher) nextBackoff(current time.Duration) time.Duration {
	next := current * 2
	if next > f.cfg.RetryMax() {
		next = f.cfg.RetryMax()
	}
	return next
}

func (f *Flusher) sleepBackoff(ctx context.Context, base time.Duration) {
	// Add jitter +/- 20%
	jitterMs := float64(base.Milliseconds()) * (0.8 + 0.4*f.rng.Float64())
	sleepDur := time.Duration(jitterMs) * time.Millisecond

	select {
	case <-time.After(sleepDur):
	case <-ctx.Done():
	}
}
