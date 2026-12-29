package bump_builder

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	chaintrackslib "github.com/bsv-blockchain/go-chaintracks/chaintracks"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"go.uber.org/zap"

	"github.com/bsv-blockchain/broadcaster/bump"
	"github.com/bsv-blockchain/broadcaster/config"
	"github.com/bsv-blockchain/broadcaster/events"
	"github.com/bsv-blockchain/broadcaster/kafka"
	"github.com/bsv-blockchain/broadcaster/logfields"
	"github.com/bsv-blockchain/broadcaster/metrics"
	"github.com/bsv-blockchain/broadcaster/models"
	"github.com/bsv-blockchain/broadcaster/services"
	"github.com/bsv-blockchain/broadcaster/store"
	"github.com/bsv-blockchain/broadcaster/telemetry"
	"github.com/bsv-blockchain/broadcaster/teranode"
)

// ChainHeaderReader is the narrow contract bump-builder needs from a chain-
// tracker: synchronous lookup of the canonical block header for a given hash.
// Implemented in production by go-chaintracks; mocked in tests.
//
// Returning (nil, nil) is permitted for "header not yet known" so bump-builder
// can fall back to the existing post-build merkle-root validation instead of
// failing the build outright on a transient chaintracks race.
type ChainHeaderReader interface {
	GetHeaderByHash(ctx context.Context, hash *chainhash.Hash) (*chaintrackslib.BlockHeader, error)
	// GetHeaderByHeight returns the ACTIVE-chain header at height. Two
	// distinct non-answers, and callers must tell them apart:
	//
	//   - ABSENCE: (nil, nil), or an error that errors.Is
	//     chaintrackslib.ErrHeaderNotFound — the source positively has no
	//     header at this height (above its tip, or a height it does not
	//     index). go-chaintracks' ChainManager returns the sentinel for
	//     every height at or beyond its tip, so for a walk upward from a
	//     block this is the ordinary end of the chain. Never evidence of
	//     anything: the anchor guard fails open on it, the reconciler
	//     treats it as "nothing more to check" and carries on.
	//   - FAILURE: any other error — the lookup itself did not work. Not a
	//     judgement either way; the anchor guard fails open, but the
	//     reconciler must keep its block queued for a retry rather than
	//     act on the missing answer (it reverts, parks or reactivates on
	//     what it learns here, and a transient failure must not drive
	//     those). The reconciler classifies both at one place, activeHashAt.
	//
	// Unlike GetHeaderByHash, which also resolves same-height alternates
	// from the header index, this is a main-chain-membership source: the
	// anchor guard and the reorg reconciler both compare a block hash
	// against it to decide canonicality (issue #279).
	GetHeaderByHeight(ctx context.Context, height uint32) (*chaintrackslib.BlockHeader, error)
}

type Builder struct {
	services.ReadyHook

	cfg       *config.Config
	logger    *zap.Logger
	store     store.Store
	producer  *kafka.Producer
	publisher events.Publisher // nil-safe; broadcasts MINED status to SSE / webhooks
	consumer  *kafka.ConsumerGroup
	teranode  *teranode.Client
	// chainHeader, when non-nil, supplies the canonical merkle root for a
	// block hash so the datahub-fetched response can be cross-checked at
	// fetch time. Lets us reject a pruned/lying peer's response before
	// BuildCompoundBUMP wastes a round of failed AssembleBUMP calls. nil is
	// the legacy / regtest path — the post-build ValidateCompoundRoot at
	// builder.go (below) is still the final safety net.
	chainHeader ChainHeaderReader
}

// New constructs a Builder. producer is the shared process-wide producer —
// the builder reuses it (for DLQ routing) rather than creating a duplicate
// connection. publisher fans MINED status updates out to subscribers.
// teranodeClient supplies the live datahub URL list (static + p2p-discovered,
// refreshed from the shared store) used for block fetches.
//
// The block-processing watchdog lives in services/watchdog and runs as a
// separate BSV Broadcaster service (mode=watchdog) — bump-builder is no longer
// responsible for stale-block recovery.
func New(
	cfg *config.Config,
	logger *zap.Logger,
	producer *kafka.Producer,
	publisher events.Publisher,
	st store.Store,
	teranodeClient *teranode.Client,
	chainHeader ChainHeaderReader,
) *Builder {
	// Export every series this service can emit at 0 from the first scrape —
	// a series born mid-burst is invisible to increase() until its second
	// sample, which made a whole block's MINED transitions vanish from
	// dashboards after every rollout. The build-outcome children matter most:
	// a first-occurrence build failure must not be swallowed by increase().
	metrics.PreRegisterStatusTransitions(models.StatusMined)
	metrics.PreRegisterBumpOutcomes()
	metrics.PreRegisterBlockStatusTransitions()
	return &Builder{
		cfg:         cfg,
		logger:      logger.Named("bump-builder"),
		store:       st,
		producer:    producer,
		publisher:   publisher,
		teranode:    teranodeClient,
		chainHeader: chainHeader,
	}
}

// combineValidators chains two validators: both must accept for the response
// to be accepted. nil inputs are no-ops, so callers can compose conditionally
// without nil guards at each call site.
func combineValidators(a, b bump.BlockDataValidator) bump.BlockDataValidator {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	return func(hashes []chainhash.Hash, root *chainhash.Hash) error {
		if err := a(hashes, root); err != nil {
			return err
		}
		return b(hashes, root)
	}
}

// headerWaitPollInterval is the pause between chaintracks header lookups
// while chainHeaderRootValidator waits out the ingestion race (see below).
// 1s keeps the wait responsive without hammering the chaintracks API.
const headerWaitPollInterval = time.Second

// chainHeaderRootValidator returns a validator that compares the datahub's
// header merkle root against the canonical merkle root from chaintracks. A
// mismatch means the datahub returned a block representation that doesn't
// belong to the canonical chain (pruned peer, stale cache, malicious peer),
// so the fetch loop should fall through to the next URL.
//
// chaintracks not knowing the header yet is a real race: its teranode P2P
// subscription is independent of the Kafka BLOCK_PROCESSED message that
// drives bump-builder, and for a block mined seconds earlier the Kafka path
// usually wins. The validator retries the lookup for up to
// bump_builder.header_wait_ms so the race resolves into a real cross-check
// instead of a silent skip; only when chaintracks still doesn't know the
// header after the wait does it soft-fail to "no validation" (post-build
// ValidateCompoundRoot still runs and catches any compound that doesn't
// reconcile — but that check uses the datahub's own root, so it cannot
// prove canonicality the way this one does).
func (b *Builder) chainHeaderRootValidator(ctx context.Context, blockHash string, logger *zap.Logger) bump.BlockDataValidator {
	if b.chainHeader == nil {
		return nil
	}
	hashObj, err := chainhash.NewHashFromHex(blockHash)
	if err != nil {
		logger.Warn("skipping canonical-root validation: invalid block hash", zap.Error(err))
		return nil
	}
	// One wall-clock budget for the whole block, shared by every per-URL
	// invocation of the validator: the race being waited out is chaintracks
	// ingesting THIS block, so the clock starts once. If chaintracks is
	// genuinely down, only the first fetch attempt pays the wait — later
	// URLs find the budget spent and degrade to a single lookup each.
	var headerWaitDeadline time.Time
	if wait := time.Duration(b.cfg.BumpBuilder.HeaderWaitMs) * time.Millisecond; wait > 0 {
		headerWaitDeadline = time.Now().Add(wait)
	}
	return func(_ []chainhash.Hash, fetchedRoot *chainhash.Hash) error {
		header, lookupErr := b.lookupHeaderWithWait(ctx, hashObj, headerWaitDeadline, logger)
		if lookupErr != nil || header == nil {
			// Soft-fail: log and accept the response. Post-build
			// ValidateCompoundRoot is still the final guard.
			if lookupErr != nil && !errors.Is(lookupErr, context.Canceled) {
				logger.Warn(
					"chaintracks header still unknown after wait; skipping canonical-root validation",
					logfields.BlockHash(blockHash),
					zap.Int("header_wait_ms", b.cfg.BumpBuilder.HeaderWaitMs),
					zap.Error(lookupErr),
				)
			}
			return nil
		}
		if fetchedRoot == nil || !header.MerkleRoot.IsEqual(fetchedRoot) {
			canonical := "<nil>"
			if header != nil {
				canonical = header.MerkleRoot.String()
			}
			fetched := "<nil>"
			if fetchedRoot != nil {
				fetched = fetchedRoot.String()
			}
			return fmt.Errorf("merkle_root mismatch: canonical %s, datahub %s", canonical, fetched)
		}
		return nil
	}
}

// lookupHeaderWithWait fetches the block header from chaintracks, retrying
// until deadline while chaintracks catches up on a freshly-mined block (its
// P2P ingestion races the Kafka path that drives bump-builder). Returns the
// last lookup outcome once the deadline passes; a zero/past deadline
// degrades to a single lookup. Context cancellation aborts the wait
// immediately.
func (b *Builder) lookupHeaderWithWait(ctx context.Context, hashObj *chainhash.Hash, deadline time.Time, logger *zap.Logger) (*chaintrackslib.BlockHeader, error) {
	header, lookupErr := b.chainHeader.GetHeaderByHash(ctx, hashObj)
	if (lookupErr == nil && header != nil) || errors.Is(lookupErr, context.Canceled) {
		return header, lookupErr
	}
	if !time.Now().Before(deadline) {
		return header, lookupErr
	}

	logger.Debug("chaintracks header not yet known; waiting for ingestion",
		zap.Duration("budget", time.Until(deadline)))
	ticker := time.NewTicker(headerWaitPollInterval)
	defer ticker.Stop()
	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
		}
		header, lookupErr = b.chainHeader.GetHeaderByHash(ctx, hashObj)
		if (lookupErr == nil && header != nil) || errors.Is(lookupErr, context.Canceled) {
			return header, lookupErr
		}
	}
	return header, lookupErr
}

// anchorVerdict is anchorDecision's outcome.
type anchorVerdict int

const (
	// anchorAllow: the block is the active-chain block at its height, or
	// chaintracks cannot judge (unknown height, lag, guard disabled, no
	// chainHeader wired). Fail-open by design — a wrong optimistic anchor
	// is healed by the anchor reconciler, whereas a false denial would
	// strand the block's txs with no recovery trigger.
	anchorAllow anchorVerdict = iota
	// anchorDeny: positive evidence that the active chain has a DIFFERENT
	// block at this height — anchoring txs to this block would repeat
	// issue #279's orphan-anchored MINED rows.
	anchorDeny
)

// anchorDecision is the write-time anchor guard (issue #279): before txs
// are marked MINED against blockHash, check that the block is the
// active-chain block at its height per chaintracks. Denial requires
// positive evidence — GetHeaderByHeight knows the height AND the hash
// differs. Everything else (nil reader, guard disabled, height unknown,
// lookup error) allows: chaintracks' P2P ingestion legitimately races the
// Kafka path that drives bump-builder, and the tie-scan + reconciler net
// catches any optimistic anchor the race lets through.
func (b *Builder) anchorDecision(ctx context.Context, logger *zap.Logger, blockHash string, blockHeight uint64) anchorVerdict {
	if b.chainHeader == nil || !b.cfg.BumpBuilder.AnchorGuardEnabled {
		return anchorAllow
	}
	if blockHeight == 0 || blockHeight > math.MaxUint32 {
		return anchorAllow
	}
	active, err := b.chainHeader.GetHeaderByHeight(ctx, uint32(blockHeight))
	if err != nil || active == nil {
		logger.Debug("anchor guard could not verify canonicality; anchoring optimistically",
			logfields.BlockHeight(blockHeight),
			zap.Error(err))
		return anchorAllow
	}
	if active.Hash.String() == blockHash {
		return anchorAllow
	}
	logger.Error("anchor guard: active chain has a different block at this height — refusing to mark MINED",
		logfields.BlockHash(blockHash),
		logfields.BlockHeight(blockHeight),
		zap.String("active_block_hash", active.Hash.String()))
	return anchorDeny
}

// handleAnchorDenied finalizes a block the guard refused to anchor: the
// processing row is stamped (so the watchdog never re-drives it) and marked
// orphaned — routing it into the anchor reconciler's queue, which heals any
// txs an EARLIER build anchored to it — and its STUMPs are pruned. The
// stored compound BUMP is deliberately retained: it is the store-local
// re-anchor fuel if this block later wins a flip-flop, and the source for
// historical orphaned-anchor proofs.
func (b *Builder) handleAnchorDenied(ctx context.Context, logger *zap.Logger, blockHash string, blockHeight uint64, path string) {
	metrics.BumpBuilderAnchorGuardDeniedTotal.WithLabelValues(path).Inc()
	// Stamp first: markBlockProcessed upserts the row when missing (a
	// never-tip block has no chaintracks header-seen row), so the orphan
	// mark below always has a row to land on.
	b.markBlockProcessed(ctx, logger, blockHash, blockHeight)
	if _, err := b.store.MarkBlocksOrphaned(ctx, []string{blockHash}, time.Now()); err != nil {
		logger.Warn("anchor guard: failed to mark block orphaned; reconciler full-scan will catch it", zap.Error(err))
	}
	if err := b.store.DeleteStumpsByBlockHash(ctx, blockHash); err != nil {
		logger.Warn("anchor guard: failed to clean up STUMPs", zap.Error(err))
	}
}

// markMinedAndPublish moves the txids to MINED and fans the resulting status
// updates out to the events Publisher. blockHeight is required so each
// published status carries the block-height anchor that downstream SSE /
// webhook / BUMP-dedup consumers depend on (issue #87 / F-029). If a backend
// regresses and returns a status with BlockHeight == 0, the publish path
// repairs it from the compound BUMP's height before fanning out so a
// half-applied revert can never reintroduce the original bug.
//
// It reports whether the store write completed in full: false means some of
// the txids are still SEEN_* and the block must stay un-stamped so the
// watchdog re-drives it.
//
// onlyChanged suppresses MINED events for rows already MINED against this
// block. With several merkle-services every block's BLOCK_PROCESSED arrives
// once per service, and each redelivery re-mines the stored BUMP's level-0
// set; those rows must not fan out a second MINED event to SSE/webhook
// subscribers. But "already MINED" only proves the store write landed, not
// that the event went out: a crash between SetMinedByTxIDs and PublishBulk
// leaves the rows MINED and unpublished. The build path therefore passes the
// result of blockFinalized, read before it touches the block: processed_at
// is stamped only after the publish, so a stamped block's MINED rows were
// published, and an unstamped one is republished in full (a duplicate event
// beats a lost one). The short-circuit passes it too, which is safe because
// it un-stamps the block before it mines (see shortCircuit).
//
// That only holds if a failed publish also withholds the stamp, so a
// PublishBulk failure reports false like a partial store write: the block
// stays in the watchdog's stale scan and its re-drive republishes the set.
func (b *Builder) markMinedAndPublish(ctx context.Context, logger *zap.Logger, blockHash string, blockHeight uint64, txids []string, onlyChanged bool) bool {
	var publisher events.Publisher
	var recorder *publishFailureRecorder
	if b.publisher != nil {
		recorder = &publishFailureRecorder{Publisher: b.publisher}
		publisher = recorder
	}
	_, err := setMinedAndPublish(ctx, logger, b.store, publisher, blockHash, blockHeight, txids, "", onlyChanged)
	return err == nil && (recorder == nil || !recorder.failed)
}

// publishFailureRecorder notes whether any PublishBulk call failed.
// setMinedAndPublish logs and carries on past a failed chunk (the rows are
// MINED in the store either way); markMinedAndPublish needs to know so it can
// keep the block un-stamped. Calls are sequential.
type publishFailureRecorder struct {
	events.Publisher

	failed bool
}

func (r *publishFailureRecorder) PublishBulk(ctx context.Context, template *models.TransactionStatus) error {
	err := r.Publisher.PublishBulk(ctx, template)
	if err != nil {
		r.failed = true
	}
	return err
}

// blockFinalized reports whether the block's processed_at is stamped, which
// markMinedAndPublish uses as proof that every row an earlier delivery mined
// against it was also published. A failed read is an error, not an answer:
// taking the block for unstamped would leave its stamp on while rows are
// mined, and a publish failure after that would look finalized.
func (b *Builder) blockFinalized(ctx context.Context, blockHash string) (bool, error) {
	row, err := b.store.GetBlockProcessingStatus(ctx, blockHash)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return false, nil
		}
		return false, fmt.Errorf("reading processed_at: %w", err)
	}
	return row != nil && row.ProcessedAt != nil, nil
}

// takeStamp clears the block's processed_at and reports whether it was set.
func (b *Builder) takeStamp(ctx context.Context, blockHash string) (bool, error) {
	finalized, err := b.blockFinalized(ctx, blockHash)
	if err != nil || !finalized {
		return false, err
	}
	if err := b.store.ClearBlockProcessed(ctx, blockHash); err != nil {
		return false, fmt.Errorf("clearing processed_at before re-mining: %w", err)
	}
	return true, nil
}

// setMinedAndPublish is the shared "mark MINED + fan out" core behind the
// builder's build path and the anchor reconciler's re-anchor path (issue
// #279). extraInfo, when non-empty, is stamped on the published bulk event
// templates (e.g. models.ExtraInfoReorgReanchor) so consumers can tell a
// reorg correction from a plain MINED. onlyChanged filters the fan-out to
// rows whose anchor actually changed (previous status not MINED, or MINED
// against a different block) — the reconciler re-mines a canonical block's
// FULL BUMP set for idempotency, and rows already correctly anchored must
// not spam duplicate events.
func setMinedAndPublish(
	ctx context.Context,
	logger *zap.Logger,
	st store.Store,
	publisher events.Publisher,
	blockHash string,
	blockHeight uint64,
	txids []string,
	extraInfo string,
	onlyChanged bool,
) (int, error) {
	// Every backend returns the rows it DID anchor alongside the error —
	// Aerospike per chunk, Pebble and MongoDB per row — and those rows are
	// MINED in the store from that moment. They have left the set a retry
	// would re-derive, so if their MINED event is not published here it is
	// never published and subscribers keep them at SEEN_* forever. So log
	// the failure and carry on with whatever landed.
	//
	// The rows that did NOT land are the caller's problem, which is why the
	// error is still returned rather than swallowed: on the build path they
	// stay SEEN_* and only a re-drive of the block can move them, so the
	// caller must withhold the processed_at stamp that would retire the
	// block from the watchdog's stale scan; on the reconciler's paths the
	// orphan must stay queued rather than be reverted or stamped. The
	// returned count is the rows that landed AND were fanned out.
	//
	// onlyChanged also goes to the store, which then leaves rows already
	// MINED on this block untouched: re-stamping them without an event would
	// move them past SSE clients' Last-Event-ID and replay the block on the
	// next reconnect.
	prevs, mined, err := st.SetMinedByTxIDs(ctx, blockHash, blockHeight, txids, onlyChanged)
	if err != nil {
		logger.Error(
			"failed to set mined status; publishing the rows that were anchored before the failure",
			zap.Int("anchored", len(mined)),
			zap.Int("requested", len(txids)),
			zap.Error(err),
		)
		if len(mined) == 0 {
			return 0, err
		}
	}
	// onlyChanged: keep only actual anchor transitions. prevs and mined are
	// parallel slices per the SetMinedByTxIDs contract. The store already
	// skipped rows MINED here at this height; this drops the ones it rewrote
	// to repair the height.
	if onlyChanged {
		filteredPrevs := prevs[:0]
		filteredMined := mined[:0]
		for i, prev := range prevs {
			if i >= len(mined) {
				break
			}
			if prev != nil && prev.Status == models.StatusMined && prev.BlockHash == blockHash {
				continue
			}
			filteredPrevs = append(filteredPrevs, prev)
			filteredMined = append(filteredMined, mined[i])
		}
		prevs, mined = filteredPrevs, filteredMined
		if len(mined) == 0 {
			return 0, err
		}
	}

	logger.Info(
		"set transactions to MINED",
		zap.Int("count", len(mined)),
		logfields.BlockHeight(blockHeight),
		zap.String("extra_info", extraInfo),
	)
	metrics.BumpBuilderTxidsMinedTotal.Add(float64(len(mined)))
	// Observe the per-tx age of the previous status row so an operator can see
	// how long each tx sat at SEEN_ON_NETWORK / SEEN_MULTIPLE_NODES before the
	// block landed. Pairs with bsv_broadcaster_bump_builder_build_duration_seconds for
	// the block-level latency (BLOCK_PROCESSED → BUMP-persisted).
	for i, prev := range prevs {
		if prev == nil || prev.Timestamp.IsZero() || i >= len(mined) {
			continue
		}
		metrics.StatusTransitionAge.
			WithLabelValues(string(prev.Status), string(models.StatusMined)).
			Observe(time.Since(prev.Timestamp).Seconds())
	}

	minedTxIDs := make([]string, len(mined))
	for i, st := range mined {
		minedTxIDs[i] = st.TxID
	}
	// MINED line, split by level. Info gets ONE bounded line per block:
	// TxIDBatch caps the list at maxTxIDsPerLine but txid_count always
	// carries the TRUE total, so Info-level volume stays flat regardless of
	// block size (a 40k-tx block previously chunked into ~41 Info lines,
	// ~2.7 MB per block). Independent of the publisher wiring below, since
	// this is the lifecycle log, not the downstream fan-out.
	logger.Info(
		"transactions mined",
		append(
			[]zap.Field{logfields.BlockHash(blockHash), logfields.BlockHeight(blockHeight)},
			logfields.TxIDBatch(minedTxIDs)...,
		)...,
	)
	// Debug, not Info, for full searchability: every txid appears in the log
	// stream (chunked, never capped) so a txid or block_hash search in
	// Coralogix still finds the MINED transition regardless of block size
	// when debug logging is enabled, while Info-level volume stays flat.
	logfields.ForEachTxIDChunk(minedTxIDs, func(chunk []string, chunkIdx, totalChunks int) {
		logger.Debug(
			"transactions mined",
			logfields.BlockHash(blockHash),
			logfields.BlockHeight(blockHeight),
			logfields.TxIDCount(len(minedTxIDs)),
			logfields.TxIDs(chunk),
			zap.Int("chunk_index", chunkIdx),
			zap.Int("chunk_total", totalChunks),
		)
	})

	if len(mined) == 0 || publisher == nil {
		return len(mined), err
	}
	// Coalesce the N-per-block MINED fan-out into bulk events. Without this, a
	// single BUMP build for a 14k-tx block produced 14k individual publish
	// calls, which overran the webhook service's 1024-cap work queue and
	// triggered ~185k drops/block. Subscribers (SSE, webhook) unfan from the
	// bulk template in their own handlers.
	//
	// Chunk the txids so one event never exceeds the Kafka producer's max
	// message size: a ~27k-tx block serialized to ~1.85 MB, over the 1 MiB
	// default Producer.MaxMessageBytes, so PublishBulk failed and the MINED
	// event was silently dropped for large blocks (the DB status was still
	// MINED, but SSE/webhook subscribers never saw it). Each txid is ~67 bytes
	// of JSON, so maxTxIDsPerBulkEvent keeps every event well under the limit.
	publishTxIDs := minedTxIDs
	for start := 0; start < len(publishTxIDs); start += maxTxIDsPerBulkEvent {
		end := start + maxTxIDsPerBulkEvent
		if end > len(publishTxIDs) {
			end = len(publishTxIDs)
		}
		// Stamp the event with the STORE's MINED transition timestamp (mined
		// is parallel to minedTxIDs, and every row of one SetMinedByTxIDs call
		// shares it), not a fresh time.Now(). The SSE event id is this
		// timestamp, and SSE catchup (Last-Event-ID reconnect and mid-stream
		// drop recovery) queries the store strictly-after timestamp_at — a
		// publish-time stamp sits seconds AFTER timestamp_at for a big block
		// (the 40k-row UPDATE + chunked logging run in between), so a client
		// resuming from a live event id would silently skip the whole block's
		// rows. Keeping the id in the timestamp_at domain makes the resume
		// watermark exact.
		ts := mined[start].Timestamp
		if ts.IsZero() {
			ts = time.Now()
		}
		template := &models.TransactionStatus{
			Status:      models.StatusMined,
			BlockHash:   blockHash,
			BlockHeight: blockHeight,
			Timestamp:   ts,
			TxIDs:       publishTxIDs[start:end],
			ExtraInfo:   extraInfo,
		}
		if pubErr := publisher.PublishBulk(ctx, template); pubErr != nil {
			logger.Warn(
				"failed to publish bulk MINED",
				logfields.BlockHash(blockHash),
				zap.Int("chunk_start", start),
				zap.Int("chunk_size", end-start),
				logfields.TxIDCount(len(publishTxIDs)),
				zap.Error(pubErr),
			)
		}
	}
	return len(mined), err
}

// maxTxIDsPerBulkEvent caps how many txids ride in a single bulk MINED event.
// A txid is 64 hex chars (~67 bytes of JSON with quoting + comma); 5000 keeps a
// bulk event around 340 KB, comfortably under the 1 MiB default Kafka
// Producer.MaxMessageBytes even with the status envelope.
const maxTxIDsPerBulkEvent = 5000

func (b *Builder) Name() string { return "bump-builder" }

func (b *Builder) Start(ctx context.Context) error {
	consumer, err := kafka.NewConsumerGroup(kafka.ConsumerConfig{
		Broker:     b.producer.Broker(),
		GroupID:    b.cfg.Kafka.ConsumerGroup + "-bump-builder",
		Topics:     []string{kafka.TopicBlockProcessed},
		Handler:    b.handleMessage,
		Producer:   b.producer,
		MaxRetries: b.cfg.Kafka.MaxRetries,
		Logger:     b.logger,
	})
	if err != nil {
		return fmt.Errorf("creating consumer group: %w", err)
	}
	b.consumer = consumer

	b.logger.Info(
		"bump builder started",
		zap.Int("grace_window_ms", b.cfg.BumpBuilder.GraceWindowMs),
	)

	// STUMP janitor: drops STUMP rows of blocks whose BUMP was built more
	// than bump_builder.stump_retention_minutes ago. The build path no
	// longer prunes right away — every merkle-service delivers its own
	// STUMP set and a later BLOCK_PROCESSED re-reads the full set to decide
	// whether it adds leaves — so retention is what bounds the stumps table.
	// Runs once at startup and then periodically.
	go b.runStumpJanitor(ctx)

	// Readiness: the consumer group is constructed (brokers reachable); Run
	// blocks until shutdown, so the signal precedes the actual group join
	// and a persistent join failure is not reflected in /ready. The janitor
	// above is best-effort cleanup and does not gate readiness.
	b.SignalReady()
	return consumer.Run(ctx)
}

// defaultStumpRetention is used when bump_builder.stump_retention_minutes
// is unset.
const defaultStumpRetention = 60 * time.Minute

// stumpRetention is how long a block's STUMPs outlive its BUMP build.
func (b *Builder) stumpRetention() time.Duration {
	if m := b.cfg.BumpBuilder.StumpRetentionMinutes; m > 0 {
		return time.Duration(m) * time.Minute
	}
	return defaultStumpRetention
}

// runStumpJanitor runs pruneOrphanStumps at startup and then every quarter
// of the retention window (at least once a minute) until ctx is canceled.
func (b *Builder) runStumpJanitor(ctx context.Context) {
	b.pruneOrphanStumps(ctx)
	interval := b.stumpRetention() / 4
	if interval < time.Minute {
		interval = time.Minute
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			b.pruneOrphanStumps(ctx)
		}
	}
}

// pruneOrphanStumps walks the most recent block_processing rows and deletes
// STUMP rows for any block whose bump_built_at is older than the retention
// window.
//
// Eligibility is by bump_built_at age while the walk is by height, so the
// horizon has to cover every block that may still be inside the retention
// window: the walk continues past the watchdog's recency depth while the
// page just read holds a built row younger than retention or a row whose
// header was seen within retention plus an hour of slack. Only once a page
// below the depth has neither does the walk stop, which keeps a long-running
// deployment from scanning ancient history every tick. A block built by a
// late /reprocess long after its header was seen and already below that
// horizon is the residual case and leaks a few STUMP rows at most.
//
// This catches the "happy-path delete failed transiently" orphan case. The
// "perma-failure" case (BUMP build never validates, stumps stuck forever
// after Kafka DLQ) needs a different cleanup path keyed on block age rather
// than bump_built_at — tracked separately; the metric
// bsv_broadcaster_bump_builder_empty_stump_blocks_total will surface accumulation if
// it becomes a real issue.
func (b *Builder) pruneOrphanStumps(ctx context.Context) {
	// Use the watchdog's RecencyDepth as the scan horizon — anything older
	// than (tip - RecencyDepth) is outside BSV Broadcaster's recovery window anyway.
	// Default to 144 (~24h at 10min blocks) when watchdog is disabled.
	rd := b.cfg.Watchdog.RecencyDepth
	if rd <= 0 {
		rd = 144
	}
	depth := uint64(rd)

	tip, err := b.store.GetActiveTipBlockHeight(ctx)
	if err != nil {
		b.logger.Warn("orphan-stump prune: failed to read tip", zap.Error(err))
		return
	}
	if tip == 0 {
		return // empty store / fresh deployment — nothing to prune
	}

	const pageSize = 200
	var (
		cursor    = tip + 1 // exclusive upper bound; first page starts strictly below tip+1
		scanned   int
		pruned    int
		now       = time.Now()
		retention = b.stumpRetention()
		// timeHorizon is the oldest header_seen_at a page may hold before
		// the walk is allowed to stop below the recency depth.
		timeHorizon = now.Add(-retention - time.Hour)
	)
	for {
		if err := ctx.Err(); err != nil {
			return
		}
		rows, err := b.store.ListBlockProcessingStatus(ctx, cursor, pageSize)
		if err != nil {
			b.logger.Warn(
				"orphan-stump prune: list failed",
				zap.Uint64("cursor", cursor),
				zap.Error(err),
			)
			return
		}
		if len(rows) == 0 {
			break
		}
		pageMayHoldRetained := false
		for _, r := range rows {
			scanned++
			if r.HeaderSeenAt.After(timeHorizon) {
				pageMayHoldRetained = true
			}
			if r.BUMPBuiltAt == nil {
				continue
			}
			// An un-stamped block is still being driven: deferred by a later
			// delivery, or mid re-drive by the watchdog, whose /reprocess
			// re-sends STUMPs the next build needs. bump_built_at can be old
			// by then, so its age alone is no reason to prune.
			if r.ProcessedAt == nil {
				continue
			}
			if now.Sub(*r.BUMPBuiltAt) < retention {
				pageMayHoldRetained = true
				continue
			}
			// Idempotent: no-op when there are no stumps for the block.
			if err := b.store.DeleteStumpsByBlockHash(ctx, r.BlockHash); err != nil {
				b.logger.Warn(
					"orphan-stump prune: delete failed",
					logfields.BlockHash(r.BlockHash),
					zap.Error(err),
				)
				continue
			}
			pruned++
		}
		// Stop once we are below the recency window AND this page holds
		// nothing that may still be inside the retention window.
		oldest := rows[len(rows)-1]
		if tip > depth && oldest.BlockHeight <= tip-depth && !pageMayHoldRetained {
			break
		}
		// Advance the keyset cursor strictly below the oldest row we saw.
		if oldest.BlockHeight == 0 {
			break
		}
		cursor = oldest.BlockHeight
	}
	b.logger.Info(
		"orphan-stump prune complete",
		zap.Uint64("tip", tip),
		zap.Uint64("recency_depth", depth),
		zap.Int("scanned", scanned),
		zap.Int("pruned", pruned),
	)
}

func (b *Builder) Stop() error {
	b.logger.Info("stopping bump builder")
	if b.consumer != nil {
		return b.consumer.Close()
	}
	return nil
}

// buildOutcomeStoreFailed is the BumpBuilderBuildDuration outcome for a
// BLOCK_PROCESSED that could not finish because a store read or write failed.
const buildOutcomeStoreFailed = "store_failed"

func (b *Builder) handleMessage(ctx context.Context, msg *kafka.Message) error {
	overallStart := time.Now()
	metrics.BumpBuilderBlocksProcessedTotal.Inc()
	// outcome reflects the terminal disposition of this BLOCK_PROCESSED. Every
	// return path assigns it before returning so the duration histogram lands
	// in the right bucket. There is no bare "success" label: a successful
	// build lands as finalized_complete_no_grace (expected-STUMP set already
	// complete on arrival, grace window skipped) or grace_waited (built after
	// the grace-window path). The label set is closed — keep it in sync with
	// metrics/preregister.go's bumpBuildOutcomes.
	outcome := "grace_waited"
	defer func() {
		metrics.BumpBuilderBuildDuration.WithLabelValues(outcome).Observe(time.Since(overallStart).Seconds())
	}()

	var callback models.CallbackMessage
	if err := json.Unmarshal(msg.Value, &callback); err != nil {
		outcome = "parse_failed"
		return fmt.Errorf("unmarshaling block processed message: %w", err)
	}

	blockHash := callback.BlockHash
	if blockHash == "" {
		outcome = "parse_failed"
		return fmt.Errorf("empty block hash in block_processed message")
	}

	logger := telemetry.LoggerWith(ctx, b.logger.With(logfields.BlockHash(blockHash)))

	// A stored compound BUMP means this BLOCK_PROCESSED is a redelivery:
	// another merkle-service's copy, a watchdog /reprocess, or a DLQ
	// redrive. Every merkle-service builds its STUMPs from the txids IT has
	// registrations for, so a redelivery may carry leaves the stored BUMP
	// lacks (a service that was down while those txs were registered has a
	// smaller set; the one that was up has the larger one). Compare the
	// retained STUMP set against the stored BUMP: nothing new ⇒ short-circuit
	// (re-mine idempotently, re-stamp, publish nothing already MINED);
	// new leaves ⇒ fall through and rebuild from the full set.
	// Each merkle-service announces only the subtrees IT tracks, so judge
	// completeness against every index an earlier, deferred delivery
	// announced too. Otherwise a later delivery with a smaller set (another
	// service's duplicate, or its own watchdog re-drive) could stamp a block
	// that is still owed a STUMP.
	if err := b.widenExpectedSubtrees(ctx, &callback); err != nil {
		outcome = buildOutcomeStoreFailed
		return err
	}

	storedLeaves, handledOutcome, err := b.handleRedelivery(ctx, logger, &callback)
	if err != nil {
		// A redelivery whose stored BUMP or STUMP set cannot be read must
		// not short-circuit or rebuild: re-mining the stored BUMP and
		// re-stamping processed_at would retire a block this delivery may
		// have added leaves to, and rebuilding without the stored leaves
		// skips the no-drop check. Fail the message so Kafka redelivers it
		// once the store answers.
		outcome = buildOutcomeStoreFailed
		return fmt.Errorf("reading stored BUMP/STUMPs on redelivery: %w", err)
	}
	if handledOutcome != "" {
		outcome = handledOutcome
		return nil
	}

	// Read before anything below writes the block: see markMinedAndPublish.
	finalized, err := b.blockFinalized(ctx, blockHash)
	if err != nil {
		outcome = buildOutcomeStoreFailed
		return err
	}

	// Resolve the STUMP set with completeness-first ordering: STUMPs are read
	// BEFORE any grace-window wait, so a block whose expected-STUMP set is
	// already complete (or provably empty) finalizes immediately instead of
	// burning the window. Only an unverifiable set still waits + re-reads.
	// See resolveStumps for the full contract.
	stumps, disposition, done, err := b.resolveStumps(ctx, logger, &callback, storedLeaves != nil)
	if err != nil {
		outcome = disposition
		return err
	}
	if done {
		outcome = disposition
		return nil
	}
	// The build proceeds under its benign disposition; any later failure
	// return overrides outcome with its failure label.
	outcome = disposition

	logger.Info("building compound BUMP", zap.Int("stump_count", len(stumps)))
	logStumpInputs(logger, stumps)

	// 2. Obtain subtree hashes + coinbase BUMP + header merkle root. Prefer the
	// enrichment fields merkle-service attaches to BLOCK_PROCESSED (issue #195):
	// when present they are authoritative and let us build the compound BUMP
	// with ZERO datahub calls, closing the pruned/poisoned-datahub failure
	// class. Otherwise fall back to fetching the block from a datahub.
	//
	// minSubtrees = max(stump.SubtreeIndex)+1 is the floor any valid block
	// representation must satisfy. It validates the datahub response (a peer
	// claiming fewer subtrees is provably wrong) and likewise rejects a callback
	// whose subtree list can't index every STUMP we already hold.
	minSubtrees := 0
	for _, s := range stumps {
		if s.SubtreeIndex+1 > minSubtrees {
			minSubtrees = s.SubtreeIndex + 1
		}
	}

	subtreeHashes, coinbaseBUMP, headerMerkleRoot, ok := callbackBlockData(&callback, minSubtrees, logger)
	if ok {
		metrics.BumpBuilderBlockDataSourceTotal.WithLabelValues("callback").Inc()
		logger.Info(
			"using merkle-service callback block data; skipping datahub fetch",
			zap.Int("subtree_count", len(subtreeHashes)),
		)
	} else {
		var fetchErr error
		subtreeHashes, coinbaseBUMP, headerMerkleRoot, fetchErr = b.fetchBlockDataFromDatahub(ctx, blockHash, minSubtrees, logger)
		if fetchErr != nil {
			outcome = "fetch_failed"
			return fmt.Errorf("fetching block data: %w", fetchErr)
		}
		metrics.BumpBuilderBlockDataSourceTotal.WithLabelValues("datahub").Inc()
	}

	logBlockInputs(logger, subtreeHashes, coinbaseBUMP)

	if len(subtreeHashes) == 0 {
		outcome = "no_subtrees"
		logger.Warn("block has no subtrees, cannot construct BUMPs")
		return nil
	}

	// Per-STUMP assembled paths (before merge) — useful for spotting which subtree
	// contributed a wrong element to the compound BUMP.
	logPerStumpAssembly(logger, stumps, subtreeHashes, coinbaseBUMP)

	// 3. Build compound BUMP (STUMPs are sparse — only for subtrees with tracked txs)
	compound, txids, err := bump.BuildCompoundBUMP(stumps, subtreeHashes, coinbaseBUMP, headerMerkleRoot)
	if err != nil {
		outcome = "build_failed"
		return fmt.Errorf("building compound BUMP: %w", err)
	}

	blockHeight := uint64(compound.BlockHeight)
	bumpBytes := compound.Bytes()
	logCompoundBUMP(logger, compound, bumpBytes, txids)

	// 4. Validate: compound BUMP root must match the block header's merkle root.
	// A mismatch means the compound is malformed (missing siblings, wrong offsets,
	// stale subtree roots, …). Refuse to persist so clients never see a BUMP that
	// fails ComputeRoot, and leave txs non-MINED + STUMPs intact so a retry can
	// rebuild once the inputs are correct.
	if err := bump.ValidateCompoundRoot(compound, headerMerkleRoot); err != nil {
		outcome = "validation_failed"
		dumpBUMPFailureInputs(logger, stumps, subtreeHashes, coinbaseBUMP, headerMerkleRoot, compound, bumpBytes, txids, err)
		return fmt.Errorf("compound BUMP root mismatch for block %s: %w", blockHash, err)
	}

	// 5. Store compound BUMP as binary. On a rebuild the new compound must
	// cover every leaf of the stored one: overwriting with a smaller set
	// would silently drop proofs. That is only reachable if the janitor
	// pruned the first service's STUMPs before this redelivery arrived, and
	// the fix is the same as for an incomplete expected set — hand the block
	// back to the watchdog, whose /reprocess fans out to every merkle-service.
	if storedLeaves != nil {
		// Compound against compound: txids comes from the STUMPs and still
		// carries the coinbase placeholder at subtree 0 offset 0, while the
		// stored BUMP (like this compound) has the real coinbase txid there.
		if dropped := leavesNotIn(storedLeaves, compoundLeaves(compound)); dropped > 0 {
			logger.Error(
				"rebuilt compound would drop leaves of the stored BUMP; keeping the stored BUMP and deferring to the watchdog",
				zap.Int("dropped_leaves", dropped),
				zap.Int("rebuilt_leaves", len(txids)),
			)
			if err := b.deferIncompleteBlock(ctx, logger, blockHash, callback.ExpectedSubtreeIndices); err != nil {
				outcome = buildOutcomeStoreFailed
				return err
			}
			outcome = "deferred_incomplete"
			return nil
		}
	}
	// A rebuild of a block an earlier build finalized takes the old stamp
	// off before touching the BUMP. Until the expanded set is mined in full,
	// the block must stay visible to the watchdog's stale scan: if the mine
	// below fails or partially lands, or the process dies between the
	// overwrite and the mine, the newly covered txs have no other way back.
	// The stamp goes back on below, only once the mine landed. A stamped
	// block without a stored BUMP was finalized as empty and is getting its
	// first tracked txs; it needs the same, or a failed publish would leave
	// the old stamp on and the re-drive would take the now-MINED rows for
	// already published.
	if finalized {
		if err := b.store.ClearBlockProcessed(ctx, blockHash); err != nil {
			outcome = buildOutcomeStoreFailed
			return fmt.Errorf("clearing processed_at before rebuild: %w", err)
		}
	}

	// bump_built_at is the STUMP janitor's retention basis, so it is written
	// before the BUMP and a failure fails the message. Written after, a
	// failed first write would leave the block's STUMPs ineligible forever,
	// and on a rebuild the Kafka retry would short-circuit (the expanded
	// BUMP already covers every retained leaf) and never refresh the old
	// timestamp, making the STUMPs eligible for pruning straight away. If
	// InsertBUMP fails after this, the retry rewrites both.
	if err := b.store.MarkBlockBUMPBuilt(ctx, blockHash, blockHeight, time.Now()); err != nil {
		outcome = buildOutcomeStoreFailed
		return fmt.Errorf("recording bump_built_at: %w", err)
	}
	if err := b.store.InsertBUMP(ctx, blockHash, blockHeight, bumpBytes); err != nil {
		outcome = buildOutcomeStoreFailed
		return fmt.Errorf("storing BUMP: %w", err)
	}

	// 6. Set tracked transactions to MINED — unless the anchor guard has
	// positive evidence the block lost its height to a same-height
	// competitor (issue #279). The BUMP built above stays stored either
	// way: it is the store-local re-anchor fuel if the block later wins a
	// flip-flop, and the source for historical orphaned-anchor proofs.
	//
	// blockHeight is threaded through here (and asserted on the returned
	// statuses below) because downstream SSE/webhook consumers and the
	// dedup path in BUMP-build rely on the height to anchor each MINED
	// status to a specific block — a zero/missing height triggered F-029.
	//
	// BuildCompoundBUMP returns every level-0 hash in the compound; hand the
	// full list to SetMinedByTxIDs and let the store filter by row existence
	// (its UPDATE … WHERE txid IN (…) RETURNING semantics guarantee unknown
	// txids no-op and only actual transitions come back in `mined`). The
	// previous in-memory pre-filter against TxTracker silently dropped txs
	// submitted to api-server after bump-builder's per-pod tracker hydration
	// in microservice mode.
	if b.anchorDecision(ctx, logger, blockHash, blockHeight) == anchorDeny {
		outcome = "skipped_inactive_chain"
		b.handleAnchorDenied(ctx, logger, blockHash, blockHeight, "build")
		return nil
	}
	minedComplete := true
	if len(txids) > 0 {
		minedComplete = b.markMinedAndPublish(ctx, logger, blockHash, blockHeight, txids, finalized)
	}

	// 7. Finalize: the BUMP is built and validated, every expected STUMP was
	// present, and every tracked tx is MINED — so stamp processed_at. This
	// (not the HTTP handler) is now the sole owner of the stamp — see
	// handleBlockProcessed. A soft failure here is self-healing: processed_at
	// stays NULL, the watchdog re-drives the block, and tryShortCircuit
	// re-stamps it on the redelivered BLOCK_PROCESSED.
	//
	// The stamp runs AFTER the mine, and only when the mine landed in full,
	// because processed_at is the only thing keeping this block in the
	// watchdog's stale scan. A partial SetMinedByTxIDs leaves the rows it did
	// not write at SEEN_* with nothing else to re-drive them: the block has a
	// stored BUMP, so no rebuild is triggered, and no other queue holds those
	// txids. Withholding the stamp is the retry signal — the watchdog re-fires
	// BLOCK_PROCESSED, tryShortCircuit re-mines the stored BUMP's full level-0
	// set (idempotent: rows already MINED here are a no-op), and stamps.
	switch {
	case minedComplete && storedLeaves != nil:
		b.markBlockProcessed(ctx, logger, blockHash, blockHeight)
		outcome = "rebuilt"
	case minedComplete:
		b.markBlockProcessed(ctx, logger, blockHash, blockHeight)
	default:
		// Not a terminal lifecycle success. The histogram must not keep
		// the benign build disposition (finalized_complete_no_grace or
		// grace_waited): those labels mean the block finished. store_failed
		// is the existing failure outcome. processed_at stays unset, so
		// ListStaleBlockProcessingStatus (processed_at IS NULL, status
		// active, header already seen) still returns this block and the
		// watchdog re-drives it via /reprocess. The stored BUMP is what
		// that re-drive mines; shortCircuit is idempotent for rows
		// already MINED.
		//
		// Kafka redelivery is not that recovery path. This handler returns
		// nil, and ConsumerGroup.processOne commits the offset when the
		// handler returns nil. Returning the SetMined error would retry
		// and then dead-letter a message that cannot finish until the
		// watchdog re-drives the block.
		outcome = buildOutcomeStoreFailed
		logger.Warn(
			"SetMinedByTxIDs did not complete; leaving processed_at unset so the watchdog can re-drive this block",
			logfields.BlockHash(blockHash),
			logfields.BlockHeight(blockHeight),
			zap.Int("requested", len(txids)),
		)
	}

	// STUMPs are NOT pruned here. Every configured merkle-service delivers
	// its own STUMP set for the block, and the next BLOCK_PROCESSED decides
	// whether it adds leaves by re-reading the full retained set (see the
	// top of this function). The janitor deletes them once the BUMP is older
	// than bump_builder.stump_retention_minutes.
	logger.Info(
		"BUMP built successfully",
		zap.Int("level0_count", len(txids)),
		zap.Int("stump_count", len(stumps)),
		zap.Bool("rebuilt", storedLeaves != nil),
	)
	return nil
}

// handleRedelivery decides what a BLOCK_PROCESSED for a block that already
// has a compound BUMP means. It returns a non-empty outcome when the
// delivery was fully handled by the short-circuit (nothing new; the stored
// level-0 set was re-mined and the block re-stamped), or the stored BUMP's
// leaf set when the caller must go through resolveStumps as a rebuild: the
// retained STUMPs add leaves, or the callback expects a subtree index with
// no retained STUMP yet. Both are nil/"" when no BUMP exists yet. A read
// failure is returned as an error: without the stored BUMP and the STUMP set
// there is no telling whether this delivery adds leaves, so neither path may
// run.
func (b *Builder) handleRedelivery(ctx context.Context, logger *zap.Logger, callback *models.CallbackMessage) (storedLeaves map[string]struct{}, outcome string, err error) {
	blockHash := callback.BlockHash
	height, storedTxIDs, ok, err := b.loadStoredBUMP(ctx, logger, blockHash)
	if err != nil || !ok {
		return nil, "", err
	}
	stumps, err := b.store.GetStumpsByBlockHash(ctx, blockHash)
	if err != nil {
		return nil, "", err
	}
	newLeaves, err := leavesBeyondStoredBUMP(stumps, storedTxIDs)
	if err != nil {
		return nil, "", err
	}
	// Nothing new retained is not the same as nothing new coming: this
	// service may expect a subtree whose STUMP is still retrying. The
	// short-circuit would re-stamp the block and retire it from the
	// watchdog, so such a delivery takes the rebuild path instead, whose
	// grace window and completeness gate defer the block if the STUMP does
	// not show up.
	//
	// Only while STUMPs are retained, though: once the janitor has pruned
	// them (the block was finalized long enough ago), every index would read
	// as missing and a plain redelivery (Kafka retry, DLQ redrive) would
	// un-stamp a complete block.
	var missing []int
	if len(stumps) > 0 {
		missing = missingStumpIndices(callback.ExpectedSubtreeIndices, stumps)
	}
	if len(newLeaves) == 0 && len(missing) == 0 {
		// A failed mine on this path is still a persistence failure:
		// record store_failed, not the benign short_circuited label.
		// shortCircuit leaves the block un-stamped (clearing an earlier
		// stamp) so the watchdog can re-drive; a failure to clear is
		// returned and fails the message.
		mineFailed, err := b.shortCircuit(ctx, logger, blockHash, height, storedTxIDs)
		if err != nil {
			return nil, buildOutcomeStoreFailed, err
		}
		if mineFailed {
			return nil, buildOutcomeStoreFailed, nil
		}
		return nil, "short_circuited", nil
	}
	if len(newLeaves) > 0 {
		logger.Info(
			"redelivered STUMP set carries leaves the stored BUMP lacks; rebuilding the compound",
			zap.Int("new_leaves", len(newLeaves)),
			zap.Int("stored_leaves", len(storedTxIDs)),
		)
	} else {
		logger.Info(
			"redelivery expects STUMPs that are not retained yet; checking completeness before re-stamping",
			zap.Ints("missing_subtree_indices", missing),
			zap.Int("stored_leaves", len(storedTxIDs)),
		)
	}
	storedLeaves = make(map[string]struct{}, len(storedTxIDs))
	for _, txid := range storedTxIDs {
		storedLeaves[txid] = struct{}{}
	}
	return storedLeaves, "", nil
}

// compoundLeaves lists the level-0 hashes of a built compound BUMP, the same
// set levelZeroTxidsFromBUMP reads back from a stored one.
func compoundLeaves(compound *transaction.MerklePath) []string {
	if len(compound.Path) == 0 {
		return nil
	}
	out := make([]string, 0, len(compound.Path[0]))
	for _, elem := range compound.Path[0] {
		if elem.Hash != nil {
			out = append(out, elem.Hash.String())
		}
	}
	return out
}

// leavesNotIn counts the stored leaves that txids does not cover.
func leavesNotIn(stored map[string]struct{}, txids []string) int {
	have := make(map[string]struct{}, len(txids))
	for _, txid := range txids {
		have[txid] = struct{}{}
	}
	missing := 0
	for txid := range stored {
		if _, ok := have[txid]; !ok {
			missing++
		}
	}
	return missing
}

// leavesBeyondStoredBUMP returns the level-0 hashes present in the block's
// retained STUMPs that the stored BUMP does not cover. Empty means the
// retained set carries nothing new.
func leavesBeyondStoredBUMP(stumps []*models.Stump, storedTxIDs []string) ([]string, error) {
	have := make(map[string]struct{}, len(storedTxIDs))
	for _, txid := range storedTxIDs {
		have[txid] = struct{}{}
	}
	seen := make(map[string]struct{})
	var missing []string
	for _, st := range stumps {
		mp, perr := transaction.NewMerklePathFromBinary(st.StumpData)
		if perr != nil || len(mp.Path) == 0 {
			// Reading an unparseable STUMP as "adds nothing" would let the
			// short-circuit stamp a block it never built from it. Fail the
			// message instead, as the build path does for the same STUMP.
			return nil, fmt.Errorf("stored STUMP for subtree %d does not parse: %w", st.SubtreeIndex, errors.Join(perr, errEmptyMerklePath(mp)))
		}
		for _, leaf := range mp.Path[0] {
			// Subtree 0 offset 0 is the coinbase slot: every STUMP carries
			// the placeholder there while the stored compound carries the
			// real coinbase txid, and BSV Broadcaster never tracks a coinbase. Counting
			// it would turn every identical redelivery into a rebuild.
			if leaf.Hash == nil || (st.SubtreeIndex == 0 && leaf.Offset == 0) {
				continue
			}
			txid := leaf.Hash.String()
			if _, ok := have[txid]; ok {
				continue
			}
			if _, dup := seen[txid]; dup {
				continue
			}
			seen[txid] = struct{}{}
			missing = append(missing, txid)
		}
	}
	return missing, nil
}

// errEmptyMerklePath reports a STUMP that parsed but has no levels.
func errEmptyMerklePath(mp *transaction.MerklePath) error {
	if mp != nil && len(mp.Path) == 0 {
		return errors.New("empty merkle path")
	}
	return nil
}

// deferIncompleteBlock leaves a block un-finalized for the watchdog. It
// retains this delivery's expected-subtree set first, so whichever delivery
// comes next (in any order) is held to it, then takes off any stamp an
// earlier build left. A failed write is returned and callers fail the Kafka
// message: committing it could let the block be finalized while it is still
// owed a STUMP.
func (b *Builder) deferIncompleteBlock(ctx context.Context, logger *zap.Logger, blockHash string, expected []int) error {
	if err := b.store.AddBlockExpectedSubtrees(ctx, blockHash, expected); err != nil {
		return fmt.Errorf("retaining expected subtrees for deferred block: %w", err)
	}
	return b.deferStampedBlock(ctx, logger, blockHash, "an earlier build finalized this block but a later STUMP set is incomplete")
}

// deferStampedBlock hands a block back to the watchdog after an earlier
// build already finalized it. With several merkle-services the first
// service's BLOCK_PROCESSED builds and stamps processed_at; if a later
// service's delivery then proves incomplete (its expected STUMP set is not
// satisfied, or a rebuild would drop leaves), the stamp must come off, or
// ListStaleBlockProcessingStatus never surfaces the block and the txs only
// that service tracked stay SEEN_* forever. The watchdog's /reprocess fans
// out to every merkle-service, so the re-drive carries every variant.
//
// The paths that mine rows do not come through here: they take the stamp off
// themselves before the mine, and withhold it if the mine or publish fails.
//
// A store failure is returned, and callers fail the Kafka message on it:
// committing the message with the old stamp still set would leave the block
// known-incomplete and invisible to the watchdog, the exact gap this helper
// closes. A missing row is a no-op (nothing is stamped).
//
// reason completes the log line: why the stamp is coming off.
func (b *Builder) deferStampedBlock(ctx context.Context, logger *zap.Logger, blockHash, reason string) error {
	row, err := b.store.GetBlockProcessingStatus(ctx, blockHash)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil
		}
		return fmt.Errorf("reading block_processing for deferral: %w", err)
	}
	if row.ProcessedAt == nil {
		return nil
	}
	if err := b.store.ClearBlockProcessed(ctx, blockHash); err != nil {
		return fmt.Errorf("clearing processed_at on deferred block: %w", err)
	}
	logger.Warn("cleared processed_at; the watchdog will re-drive this block via /reprocess", zap.String("reason", reason))
	return nil
}

// resolveStumps decides which STUMP set handleMessage builds from and whether
// the grace window has to be waited at all. Extracted from handleMessage to
// keep its nesting under the lint bar (same motivation as tryShortCircuit).
//
// Completeness-first ordering: STUMPs are read BEFORE the grace window.
// merkle-service (PR #162) tells us exactly which subtree indices produced a
// STUMP for this block, and the grace window exists only to ride out STUMP
// callbacks whose first HTTP attempt got a 5xx and are retrying
// asynchronously (merkle's stumpGate only waits for the first attempt before
// releasing BLOCK_PROCESSED). So:
//
//   - Expected set present and fully satisfied → nothing can still be in
//     flight that we need; skip the window and build now
//     (disposition finalized_complete_no_grace).
//   - Expected set absent AND zero STUMPs stored → merkle ≥ v0.4.5 omits the
//     field exactly when the block has no tracked txs, so "expect zero, have
//     zero" is complete; finalize immediately (disposition no_stumps,
//     done=true).
//   - Anything else (expected set unsatisfied, or absent with STUMPs present
//     — pre-#162 merkle, unverifiable) → wait the grace window, re-read, and
//     re-run the completeness gate (disposition grace_waited on success).
//
// The returned disposition is always a valid outcome label for
// BumpBuilderBuildDuration: on err it is the failure label to stamp; with
// done=true it is the terminal benign/failure label and handleMessage must
// return nil; otherwise it is the benign label the successful build lands
// under. BumpBuilderStumpCount is observed exactly once per message, on the
// STUMP set that reaches the decision.
//
// rebuild is set when a compound BUMP already exists and the redelivery adds
// leaves. The expected set then names subtree indices, not which
// merkle-service's variant satisfies them: an index can be covered by the
// earlier service's STUMP while the later service's own variant for it is
// still retrying. So a rebuild always waits the grace window before reading
// the set it builds from, even when the index set already looks complete.
func (b *Builder) resolveStumps(ctx context.Context, logger *zap.Logger, callback *models.CallbackMessage, rebuild bool) (stumps []*models.Stump, disposition string, done bool, err error) {
	blockHash := callback.BlockHash
	expected := callback.ExpectedSubtreeIndices

	stumps, err = b.store.GetStumpsByBlockHash(ctx, blockHash)
	if err != nil {
		return nil, buildOutcomeStoreFailed, false, fmt.Errorf("getting STUMPs for block: %w", err)
	}

	switch {
	case rebuild:
		// Fall through to the grace window below.
	case len(expected) > 0 && len(missingStumpIndices(expected, stumps)) == 0:
		// Complete: every subtree index merkle told us to expect already has
		// a stored STUMP — there is nothing left to wait for.
		logger.Info(
			"expected STUMP set complete — skipping grace window",
			zap.Int("expected_stumps", len(expected)),
			zap.Int("received_stumps", len(stumps)),
		)
		metrics.BumpBuilderStumpCount.Observe(float64(len(stumps)))
		return stumps, "finalized_complete_no_grace", false, nil

	case len(expected) == 0 && len(stumps) == 0:
		// Absent + zero: complete by the absent-means-expect-zero contract —
		// finalize now instead of burning the grace window first.
		metrics.BumpBuilderStumpCount.Observe(0)
		b.finalizeEmptyBlock(ctx, logger, blockHash)
		return nil, "no_stumps", true, nil
	}

	// Incomplete (expected set not yet satisfied) or absent-with-STUMPs (no
	// set to verify against): completeness cannot be established from the
	// first read, so the grace window is still the only defense against late
	// STUMP retries.
	if len(expected) == 0 && !rebuild {
		logger.Warn(
			"BLOCK_PROCESSED lacks expected-STUMP set but STUMPs exist — cannot verify completeness; waiting grace window",
			zap.Int("received_stumps", len(stumps)),
		)
	}
	if grace := time.Duration(b.cfg.BumpBuilder.GraceWindowMs) * time.Millisecond; grace > 0 {
		metrics.BumpBuilderGraceWaitTotal.Inc()
		logger.Debug("waiting grace window", zap.Duration("duration", grace))
		select {
		case <-ctx.Done():
			return nil, "context_canceled", false, ctx.Err()
		case <-time.After(grace):
		}
		// Re-read: catching late arrivals is the whole point of the wait.
		stumps, err = b.store.GetStumpsByBlockHash(ctx, blockHash)
		if err != nil {
			return nil, buildOutcomeStoreFailed, false, fmt.Errorf("getting STUMPs for block: %w", err)
		}
	}

	metrics.BumpBuilderStumpCount.Observe(float64(len(stumps)))

	// Completeness gate. If expected STUMPs are still missing once the grace
	// window has elapsed, leave the block un-finalized: do NOT stamp
	// processed_at, so ListStaleBlockProcessingStatus surfaces it and the
	// watchdog re-drives it via /reprocess (which re-emits the missing STUMPs
	// and BLOCK_PROCESSED). Returning done — not an error — because a Kafka
	// requeue would just replay against the same gap; only /reprocess can fill
	// it, and the durable processed_at IS NULL is the recovery signal.
	if missing := missingStumpIndices(expected, stumps); len(missing) > 0 {
		metrics.BumpBuilderIncompleteStumpsTotal.Inc()
		logger.Error(
			"BLOCK_PROCESSED is missing expected STUMPs — deferring finalization so the watchdog can recover via /reprocess",
			zap.Ints("missing_subtree_indices", missing),
			zap.Int("expected_stumps", len(expected)),
			zap.Int("received_stumps", len(stumps)),
		)
		if derr := b.deferIncompleteBlock(ctx, logger, blockHash, expected); derr != nil {
			return nil, buildOutcomeStoreFailed, false, derr
		}
		return nil, "deferred_incomplete", true, nil
	}

	// Zero STUMPs after the wait — only reachable with an absent expected set
	// (a non-empty set with zero STUMPs is caught by the gate above): the
	// pre-#162 no-tracked-tx block. Same empty-block finalize.
	if len(stumps) == 0 {
		b.finalizeEmptyBlock(ctx, logger, blockHash)
		return nil, "no_stumps", true, nil
	}

	return stumps, "grace_waited", false, nil
}

// finalizeEmptyBlock finalizes a BLOCK_PROCESSED whose block has no stored
// STUMPs and no unsatisfied expected set — a block with no tracked txs.
//
// Warn — not Info — because the legitimate case (block contains no tracked
// txs) is indistinguishable from the silent-drop case (STUMP callbacks were
// dedup'd / DLQ'd / lost upstream). Operators need to see this rate in logs;
// a sustained stream while watched txs are in flight is the signal that
// merkle-service callbacks aren't landing.
//
// The block IS finalized — stamp processed_at so the watchdog doesn't keep
// re-driving a complete block. blockHeight is unknown on this path (no
// compound built); pass 0, which the upsert leaves the chaintracks-supplied
// height intact on conflict.
func (b *Builder) finalizeEmptyBlock(ctx context.Context, logger *zap.Logger, blockHash string) {
	metrics.BumpBuilderEmptyStumpBlocksTotal.Inc()
	logger.Warn("BLOCK_PROCESSED arrived with zero STUMPs for this block — either no tracked txs in this block, or upstream STUMP callbacks were dropped (check merkle-service callback delivery)")
	b.markBlockProcessed(ctx, logger, blockHash, 0)
}

// fetchBlockDataFromDatahub is the datahub fallback for block inputs: used when
// a BLOCK_PROCESSED callback carries no usable enrichment (older merkle-service,
// or fields that failed callbackBlockData's consistency checks). It pulls the
// live URL list from the shared teranode.Client — so p2p-discovered URLs are
// included alongside statically configured ones — falling back to the full set
// when every endpoint is currently sidelined by the circuit breaker (better to
// retry a sidelined URL than fail with zero attempts).
//
// minSubtrees = max(stump.SubtreeIndex)+1 builds a response validator that
// rejects any datahub claiming fewer subtrees than the STUMPs we already hold —
// without it, a pruned/lying peer's "200 OK" with a truncated subtree list
// poisons every retry until the message DLQs.
func (b *Builder) fetchBlockDataFromDatahub(ctx context.Context, blockHash string, minSubtrees int, logger *zap.Logger) ([]chainhash.Hash, []byte, *chainhash.Hash, error) {
	endpoints := b.teranode.GetHealthyEndpoints()
	if len(endpoints) == 0 {
		endpoints = b.teranode.GetEndpoints()
	}
	validator := bump.SubtreeCountValidator(minSubtrees)
	if b.chainHeader != nil {
		validator = combineValidators(validator, b.chainHeaderRootValidator(ctx, blockHash, logger))
	}

	logger.Debug(
		"callback missing enrichment fields; fetching block data from datahub",
		zap.Strings("datahub_urls", endpoints),
		zap.Int("min_subtrees", minSubtrees),
	)
	fetchStart := time.Now()
	subtreeHashes, coinbaseBUMP, headerMerkleRoot, err := bump.FetchBlockDataForBUMPWithOptions(ctx, endpoints, blockHash, b.cfg.BumpBuilder.DataHubMaxBlockBytes, validator, logger)
	metrics.BumpBuilderDatahubFetchDuration.Observe(time.Since(fetchStart).Seconds())
	if err != nil {
		return nil, nil, nil, err
	}
	logger.Debug(
		"datahub fetch succeeded",
		zap.Int("subtree_count", len(subtreeHashes)),
		zap.Bool("has_coinbase_bump", coinbaseBUMP != nil),
		zap.Bool("has_header_merkle_root", headerMerkleRoot != nil),
	)
	return subtreeHashes, coinbaseBUMP, headerMerkleRoot, nil
}

// callbackBlockData extracts the datahub-independent block inputs from a
// BLOCK_PROCESSED callback enriched by merkle-service (issue #195). It returns
// ok=false — signalling the caller to fall back to the datahub fetch — when the
// enrichment is absent or fails a consistency check. It never returns an error:
// a missing or malformed enrichment must degrade to the existing datahub path,
// not fail the block.
//
// merkleRoot and subtreeHashes arrive as display-order hex (same convention as
// blockHash) and are decoded with chainhash.NewHashFromHex, which reverses
// display->internal order to match the chainhash.Hash values the datahub binary
// parser produces (it uses chainhash.NewHash on raw, already-internal bytes).
// coinbaseBump is the hex of the raw BRC-74 bytes and is used as-is — the same
// []byte BuildCompoundBUMP / NewMerklePathFromBinary expect.
//
// All three of merkleRoot, subtreeHashes and coinbaseBump are required:
// merkleRoot to validate the assembled compound against, subtreeHashes to seed
// the block-level tree, and coinbaseBump to correct subtreeHashes[0] (the
// canonical subtree-0 root is computed against the coinbase placeholder, so
// without the coinbase path the assembled root never matches the header root).
//
// minSubtrees is max(stump.SubtreeIndex)+1: a callback whose subtree list can't
// index every STUMP we already hold is provably inconsistent, so we reject it
// and let the datahub path (with its own validators) try instead.
func callbackBlockData(callback *models.CallbackMessage, minSubtrees int, logger *zap.Logger) (subtreeHashes []chainhash.Hash, coinbaseBUMP []byte, headerMerkleRoot *chainhash.Hash, ok bool) {
	if callback.MerkleRoot == "" || len(callback.SubtreeHashes) == 0 || len(callback.CoinbaseBUMP) == 0 {
		return nil, nil, nil, false
	}

	if callback.SubtreeCount != 0 && callback.SubtreeCount != len(callback.SubtreeHashes) {
		logger.Warn(
			"callback subtreeCount disagrees with subtreeHashes length; falling back to datahub",
			zap.Int("subtree_count", callback.SubtreeCount),
			zap.Int("subtree_hashes", len(callback.SubtreeHashes)),
		)
		return nil, nil, nil, false
	}

	if len(callback.SubtreeHashes) < minSubtrees {
		logger.Warn(
			"callback subtreeHashes can't index every held STUMP; falling back to datahub",
			zap.Int("subtree_hashes", len(callback.SubtreeHashes)),
			zap.Int("min_subtrees", minSubtrees),
		)
		return nil, nil, nil, false
	}

	root, err := chainhash.NewHashFromHex(callback.MerkleRoot)
	if err != nil {
		logger.Warn("callback merkleRoot is not valid hex; falling back to datahub", zap.Error(err))
		return nil, nil, nil, false
	}

	hashes := make([]chainhash.Hash, len(callback.SubtreeHashes))
	for i, h := range callback.SubtreeHashes {
		sh, hErr := chainhash.NewHashFromHex(h)
		if hErr != nil {
			logger.Warn(
				"callback subtreeHash is not valid hex; falling back to datahub",
				zap.Int("index", i), zap.Error(hErr),
			)
			return nil, nil, nil, false
		}
		hashes[i] = *sh
	}

	return hashes, []byte(callback.CoinbaseBUMP), root, true
}

// Redelivery path: a BLOCK_PROCESSED for a block whose compound BUMP is
// already stored (another merkle-service's copy, a watchdog /reprocess, a
// DLQ redrive). handleRedelivery decides between shortCircuit (nothing new)
// and a rebuild (the retained STUMPs add leaves). shortCircuit's
// SetMinedByTxIDs is idempotent, so repeated calls are safe; its value is
// letting a tx registered after the original build still get marked MINED,
// and re-stamping processed_at on a block whose first stamp never landed.
// loadStoredBUMP reads and parses the block's stored compound BUMP. ok is
// false when there is none, or when the stored bytes are empty or do not
// parse (a corrupt BUMP is rebuilt rather than pinning the block); the caller
// then takes the full build path. Any other read failure is returned: an
// unanswered read is not proof of absence, and treating it as such would
// rebuild from whatever STUMPs are still retained and overwrite a complete
// BUMP without the no-drop check.
func (b *Builder) loadStoredBUMP(ctx context.Context, logger *zap.Logger, blockHash string) (height uint64, txids []string, ok bool, err error) {
	existingHeight, bumpBytes, getErr := b.store.GetBUMP(ctx, blockHash)
	if errors.Is(getErr, store.ErrNotFound) {
		return 0, nil, false, nil
	}
	if getErr != nil {
		return 0, nil, false, fmt.Errorf("reading stored BUMP: %w", getErr)
	}
	if len(bumpBytes) == 0 {
		logger.Warn("stored BUMP is empty on redelivery — rebuilding")
		return 0, nil, false, nil
	}
	txids, parseErr := levelZeroTxidsFromBUMP(bumpBytes)
	if parseErr != nil {
		// Stored BUMP failed to decode — fall through to the normal rebuild
		// path so an upstream corruption doesn't pin a block in a broken
		// state forever.
		logger.Warn("stored BUMP failed to parse on redelivery — rebuilding", zap.Error(parseErr))
		return 0, nil, false, nil
	}
	return existingHeight, txids, true, nil
}

// shortCircuit re-mines the stored BUMP's level-0 set and re-stamps
// processed_at. It reports whether the mine failed to land in full.
func (b *Builder) shortCircuit(ctx context.Context, logger *zap.Logger, blockHash string, existingHeight uint64, txids []string) (mineFailed bool, err error) {
	metrics.BumpBuilderShortCircuitTotal.Inc()
	logger.Info(
		"BUMP already built — skipping datahub fetch on redelivery",
		zap.Int("level0_count", len(txids)),
		logfields.BlockHeight(existingHeight),
	)
	// The guard runs on the redelivery path too: a replayed BLOCK_PROCESSED
	// (DLQ redrive, watchdog /reprocess) for a block that lost its height
	// must not re-anchor txs from its stored BUMP (issue #279). The denied
	// block is finalized + orphan-marked exactly like the fresh-build path.
	if b.anchorDecision(ctx, logger, blockHash, existingHeight) == anchorDeny {
		b.handleAnchorDenied(ctx, logger, blockHash, existingHeight, "short_circuit")
		return false, nil
	}
	// Rows already MINED against a stamped block are not republished: the
	// stamp proves their events went out. That holds only if the stamp is off
	// while rows are being mined — the stored BUMP can cover a tx submitted
	// after the build, as a sibling leaf — so it comes off first and goes
	// back on below. A failure to take it off fails the message.
	minedComplete := true
	if len(txids) > 0 {
		finalized, err := b.takeStamp(ctx, blockHash)
		if err != nil {
			return true, err
		}
		minedComplete = b.markMinedAndPublish(ctx, logger, blockHash, existingHeight, txids, finalized)
	}
	// Stamp processed_at on the redelivery too. The typical short-circuit
	// trigger IS the watchdog re-firing BLOCK_PROCESSED for a block whose BUMP
	// was built but whose processed_at never got stamped (e.g. a crash between
	// InsertBUMP and the stamp, or a soft stamp failure on the original build).
	// Without re-stamping here that block would loop in the watchdog forever,
	// since the stale query keys on processed_at IS NULL and a built block can
	// never be re-detected as incomplete.
	//
	// A partial mine or a failed publish withholds the stamp for the same
	// reason the build path does: this IS the recovery path, so retiring the
	// block from the stale scan while some of its txids are still SEEN_*, or
	// their MINED events unsent, would strand them.
	if minedComplete {
		b.markBlockProcessed(ctx, logger, blockHash, existingHeight)
	} else {
		logger.Warn(
			"SetMinedByTxIDs or the MINED publish did not complete; leaving the block un-stamped so the watchdog can re-drive it",
			logfields.BlockHash(blockHash),
			logfields.BlockHeight(existingHeight),
			zap.Int("requested", len(txids)),
		)
	}
	// STUMP rows are left for the janitor (bump_builder.stump_retention_minutes):
	// a later merkle-service's BLOCK_PROCESSED compares its STUMPs against
	// the stored BUMP, and that needs the full retained set.
	return !minedComplete, nil
}

// markBlockProcessed stamps processed_at on the block-processing row — the
// signal that BSV Broadcaster considers the block fully finalized (all expected STUMPs
// present, BUMP built and validated, or a legitimate no-tracked-tx block). It
// is the single chokepoint that moved out of the HTTP handler so that a block
// stays recoverable (processed_at NULL) until finalization genuinely completes.
//
// Failure is soft by design: leaving processed_at NULL keeps the block in the
// watchdog's stale scan, which re-drives it via /reprocess and re-stamps on the
// short-circuit path — so a transient store error self-heals rather than
// wedging the block. blockHeight may be 0 on the no-STUMP finalize path; the
// MarkBlockProcessed upsert preserves any chaintracks-supplied height on
// conflict and only writes processed_at.
func (b *Builder) markBlockProcessed(ctx context.Context, logger *zap.Logger, blockHash string, blockHeight uint64) {
	err := b.store.MarkBlockProcessed(ctx, blockHash, blockHeight, time.Now())
	if err != nil {
		// Include the block identity: a sustained stream of these is the signal
		// that finalized blocks are looping through the watchdog (processed_at
		// never lands), which an aggregator can only group by block hash.
		logger.Warn(
			"failed to record block_processed status; block will re-drive via watchdog until the stamp lands",
			logfields.BlockHash(blockHash),
			logfields.BlockHeight(blockHeight),
			zap.Error(err),
		)
		return
	}
	// A stamped block owes nothing, so drop the retained expected set (see
	// widenExpectedSubtrees). Soft: a leftover set only costs a later
	// redelivery a deferral round-trip through the watchdog.
	if err := b.store.ClearBlockExpectedSubtrees(ctx, blockHash); err != nil {
		logger.Warn("failed to clear retained expected subtrees", logfields.BlockHash(blockHash), zap.Error(err))
	}
}

// widenExpectedSubtrees merges the block's retained expected-subtree set
// (written by an earlier delivery that deferred the block) into the
// callback's own, ascending and deduplicated. A read failure is returned:
// judging completeness against a set that may be missing entries could
// finalize an incomplete block.
func (b *Builder) widenExpectedSubtrees(ctx context.Context, callback *models.CallbackMessage) error {
	retained, err := b.store.GetBlockExpectedSubtrees(ctx, callback.BlockHash)
	if err != nil {
		return fmt.Errorf("reading retained expected subtrees: %w", err)
	}
	if len(retained) == 0 {
		return nil
	}
	merged := append(slices.Clone(callback.ExpectedSubtreeIndices), retained...)
	slices.Sort(merged)
	callback.ExpectedSubtreeIndices = slices.Compact(merged)
	return nil
}

// missingStumpIndices returns the subtree indices merkle-service expected to
// produce a STUMP for this block (callback.ExpectedSubtreeIndices) that are NOT
// present among the STUMPs BSV Broadcaster actually stored, preserving the ascending
// order merkle promises. An empty expected set — pre-#162 merkle, or a block
// with no tracked txs — yields no missing indices, so the caller finalizes
// normally. Comparison is by set membership, never count: a duplicate or extra
// STUMP must never be able to mask a genuinely missing one.
func missingStumpIndices(expected []int, stumps []*models.Stump) []int {
	if len(expected) == 0 {
		return nil
	}
	received := make(map[int]struct{}, len(stumps))
	for _, s := range stumps {
		received[s.SubtreeIndex] = struct{}{}
	}
	var missing []int
	for _, idx := range expected {
		if _, ok := received[idx]; !ok {
			missing = append(missing, idx)
		}
	}
	return missing
}

// levelZeroTxidsFromBUMP parses a stored compound BUMP and returns every
// level-0 hash as a lowercase hex string. Used by the short-circuit path
// to recover the candidate txid list without re-running BuildCompoundBUMP.
func levelZeroTxidsFromBUMP(bumpData []byte) ([]string, error) {
	mp, err := transaction.NewMerklePathFromBinary(bumpData)
	if err != nil {
		return nil, fmt.Errorf("parsing stored BUMP: %w", err)
	}
	if len(mp.Path) == 0 {
		return nil, nil
	}
	out := make([]string, 0, len(mp.Path[0]))
	for _, elem := range mp.Path[0] {
		if elem.Hash == nil {
			continue
		}
		out = append(out, elem.Hash.String())
	}
	return out, nil
}

// --- Debug helpers ---
//
// These emit at Debug level only (enabled via log_level=debug). They dump the
// raw inputs and intermediate artifacts of BUMP construction so a human can
// replay the math offline and compare against expected values.

// logStumpInputs logs each stored STUMP: its subtree index, the raw BRC-74
// bytes, and the level-0 hashes (candidate txids in that subtree).
func logStumpInputs(logger *zap.Logger, stumps []*models.Stump) {
	if !logger.Core().Enabled(zap.DebugLevel) {
		return
	}
	for _, s := range stumps {
		leaves := bump.ExtractLevel0Hashes(s.StumpData)
		leafHex := make([]string, len(leaves))
		for i, h := range leaves {
			leafHex[i] = h.String()
		}
		logger.Debug(
			"stump input",
			zap.Int("subtree_index", s.SubtreeIndex),
			zap.Int("stump_bytes", len(s.StumpData)),
			zap.String("stump_hex", hex.EncodeToString(s.StumpData)),
			zap.Int("level0_count", len(leaves)),
			zap.Strings("level0_hashes", leafHex),
		)
	}
}

// logBlockInputs dumps the datahub-provided subtree hashes and coinbase BUMP
// that feed into compound construction.
func logBlockInputs(logger *zap.Logger, subtreeHashes []chainhash.Hash, coinbaseBUMP []byte) {
	if !logger.Core().Enabled(zap.DebugLevel) {
		return
	}
	subtreeHex := make([]string, len(subtreeHashes))
	for i, h := range subtreeHashes {
		subtreeHex[i] = h.String()
	}
	logger.Debug(
		"block inputs",
		zap.Int("subtree_count", len(subtreeHashes)),
		zap.Strings("subtree_hashes", subtreeHex),
	)
	if len(coinbaseBUMP) > 0 {
		cbPath, err := transaction.NewMerklePathFromBinary(coinbaseBUMP)
		var cbTxID string
		if err == nil && len(cbPath.Path) > 0 {
			for _, e := range cbPath.Path[0] {
				if e.Offset == 0 && e.Hash != nil {
					cbTxID = e.Hash.String()
					break
				}
			}
		}
		logger.Debug(
			"coinbase bump",
			zap.Int("bytes", len(coinbaseBUMP)),
			zap.String("hex", hex.EncodeToString(coinbaseBUMP)),
			zap.String("coinbase_txid", cbTxID),
		)
	}
}

// logPerStumpAssembly expands each STUMP into its full-block merkle path in
// isolation and logs the per-level path elements. The compound BUMP is the
// deduped union of these — a wrong element here is a wrong element there.
func logPerStumpAssembly(logger *zap.Logger, stumps []*models.Stump, subtreeHashes []chainhash.Hash, coinbaseBUMP []byte) {
	if !logger.Core().Enabled(zap.DebugLevel) {
		return
	}
	for _, s := range stumps {
		full, _, err := bump.AssembleBUMP(s.StumpData, s.SubtreeIndex, subtreeHashes, coinbaseBUMP)
		if err != nil {
			logger.Debug(
				"per-stump assembly failed",
				zap.Int("subtree_index", s.SubtreeIndex),
				zap.Error(err),
			)
			continue
		}
		logger.Debug(
			"per-stump assembly",
			zap.Int("subtree_index", s.SubtreeIndex),
			zap.Uint32("block_height", full.BlockHeight),
			zap.Int("levels", len(full.Path)),
			zap.String("full_bump_hex", hex.EncodeToString(full.Bytes())),
		)
		for level, elems := range full.Path {
			logger.Debug(
				"per-stump level",
				zap.Int("subtree_index", s.SubtreeIndex),
				zap.Int("level", level),
				zap.String("elements", formatPathElements(elems)),
			)
		}
	}
}

// logCompoundBUMP dumps the final merged BUMP: raw bytes, per-level structure,
// and all tracked txids.
func logCompoundBUMP(logger *zap.Logger, compound *transaction.MerklePath, bumpBytes []byte, txids []string) {
	if !logger.Core().Enabled(zap.DebugLevel) {
		return
	}
	logger.Debug(
		"compound bump",
		zap.Uint32("block_height", compound.BlockHeight),
		zap.Int("levels", len(compound.Path)),
		zap.Int("bytes", len(bumpBytes)),
		zap.String("hex", hex.EncodeToString(bumpBytes)),
		logfields.TxIDCount(len(txids)),
		logfields.TxIDs(txids),
	)
	for level, elems := range compound.Path {
		logger.Debug(
			"compound bump level",
			zap.Int("level", level),
			zap.Int("element_count", len(elems)),
			zap.String("elements", formatPathElements(elems)),
		)
	}
}

// dumpBUMPFailureInputs emits an ERROR-level event with every input needed to
// replay a failed compound BUMP build offline: raw STUMP bytes (hex) per subtree,
// subtree hashes, coinbase BUMP, block-header merkle root, the final compound
// BUMP bytes, and per-level offsets of the compound. Always emits regardless of
// configured log level — this fires only when validation fails, so it doesn't
// contribute to normal-path noise.
func dumpBUMPFailureInputs(
	logger *zap.Logger,
	stumps []*models.Stump,
	subtreeHashes []chainhash.Hash,
	coinbaseBUMP []byte,
	headerMerkleRoot *chainhash.Hash,
	compound *transaction.MerklePath,
	compoundBytes []byte,
	txids []string,
	validationErr error,
) {
	stumpDumps := make([]string, len(stumps))
	for i, s := range stumps {
		stumpDumps[i] = fmt.Sprintf("subtree=%d bytes=%d hex=%s",
			s.SubtreeIndex, len(s.StumpData), hex.EncodeToString(s.StumpData))
	}
	subtreeHex := make([]string, len(subtreeHashes))
	for i, h := range subtreeHashes {
		subtreeHex[i] = h.String()
	}
	levelDumps := make([]string, 0, len(compound.Path))
	for level, elems := range compound.Path {
		levelDumps = append(levelDumps,
			fmt.Sprintf("level=%d count=%d elems=[%s]", level, len(elems), formatPathElements(elems)))
	}

	var headerRootHex string
	if headerMerkleRoot != nil {
		headerRootHex = headerMerkleRoot.String()
	}

	logger.Error(
		"compound BUMP validation failed — refusing to persist",
		zap.Error(validationErr),
		zap.String("header_merkle_root", headerRootHex),
		zap.Int("stump_count", len(stumps)),
		zap.Strings("stumps", stumpDumps),
		zap.Int("subtree_count", len(subtreeHashes)),
		zap.Strings("subtree_hashes", subtreeHex),
		zap.Int("coinbase_bump_bytes", len(coinbaseBUMP)),
		zap.String("coinbase_bump_hex", hex.EncodeToString(coinbaseBUMP)),
		zap.Int("compound_bytes", len(compoundBytes)),
		zap.String("compound_hex", hex.EncodeToString(compoundBytes)),
		zap.Int("compound_levels", len(compound.Path)),
		zap.Strings("compound_by_level", levelDumps),
		logfields.TxIDCount(len(txids)),
		logfields.TxIDs(txids),
	)
}

// formatPathElements renders a slice of PathElements as a human-readable string
// "offset=42 hash=abc… txid=true duplicate=false; offset=43 …".
func formatPathElements(elems []*transaction.PathElement) string {
	if len(elems) == 0 {
		return ""
	}
	parts := make([]string, 0, len(elems))
	for _, e := range elems {
		var hashStr string
		if e.Hash != nil {
			hashStr = e.Hash.String()
		}
		txid := false
		if e.Txid != nil {
			txid = *e.Txid
		}
		dup := false
		if e.Duplicate != nil {
			dup = *e.Duplicate
		}
		parts = append(parts, fmt.Sprintf("offset=%d hash=%s txid=%v duplicate=%v", e.Offset, hashStr, txid, dup))
	}
	return strings.Join(parts, "; ")
}
