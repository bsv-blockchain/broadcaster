package mongodb

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/bsv-blockchain/broadcaster/metrics"
	"github.com/bsv-blockchain/broadcaster/models"
	"github.com/bsv-blockchain/broadcaster/store"
)

// blockRewritePasses bounds SetStatusByBlockHash's drain. Each pass retires
// every row it finds, so a second pass exists only to prove none arrived
// behind the keyset cursor; needing more than a couple means a miner is still
// writing into the block being retired.
const blockRewritePasses = 4

// Outcome labels for metrics.StoreUpdateStatusDuration, matching Pebble.
const (
	outcomeApplied        = "applied"
	outcomeSkippedLattice = "skipped_lattice"
	outcomeNotFound       = "not_found"
	outcomeError          = "error"
)

// Projections. IterateTrackerRows and IterateStatusesByToken are bound by the
// interface to never read raw_tx / merkle_path / orphaned_anchors.
//
// projNoRawTx also shapes the pre-image UpdateStatusReturning hands back. That
// is deliberate, and it is a choice the other backends do not make: Pebble
// and Postgres return the whole row because they read it whole (Postgres's
// returning path is the shared per-row GetStatus fallback). The pre-image
// exists for transition-age metrics, every caller reads Status and Timestamp
// and nothing else, and returning a multi-megabyte raw transaction per row on
// the callback hot path would pay for nothing — so the interface says RawTx
// is not guaranteed there, and this backend is the one that omits it.
var (
	projNoRawTx     = doc(kv(fRawTx, 0))
	projID          = doc(kv(fID, 1))
	projTracker     = doc(kv(fStatus, 1), kv(fBlockHeight, 1))
	projTokenReplay = doc(kv(fStatus, 1), kv(fTimestamp, 1), kv(fBlockHash, 1), kv(fBlockHeight, 1))
	projRetry       = doc(kv(fRawTx, 1), kv(fRetryCount, 1), kv(fNextRetryAt, 1), kv(fRetryReason, 1))
)

// incVersion is the $inc clause every transactions write carries.
// BatchUpdateStatusReturning guards its updates on the version a row was read
// at, so a write that skipped the bump could slip between its read and its
// update unseen (see txDoc.Version).
func incVersion() bson.E { return kv(opInc, doc(kv(fVersion, 1))) }

// --- inserts ---

// GetOrInsertStatus implements store.Store. An insert that loses the race
// to an existing document re-reads and returns the winner's row.
func (s *Store) GetOrInsertStatus(ctx context.Context, status *models.TransactionStatus) (*models.TransactionStatus, bool, error) {
	if status == nil || status.TxID == "" {
		return nil, false, errors.New("mongodb: get or insert status: empty txid")
	}
	now := time.Now()
	if status.Timestamp.IsZero() {
		status.Timestamp = now
	}
	if status.Status == "" {
		status.Status = models.StatusReceived
	}
	status.CreatedAt = now
	d := txDocFromStatus(status)
	d.Version = 1

	octx, cancel := s.opCtx(ctx)
	defer cancel()
	if _, err := s.tx.InsertOne(octx, d); err != nil {
		if !mongo.IsDuplicateKeyError(err) {
			return nil, false, fmt.Errorf("insert tx %s: %w", status.TxID, err)
		}
		existing, err := s.GetStatus(ctx, status.TxID)
		if err != nil {
			return nil, false, err
		}
		if existing == nil {
			return nil, false, fmt.Errorf("insert tx %s: lost the insert race but the row is gone", status.TxID)
		}
		return existing, false, nil
	}
	return status, true, nil
}

// NativeBatchGetOrInsert marks BatchGetOrInsertStatus as a native batch
// write (store.NativeBatchInserter).
func (*Store) NativeBatchGetOrInsert() {}

// BatchGetOrInsertStatus implements store.Store natively: one unordered
// InsertMany per chunk (batch_size rows, 8 MiB of raw transactions), then one
// $in read for the rows that already existed. A batch therefore costs two
// round trips, not one per row, which
// matters because every write waits for a majority acknowledgement.
//
// Chunks run in order, and the first chunk that fails stops the rest, whose
// rows are then not inserted. A nil row or empty txid fails the whole call
// before anything is written.
//
// Rows are prepared exactly as GetOrInsertStatus prepares one (timestamp,
// status and created_at defaults, written back into the caller's struct).
// Duplicate txids within one batch are collapsed first so the result is
// deterministic: the first occurrence carries the insert outcome and every
// later occurrence reports the row as existing (Postgres does the same).
// Existing rows are returned without the blob-backed merkle path and
// orphaned proofs that GetStatus attaches.
//
// On error the results still report what is known: a row the server
// accepted is Inserted, a duplicate whose row was read back carries
// Existing, and a row whose outcome is unknown is the zero value. An
// unordered InsertMany keeps going past a failed row, so inserted rows can
// sit anywhere in the batch. A write-concern error leaves every row of its
// chunk unknown: the primary may hold them, but they are not majority
// committed.
func (s *Store) BatchGetOrInsertStatus(ctx context.Context, statuses []*models.TransactionStatus) ([]store.BatchInsertResult, error) {
	if len(statuses) == 0 {
		return nil, nil
	}
	out := make([]store.BatchInsertResult, len(statuses))
	firstIdx := make(map[string]int, len(statuses))
	uniq := make([]int, 0, len(statuses))
	for i, st := range statuses {
		if st == nil || st.TxID == "" {
			return out, errors.New("mongodb: batch get or insert status: nil row or empty txid")
		}
		if _, dup := firstIdx[st.TxID]; dup {
			continue
		}
		firstIdx[st.TxID] = i
		uniq = append(uniq, i)
	}

	now := time.Now()
	var existingIDs []string
	var err error
	for _, chunk := range insertChunks(statuses, uniq, s.batchSize) {
		var dups []string
		dups, err = s.insertChunk(ctx, statuses, chunk, now, out)
		existingIDs = append(existingIDs, dups...)
		if err != nil {
			break
		}
	}
	if readErr := s.fillExisting(ctx, firstIdx, existingIDs, out); err == nil {
		err = readErr
	}

	for i, st := range statuses {
		if firstIdx[st.TxID] == i {
			continue
		}
		first := out[firstIdx[st.TxID]]
		switch {
		case first.Inserted:
			out[i] = store.BatchInsertResult{Existing: statuses[firstIdx[st.TxID]]}
		case first.Existing != nil:
			out[i] = store.BatchInsertResult{Existing: first.Existing}
		}
	}
	return out, err
}

// maxInsertChunkBytes caps the raw transaction bytes in one InsertMany, so a
// chunk is a single server message. The driver splits a larger InsertMany
// into ~48 MB messages sent one after another, and if a later one fails it
// returns only that failure, dropping what the earlier, committed messages
// reported: their rows would read as unknown and lose RECEIVED.
const maxInsertChunkBytes = 8 << 20

// insertChunks groups the rows at idx into InsertMany chunks of at most n
// rows and maxInsertChunkBytes of raw transactions; a single larger row is a
// chunk of its own.
func insertChunks(statuses []*models.TransactionStatus, idx []int, n int) [][]int {
	if n <= 0 {
		n = defaultBatchSize
	}
	var out [][]int
	start, size := 0, 0
	for k, i := range idx {
		rowSize := len(statuses[i].RawTx)
		if k > start && (k-start >= n || size+rowSize > maxInsertChunkBytes) {
			out = append(out, idx[start:k])
			start, size = k, 0
		}
		size += rowSize
	}
	if start < len(idx) {
		out = append(out, idx[start:])
	}
	return out
}

// duplicateKeyCode is the server's E11000 duplicate-key error: the row
// already exists.
const duplicateKeyCode = 11000

// insertChunk inserts the rows at idx in one unordered InsertMany, marks the
// ones the server accepted in out, and returns the txids that hit the unique
// index (rows that already exist). Any other failure is returned, with the
// rows it touched left unknown.
func (s *Store) insertChunk(ctx context.Context, statuses []*models.TransactionStatus, idx []int, now time.Time, out []store.BatchInsertResult) ([]string, error) {
	docs := make([]any, len(idx))
	for k, i := range idx {
		st := statuses[i]
		if st.Timestamp.IsZero() {
			st.Timestamp = now
		}
		if st.Status == "" {
			st.Status = models.StatusReceived
		}
		st.CreatedAt = now
		d := txDocFromStatus(st)
		d.Version = 1
		docs[k] = d
	}

	// query_timeout_ms, not op_timeout_ms: a chunk carries up to
	// maxInsertChunkBytes and waits for a cross-region majority.
	octx, cancel := s.queryCtx(ctx)
	defer cancel()
	_, err := s.tx.InsertMany(octx, docs, options.InsertMany().SetOrdered(false))
	if err == nil {
		for _, i := range idx {
			out[i] = store.BatchInsertResult{Inserted: true}
		}
		return nil, nil
	}

	var bwe mongo.BulkWriteException
	if !errors.As(err, &bwe) || bwe.WriteConcernError != nil {
		// Transport error, timeout or write-concern failure: no row's outcome
		// is known.
		return nil, fmt.Errorf("insert %d txs: %w", len(idx), err)
	}
	failed := make(map[int]bool, len(bwe.WriteErrors))
	var dups []string
	var firstErr error
	for _, we := range bwe.WriteErrors {
		failed[we.Index] = true
		if we.Code == duplicateKeyCode {
			dups = append(dups, statuses[idx[we.Index]].TxID)
			continue
		}
		if firstErr == nil {
			firstErr = fmt.Errorf("insert tx %s: %w", statuses[idx[we.Index]].TxID, we)
		}
	}
	for k, i := range idx {
		if !failed[k] {
			out[i] = store.BatchInsertResult{Inserted: true}
		}
	}
	return dups, firstErr
}

// fillExisting reads the rows that already existed and sets them as each
// first occurrence's Existing. A row that is gone again (deleted between the
// insert and the read) stays unknown and is reported as an error.
func (s *Store) fillExisting(ctx context.Context, firstIdx map[string]int, txids []string, out []store.BatchInsertResult) error {
	for _, chunk := range chunks(txids, inChunk) {
		octx, cancel := s.opCtx(ctx)
		cur, err := s.tx.Find(octx, doc(kv(fID, doc(kv(opIn, chunk)))))
		if err != nil {
			cancel()
			return fmt.Errorf("read existing txs: %w", err)
		}
		var docs []txDoc
		err = cur.All(octx, &docs)
		cancel()
		if err != nil {
			return fmt.Errorf("read existing txs: %w", err)
		}
		for _, d := range docs {
			out[firstIdx[d.TxID]] = store.BatchInsertResult{Existing: d.toStatus()}
		}
	}
	for _, txid := range txids {
		if out[firstIdx[txid]].Existing == nil {
			return fmt.Errorf("insert tx %s: lost the insert race but the row is gone", txid)
		}
	}
	return nil
}

// --- partial updates ---

// statusUpdate builds the UpdateStatus write: only non-zero fields are set,
// timestamp defaults to now, and the version is bumped. Times are truncated
// to ms and written back into st so the caller holds what was stored.
func statusUpdate(st *models.TransactionStatus, now time.Time) bson.D {
	if st.Timestamp.IsZero() {
		st.Timestamp = now
	}
	st.Timestamp = msTrunc(st.Timestamp)
	st.MerkleRegisteredAt = msTrunc(st.MerkleRegisteredAt)

	set := doc(kv(fTimestamp, st.Timestamp))
	if st.Status != "" {
		set = append(set, kv(fStatus, string(st.Status)))
	}
	if st.StatusCode != 0 {
		set = append(set, kv(fStatusCode, st.StatusCode))
	}
	if st.BlockHash != "" {
		set = append(set, kv(fBlockHash, st.BlockHash))
	}
	if st.BlockHeight > 0 {
		set = append(set, kv(fBlockHeight, heightToInt64(st.BlockHeight)))
	}
	if st.ExtraInfo != "" {
		set = append(set, kv(fExtraInfo, st.ExtraInfo))
	}
	if len(st.MerklePath) > 0 {
		set = append(set, kv(fMerklePath, []byte(st.MerklePath)))
	}
	if len(st.CompetingTxs) > 0 {
		set = append(set, kv(fCompetingTxs, st.CompetingTxs))
	}
	if !st.MerkleRegisteredAt.IsZero() {
		set = append(set, kv(fMerkleRegisteredAt, st.MerkleRegisteredAt))
	}
	update := doc(kv(opSet, set), incVersion())
	if st.Status != "" && st.Status.ClearsRetryState() {
		// A positive verdict retires the retry bookkeeping; extra_info keeps
		// only what this write carries. See models.Status.ClearsRetryState.
		unset := doc(kv(fNextRetryAt, ""), kv(fRetryReason, ""))
		if st.ExtraInfo == "" {
			unset = append(unset, kv(fExtraInfo, ""))
		}
		update = append(update, kv(opUnset, unset))
	}
	return update
}

// UpdateStatus implements store.Store. Returns store.ErrNotFound for an
// unknown txid and nil (no write) when the status lattice forbids the
// transition — see models.Status.CanTransitionFrom.
func (s *Store) UpdateStatus(ctx context.Context, status *models.TransactionStatus) error {
	_, err := s.UpdateStatusReturning(ctx, status)
	return err
}

// UpdateStatusReturning is UpdateStatus plus the applied-result. Prev is
// the row this call wrote over. Current is the durable row when the lattice
// skipped the write. A zero match with a guard needs one probe to tell
// "absent" from "blocked".
func (s *Store) UpdateStatusReturning(ctx context.Context, status *models.TransactionStatus) (store.StatusUpdate, error) {
	if status == nil {
		return store.StatusUpdate{}, errors.New("mongodb: update status: nil status")
	}
	if status.TxID == "" {
		// An empty txid can never name a row, so it is "unknown", the same
		// as Pebble and Postgres report it. Anything else would let one
		// malformed entry fail a whole BatchUpdateStatusReturning call whose
		// other rows were applied — the shared batch helper maps ErrNotFound
		// to a nil pre-image and carries on.
		return store.StatusUpdate{}, store.ErrNotFound
	}
	start := time.Now()
	fromLabel, outcome := "", outcomeError
	defer func() {
		metrics.StoreUpdateStatusDuration.WithLabelValues(fromLabel, string(status.Status), outcome).Observe(time.Since(start).Seconds())
	}()

	guard := latticeFilter(status.Status)
	filter := append(idFilter(status.TxID), guard...)
	update := statusUpdate(status, time.Now())

	octx, cancel := s.opCtx(ctx)
	defer cancel()
	var before txDoc
	err := s.tx.FindOneAndUpdate(octx, filter, update,
		options.FindOneAndUpdate().SetReturnDocument(options.Before).SetProjection(projNoRawTx)).Decode(&before)
	if err == nil {
		fromLabel, outcome = before.Status, outcomeApplied
		return store.StatusUpdate{Prev: before.toStatus()}, nil
	}
	if !errors.Is(err, mongo.ErrNoDocuments) {
		return store.StatusUpdate{}, fmt.Errorf("update tx %s: %w", status.TxID, err)
	}
	if len(guard) == 0 {
		outcome = outcomeNotFound
		return store.StatusUpdate{}, store.ErrNotFound
	}
	err = s.tx.FindOne(octx, idFilter(status.TxID), options.FindOne().SetProjection(projNoRawTx)).Decode(&before)
	if errors.Is(err, mongo.ErrNoDocuments) {
		outcome = outcomeNotFound
		return store.StatusUpdate{}, store.ErrNotFound
	}
	if err != nil {
		return store.StatusUpdate{}, fmt.Errorf("update tx %s: existence probe: %w", status.TxID, err)
	}
	fromLabel, outcome = before.Status, outcomeSkippedLattice
	return store.StatusUpdate{Current: before.toStatus()}, nil
}

// BatchUpdateStatus implements store.Store as one unordered bulk write per
// chunk. Unknown txids and lattice-blocked rows are silent no-ops.
func (s *Store) BatchUpdateStatus(ctx context.Context, statuses []*models.TransactionStatus) error {
	now := time.Now()
	writes := make([]mongo.WriteModel, 0, len(statuses))
	for _, st := range statuses {
		if st == nil || st.TxID == "" {
			continue
		}
		filter := append(idFilter(st.TxID), latticeFilter(st.Status)...)
		writes = append(writes, mongo.NewUpdateOneModel().SetFilter(filter).SetUpdate(statusUpdate(st, now)))
	}
	for start := 0; start < len(writes); start += s.batchSize {
		end := min(start+s.batchSize, len(writes))
		qctx, cancel := s.queryCtx(ctx)
		_, err := s.tx.BulkWrite(qctx, writes[start:end], options.BulkWrite().SetOrdered(false))
		cancel()
		if err != nil {
			return fmt.Errorf("batch update: %w", err)
		}
	}
	return nil
}

// --- reads ---

// GetStatus implements store.Store. A missing row is (nil, nil), the
// convention shared by every backend.
func (s *Store) GetStatus(ctx context.Context, txid string) (*models.TransactionStatus, error) {
	octx, cancel := s.opCtx(ctx)
	defer cancel()
	var d txDoc
	err := s.tx.FindOne(octx, idFilter(txid)).Decode(&d)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get tx %s: %w", txid, err)
	}
	st := d.toStatus()
	s.enrichMerklePath(ctx, st)
	s.enrichOrphanedProofs(ctx, st)
	return st, nil
}

// sinceFilter is the "updated at or after since" clause. Stored timestamps
// are millisecond-aligned, so an inclusive lower bound rounds UP (msCeil): a
// row stored at 12 ms is not >= 12.345 ms and must not match.
func sinceFilter(since time.Time) bson.D {
	if since.IsZero() {
		return doc()
	}
	return doc(kv(fTimestamp, doc(kv(opGte, msCeil(since)))))
}

// afterFilter is sinceFilter's strict sibling, for the one method whose
// contract is "strictly after since" (IterateStatusesByToken). Stored
// timestamps are millisecond-aligned — a BSON datetime is a millisecond
// count — so the smallest stored value that is after since = 12.345 ms is
// 13 ms, which is exactly what $gt on the floored bound selects: a row at
// 12 ms is not after since and is excluded. Flooring rather than ceiling is
// what keeps that exact; $gt on a ceilinged 13 ms would wrongly drop a row
// stored at 13 ms.
func afterFilter(since time.Time) bson.D {
	if since.IsZero() {
		return doc()
	}
	return doc(kv(fTimestamp, doc(kv(opGt, msTrunc(since)))))
}

// GetStatusesSince implements store.Store: full rows updated at or after
// since, newest first.
func (s *Store) GetStatusesSince(ctx context.Context, since time.Time) ([]*models.TransactionStatus, error) {
	var out []*models.TransactionStatus
	err := s.IterateStatusesSince(ctx, since, func(st *models.TransactionStatus) error {
		out = append(out, st)
		return nil
	})
	return out, err
}

// IterateStatusesSince implements store.Store, streaming full rows newest
// first under the caller's context. The hint pins the timestamp index so the
// planner can never fall back to a collection scan plus in-memory sort.
func (s *Store) IterateStatusesSince(ctx context.Context, since time.Time, fn func(*models.TransactionStatus) error) error {
	cur, err := s.tx.Find(ctx, sinceFilter(since), options.Find().
		SetSort(doc(kv(fTimestamp, -1))).SetHint(idxTxTimestamp).SetBatchSize(s.cursorBatch()))
	if err != nil {
		return fmt.Errorf("iterate statuses since: %w", err)
	}
	defer closeCursor(ctx, cur)
	for cur.Next(ctx) {
		var d txDoc
		if err := cur.Decode(&d); err != nil {
			return fmt.Errorf("iterate statuses since: decode: %w", err)
		}
		if err := fn(d.toStatus()); err != nil {
			return err
		}
	}
	return cur.Err()
}

// trackerRowDoc is the three-field projection IterateTrackerRows decodes.
type trackerRowDoc struct {
	TxID        string `bson:"_id"`
	Status      string `bson:"status"`
	BlockHeight int64  `bson:"block_height"`
}

// IterateTrackerRows implements store.Store. The filter is trackerFilter,
// the projection is covered by the {status, block_height, _id} index, there
// is no sort, and store.TrackerScan.Keep is re-applied to every row so an
// over-permissive pushdown can only cost time, never correctness.
func (s *Store) IterateTrackerRows(ctx context.Context, scan store.TrackerScan, fn func(store.TrackerRow) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// No SetBatchSize: batch_size sizes a batch of FULL rows, and this scan
	// streams a ~60-byte covered projection. Pinning it to 500 turns a
	// million-row hydration into ~2,000 getMore round trips where the driver's
	// default (fill the 16 MB reply) needs ~10 — measured at 834 ms vs 521 ms
	// over 500k rows on loopback, and the gap is a round trip each on a real
	// network. The same knob still sizes IterateStatusesSince, where the rows
	// are whole documents and 500 is the right order of magnitude.
	cur, err := s.tx.Find(ctx, trackerFilter(scan), options.Find().
		SetProjection(projTracker).SetHint(idxTxStatusHeight))
	if err != nil {
		return fmt.Errorf("iterate tracker rows: %w", err)
	}
	defer closeCursor(ctx, cur)
	for cur.Next(ctx) {
		var d trackerRowDoc
		if err := cur.Decode(&d); err != nil {
			return fmt.Errorf("iterate tracker rows: decode: %w", err)
		}
		st, h := models.Status(d.Status), heightFromInt64(d.BlockHeight)
		if !scan.Keep(st, h) {
			continue
		}
		if err := fn(store.TrackerRow{TxID: d.TxID, Status: st, BlockHeight: h}); err != nil {
			return err
		}
	}
	return cur.Err()
}

// censusRow is one $group output of CensusStatusesSince.
type censusRow struct {
	Status string    `bson:"_id"`
	Count  int64     `bson:"count"`
	Oldest time.Time `bson:"oldest"`
}

// CensusStatusesSince implements store.Store as one aggregate: count and
// min(timestamp) per status over [since, stuckDeadline).
//
// It runs under the caller's context rather than query_timeout_ms for the
// same reason as GetTxIDsByBlockHash: the aggregate is over the whole
// stuck-transient window, and the incident that makes it slow is the one the
// census exists to measure. A timeout here does not degrade the gauges, it
// zeroes them.
func (s *Store) CensusStatusesSince(ctx context.Context, since, stuckDeadline time.Time, statuses []models.Status) (map[models.Status]store.StatusCensus, error) {
	out := make(map[models.Status]store.StatusCensus, len(statuses))
	if len(statuses) == 0 {
		return out, nil
	}
	names := make([]string, 0, len(statuses))
	for _, st := range statuses {
		out[st] = store.StatusCensus{}
		names = append(names, string(st))
	}
	// Both bounds round up: >= since and < stuckDeadline against
	// millisecond-aligned rows (see msCeil).
	window := doc(kv(opLt, msCeil(stuckDeadline)))
	if !since.IsZero() {
		window = append(doc(kv(opGte, msCeil(since))), window...)
	}
	pipeline := mongo.Pipeline{
		doc(kv(opMatch, doc(kv(fStatus, doc(kv(opIn, names))), kv(fTimestamp, window)))),
		doc(kv(opGroup, doc(
			kv(fID, "$"+fStatus),
			kv("count", doc(kv(opSum, 1))),
			kv("oldest", doc(kv(opMin, "$"+fTimestamp))),
		))),
	}
	cur, err := s.tx.Aggregate(ctx, pipeline, options.Aggregate().SetHint(idxTxStatusTS))
	if err != nil {
		return nil, fmt.Errorf("census statuses since: %w", err)
	}
	defer closeCursor(ctx, cur)
	for cur.Next(ctx) {
		var r censusRow
		if err := cur.Decode(&r); err != nil {
			return nil, fmt.Errorf("census statuses since: decode: %w", err)
		}
		out[models.Status(r.Status)] = store.StatusCensus{Count: r.Count, Oldest: r.Oldest}
	}
	if err := cur.Err(); err != nil {
		return nil, fmt.Errorf("census statuses since: %w", err)
	}
	return out, nil
}

// GetTxIDsByBlockHash implements store.Store. Cursor errors are surfaced, not
// skipped: a partial affected set would silently under-reconcile a reorg.
//
// It runs under the caller's context, not query_timeout_ms: the result is
// every txid still anchored to the block, which for the blocks this backend
// exists for (compounds past 16 MB, hundreds of thousands of txs) can take
// longer to stream than any fixed deadline should assume. A fixed deadline
// here does not fail one call, it fails the same call every reconciler tick
// and leaves the block MINED@orphan for good.
func (s *Store) GetTxIDsByBlockHash(ctx context.Context, blockHash string) ([]string, error) {
	cur, err := s.tx.Find(ctx, doc(kv(fBlockHash, blockHash)), options.Find().SetProjection(projID))
	if err != nil {
		return nil, fmt.Errorf("get txids by block hash: %w", err)
	}
	defer closeCursor(ctx, cur)
	var txids []string
	for cur.Next(ctx) {
		var d struct {
			TxID string `bson:"_id"`
		}
		if err := cur.Decode(&d); err != nil {
			return txids, fmt.Errorf("get txids by block hash: decode: %w", err)
		}
		txids = append(txids, d.TxID)
	}
	return txids, cur.Err()
}

// --- block-scoped rewrites ---
//
// SetMinedByTxIDs and SetStatusByBlockHash rewrite many rows under a guard
// (not IMMUTABLE; still anchored to this block) and must report exactly the
// rows they changed, each with its pre-image. Both run one findAndModify per
// row: the guard rides in the filter, the anchor-history bookkeeping is an
// aggregation-pipeline update evaluated server-side against the row as it
// stands at write time, and the pre-image comes back with the result. One
// round trip per row, run with bounded parallelism like the other backends'
// batch loops — and exact: no snapshot to go stale, no version to race, and
// no aggregate bulk count to disambiguate.

// projPreimage is the pre-image the block-scoped rewrites return. It is an
// inclusion projection on purpose and it is NOT the BatchUpdateStatusReturning
// pre-image (that one is projNoRawTx above, which carries extra_info and
// everything else the interface guarantees there).
//
// These four fields are the whole of SetMinedByTxIDs' documented `prevs`
// contract — the transition-age metric reads Status and Timestamp, and the
// re-anchor filter reads the anchor — and they are exactly the columns
// Postgres names in its own RETURNING list for the same call
// (`t.txid, prev.status, prev.timestamp_at, prev.block_hash, prev.block_height`,
// store/postgres/postgres.go). Widening it here would fetch raw_tx-adjacent
// fields for every row of a million-row block to serve no caller.
var projPreimage = doc(kv(fStatus, 1), kv(fTimestamp, 1), kv(fBlockHash, 1), kv(fBlockHeight, 1))

func preimage(d txDoc) *models.TransactionStatus {
	return &models.TransactionStatus{
		TxID:        d.TxID,
		Status:      models.Status(d.Status),
		Timestamp:   d.Timestamp,
		BlockHash:   d.BlockHash,
		BlockHeight: heightFromInt64(d.BlockHeight),
	}
}

// versionBump is the pipeline form of $inc version.
func versionBump() bson.D {
	return doc(kv("$add", bson.A{doc(kv("$ifNull", bson.A{"$" + fVersion, 0})), 1}))
}

// anchorHistoryExpr is models.AppendOrphanedAnchor as a pipeline expression:
// the row's current anchor appended to orphaned_anchors, unless the row has
// no anchor or the last entry already names it, keeping the newest
// MaxOrphanedAnchors. It reads the row's fields BEFORE the same update
// overwrites them, so it must run in a stage ahead of the field rewrite.
func anchorHistoryExpr(now time.Time) bson.D {
	hist := doc(kv("$ifNull", bson.A{"$" + fOrphanedAnchors, bson.A{}}))
	entry := doc(kv(fBlockHash, "$"+fBlockHash), kv(fBlockHeight, "$"+fBlockHeight), kv(fOrphanedAt, now))
	unchanged := doc(kv("$or", bson.A{
		doc(kv("$eq", bson.A{doc(kv("$ifNull", bson.A{"$" + fBlockHash, ""})), ""})),
		doc(kv("$eq", bson.A{"$$last." + fBlockHash, "$" + fBlockHash})),
	}))
	appended := doc(kv("$slice", bson.A{doc(kv("$concatArrays", bson.A{"$$hist", bson.A{entry}})), -models.MaxOrphanedAnchors}))
	return doc(kv("$let", doc(
		kv("vars", doc(kv("hist", hist))),
		kv("in", doc(kv("$let", doc(
			kv("vars", doc(kv("last", doc(kv("$arrayElemAt", bson.A{"$$hist", -1}))))),
			kv("in", doc(kv("$cond", bson.A{unchanged, "$$hist", appended}))),
		)))),
	)))
}

// minedPipeline is the SetMinedByTxIDs write: a row already MINED on a
// different block records that anchor in its history first (issue #279),
// then status, anchor (both fields, always — a zero height is a literal 0
// like the other backends store) and timestamp are overwritten.
func minedPipeline(blockHash string, blockHeight uint64, now time.Time) mongo.Pipeline {
	reanchored := doc(kv("$and", bson.A{
		doc(kv("$eq", bson.A{"$" + fStatus, string(models.StatusMined)})),
		doc(kv("$ne", bson.A{doc(kv("$ifNull", bson.A{"$" + fBlockHash, ""})), ""})),
		doc(kv("$ne", bson.A{"$" + fBlockHash, doc(kv("$literal", blockHash))})),
	}))
	return mongo.Pipeline{
		doc(kv(opSet, doc(kv(fOrphanedAnchors, doc(kv("$cond", bson.A{reanchored, anchorHistoryExpr(now), "$" + fOrphanedAnchors})))))),
		doc(kv(opSet, doc(
			kv(fStatus, string(models.StatusMined)),
			kv(fBlockHash, doc(kv("$literal", blockHash))),
			kv(fBlockHeight, heightToInt64(blockHeight)),
			kv(fTimestamp, now),
			kv(fVersion, versionBump()),
		))),
		// MINED is a positive verdict: retire the retry bookkeeping (see
		// models.Status.ClearsRetryState).
		doc(kv(opUnset, bson.A{fExtraInfo, fNextRetryAt, fRetryReason})),
	}
}

// blockRewritePipeline is the SetStatusByBlockHash write. A revert records
// the current anchor in the history and clears the block fields; any other
// target keeps them.
func blockRewritePipeline(newStatus models.Status, clearBlock bool, now time.Time) mongo.Pipeline {
	set := doc(kv(fStatus, string(newStatus)), kv(fTimestamp, now), kv(fVersion, versionBump()))
	if !clearBlock {
		return mongo.Pipeline{doc(kv(opSet, set))}
	}
	return mongo.Pipeline{
		doc(kv(opSet, doc(kv(fOrphanedAnchors, anchorHistoryExpr(now))))),
		doc(kv(opUnset, bson.A{fBlockHash, fBlockHeight})),
		doc(kv(opSet, set)),
	}
}

// SetMinedByTxIDs implements store.Store: one guarded findAndModify per
// txid, in parallel. Unknown txids and IMMUTABLE rows produce no entry, and
// with onlyChanged neither do rows already MINED on this block and height
// (the guard is in the filter, so it is evaluated against the row at write
// time).
// Results keep input order; on error the rows written so far are returned
// with it, like the Postgres backend's partial RETURNING scan.
func (s *Store) SetMinedByTxIDs(ctx context.Context, blockHash string, blockHeight uint64, txids []string, onlyChanged bool) ([]*models.TransactionStatus, []*models.TransactionStatus, error) {
	if len(txids) == 0 {
		return nil, nil, nil
	}
	if blockHash == "" {
		return nil, nil, errors.New("set mined: empty block hash")
	}
	now := msNow()
	uniq := dedupe(txids)
	update := minedPipeline(blockHash, blockHeight, now)
	notImmutable := doc(kv(opNe, string(models.StatusImmutable)))
	var notMinedHere bson.D
	if onlyChanged {
		notMinedHere = doc(kv("$nor", bson.A{doc(
			kv(fStatus, string(models.StatusMined)),
			kv(fBlockHash, blockHash),
			kv(fBlockHeight, heightToInt64(blockHeight)),
		)}))
	}
	slots := make([]*models.TransactionStatus, len(uniq))
	loopErr := forEach(ctx, len(uniq), s.rowConcurrency, func(i int) error {
		octx, cancel := s.opCtx(ctx)
		defer cancel()
		var before txDoc
		filter := append(doc(kv(fID, uniq[i]), kv(fStatus, notImmutable)), notMinedHere...)
		err := s.tx.FindOneAndUpdate(octx, filter, update,
			options.FindOneAndUpdate().SetReturnDocument(options.Before).SetProjection(projPreimage)).Decode(&before)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil // unknown txid, IMMUTABLE, or (onlyChanged) already mined here: silently skipped
		}
		if err != nil {
			return fmt.Errorf("set mined %s: %w", uniq[i], err)
		}
		slots[i] = preimage(before)
		return nil
	})
	prevs := make([]*models.TransactionStatus, 0, len(uniq))
	mined := make([]*models.TransactionStatus, 0, len(uniq))
	for i, prev := range slots {
		if prev == nil {
			continue
		}
		prevs = append(prevs, prev)
		mined = append(mined, &models.TransactionStatus{
			TxID: uniq[i], Status: models.StatusMined, BlockHash: blockHash, BlockHeight: blockHeight, Timestamp: now,
		})
	}
	return prevs, mined, loopErr
}

// SetStatusByBlockHash implements store.Store. The block's rows are walked
// in keyset pages of batchSize ids (bounded memory for any block size) and
// each row is rewritten by one guarded update: the filter re-checks, at write
// time, that the row is still anchored to this block and not IMMUTABLE, so a
// row concurrently re-anchored elsewhere falls out of the match instead of
// being reverted from a stale read (issue #279). Rewritten rows leave the
// page predicate (a revert clears block_hash; a promotion sets IMMUTABLE),
// and the _id cursor guarantees progress regardless.
//
// One walk is not enough on its own: a keyset cursor only moves forward, so a
// row anchored to this block after the cursor passed its id — a mine landing
// for a block the reconciler is already retiring — would be left behind, and
// the caller stamps the block reconciled straight after this returns. When the
// rewrite takes rows OUT of the page predicate, walking again from the start
// returns exactly those stragglers, so the walk repeats until one finds
// nothing: normally a single empty page query.
//
// That only holds for a newStatus that leaves the predicate — SEEN_ON_NETWORK
// clears block_hash, IMMUTABLE fails the status guard — which is every status
// the interface documents for this method. Any other target leaves all its
// rows matching, so a second walk would rewrite the whole block again rather
// than find stragglers; those walk once, as before.
//
// Passes are bounded: rows still arriving after blockRewritePasses are a miner
// writing into the block faster than it can be retired, which is worth an
// error rather than an unbounded loop. The txids already rewritten come back
// ALONGSIDE that error — they are written, and their caller owes them an
// event — so a caller must publish what it got before treating the error as
// fatal.
//
// This closes the gap only up to the last verifying pass; a row anchored
// after that is the same irreducible race every backend has (Postgres updates
// one statement's snapshot, Pebble a snapshot of the index taken before it
// writes), and closing it needs a claim boundary the store interface does not
// have.
func (s *Store) SetStatusByBlockHash(ctx context.Context, blockHash string, newStatus models.Status) ([]string, error) {
	if blockHash == "" {
		return nil, errors.New("set status by block hash: empty block hash")
	}
	// Does this rewrite take a row out of {block_hash, status != IMMUTABLE}?
	drains := newStatus == models.StatusSeenOnNetwork || newStatus == models.StatusImmutable
	var txids []string
	for pass := 0; pass < s.rewritePasses; pass++ {
		before := len(txids)
		visited, err := s.rewriteBlockOnce(ctx, blockHash, newStatus, &txids)
		if pass > 0 && len(txids) > before {
			// A row reverted in an earlier pass and re-anchored to this
			// block by a concurrent same-block replay is reverted again
			// here and would be reported twice. Dedupe the tail a later
			// pass produced against the prefix; dropDuplicateTail sizes
			// its set by the tail, so this never allocates for the block.
			txids = dropDuplicateTail(txids, before)
		}
		if err != nil {
			return txids, err
		}
		if visited == 0 || !drains {
			return txids, nil
		}
	}
	// The loop exits with its last pass having retired rows, which is not the
	// same as rows still arriving: the final pass may have caught the last
	// straggler and left the block empty. Confirm with one page probe before
	// reporting failure — the alternative is a spurious error on every block
	// whose arrivals happened to span all the passes, and the reconciler
	// answers that by withholding reconciled_at and re-driving a block that
	// is already done.
	rest, err := s.blockPage(ctx, blockHash, "")
	if err != nil {
		return txids, fmt.Errorf("set status by block hash %s: verifying after %d passes: %w", blockHash, s.rewritePasses, err)
	}
	if len(rest) == 0 {
		return txids, nil
	}
	return txids, fmt.Errorf("set status by block hash %s: rows still arriving after %d passes", blockHash, s.rewritePasses)
}

// dropDuplicateTail removes from txids[from:] any entry already present in
// txids[:from] (or repeated within the tail), preserving order. The set is
// built over the TAIL — the stragglers a later pass retired, a handful — and
// the prefix is scanned once against it, so memory is proportional to the
// stragglers and never to the block.
func dropDuplicateTail(txids []string, from int) []string {
	fresh := make(map[string]struct{}, len(txids)-from)
	for _, id := range txids[from:] {
		fresh[id] = struct{}{}
	}
	for _, id := range txids[:from] {
		delete(fresh, id) // seen in an earlier pass: a duplicate
	}
	out := txids[:from]
	for _, id := range txids[from:] {
		if _, keep := fresh[id]; keep {
			out = append(out, id)
			delete(fresh, id) // and once only, if the tail repeats it
		}
	}
	return out
}

// rewriteBlockOnce makes one keyset walk over the rows anchored to blockHash,
// applying the guarded rewrite to each and appending the txids it rewrote. It
// reports how many rows the walk visited; zero means the block holds nothing
// left to rewrite. The timestamp is taken per walk so a straggler retired by a
// later pass is stamped when it was actually rewritten.
func (s *Store) rewriteBlockOnce(ctx context.Context, blockHash string, newStatus models.Status, txids *[]string) (int, error) {
	update := blockRewritePipeline(newStatus, newStatus == models.StatusSeenOnNetwork, msNow())
	notImmutable := doc(kv(opNe, string(models.StatusImmutable)))
	visited := 0
	after := ""
	for {
		page, err := s.blockPage(ctx, blockHash, after)
		if err != nil {
			return visited, fmt.Errorf("set status by block hash: %w", err)
		}
		if len(page) == 0 {
			return visited, nil
		}
		visited += len(page)
		applied := make([]bool, len(page))
		loopErr := forEach(ctx, len(page), s.rowConcurrency, func(i int) error {
			octx, cancel := s.opCtx(ctx)
			defer cancel()
			filter := doc(kv(fID, page[i]), kv(fBlockHash, blockHash), kv(fStatus, notImmutable))
			res, err := s.tx.UpdateOne(octx, filter, update)
			if err != nil {
				return fmt.Errorf("set status by block hash %s: %w", page[i], err)
			}
			applied[i] = res.MatchedCount == 1
			return nil
		})
		for i, ok := range applied {
			if ok {
				*txids = append(*txids, page[i])
			}
		}
		if loopErr != nil {
			return visited, loopErr
		}
		after = page[len(page)-1]
	}
}

// blockPage returns up to batchSize txids anchored to blockHash and not
// IMMUTABLE with _id > after, ascending — one keyset page over the
// {block_hash, _id} index.
func (s *Store) blockPage(ctx context.Context, blockHash, after string) ([]string, error) {
	filter := doc(kv(fBlockHash, blockHash), kv(fStatus, doc(kv(opNe, string(models.StatusImmutable)))))
	if after != "" {
		filter = append(filter, kv(fID, doc(kv(opGt, after))))
	}
	qctx, cancel := s.queryCtx(ctx)
	defer cancel()
	cur, err := s.tx.Find(qctx, filter, options.Find().
		SetProjection(projID).SetSort(doc(kv(fID, 1))).SetLimit(int64(s.batchSize)).SetHint(idxTxBlockHash))
	if err != nil {
		return nil, err
	}
	var rows []struct {
		TxID string `bson:"_id"`
	}
	if err := cur.All(qctx, &rows); err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(rows))
	for _, r := range rows {
		ids = append(ids, r.TxID)
	}
	return ids, nil
}

// --- durable retry ---

// BumpRetryCount implements store.Store as one atomic $inc that returns the
// new value. Unknown txids are an error, never an upsert.
func (s *Store) BumpRetryCount(ctx context.Context, txid string) (int, error) {
	octx, cancel := s.opCtx(ctx)
	defer cancel()
	var d struct {
		RetryCount int `bson:"retry_count"`
	}
	err := s.tx.FindOneAndUpdate(octx, idFilter(txid),
		doc(kv(opInc, doc(kv(fRetryCount, 1), kv(fVersion, 1)))),
		options.FindOneAndUpdate().SetReturnDocument(options.After).SetProjection(doc(kv(fRetryCount, 1)))).Decode(&d)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return 0, fmt.Errorf("bump retry count %s: %w", txid, store.ErrNotFound)
	}
	if err != nil {
		return 0, fmt.Errorf("bump retry count %s: %w", txid, err)
	}
	return d.RetryCount, nil
}

// SetPendingRetryFields implements store.Store. The lattice guard is
// load-bearing: the park path writes twice, and without it this second write
// could drag a MINED / REJECTED row back to PENDING_RETRY for rebroadcast.
// Blocked rows are silently skipped; unknown txids return ErrNotFound.
func (s *Store) SetPendingRetryFields(ctx context.Context, txid string, rawTx []byte, nextRetryAt time.Time, lastReason string) error {
	filter := append(idFilter(txid), latticeFilter(models.StatusPendingRetry)...)
	set := doc(kv(fStatus, string(models.StatusPendingRetry)), kv(fNextRetryAt, msTrunc(nextRetryAt)), kv(fTimestamp, msNow()))
	update := doc(incVersion())
	unset := doc()
	if lastReason != "" {
		set = append(set, kv(fRetryReason, lastReason))
	} else {
		unset = append(unset, kv(fRetryReason, ""))
	}
	if len(rawTx) > 0 {
		set = append(set, kv(fRawTx, rawTx))
	} else {
		unset = append(unset, kv(fRawTx, ""))
	}
	update = append(update, kv(opSet, set))
	if len(unset) > 0 {
		update = append(update, kv(opUnset, unset))
	}

	octx, cancel := s.opCtx(ctx)
	defer cancel()
	res, err := s.tx.UpdateOne(octx, filter, update)
	if err != nil {
		return fmt.Errorf("set pending retry fields %s: %w", txid, err)
	}
	if res.MatchedCount == 1 {
		return nil
	}
	exists, err := s.exists(octx, txid)
	if err != nil {
		return fmt.Errorf("set pending retry fields %s: existence probe: %w", txid, err)
	}
	if !exists {
		return fmt.Errorf("set pending retry fields %s: %w", txid, store.ErrNotFound)
	}
	return nil
}

// retryDoc is the GetReadyRetries projection.
type retryDoc struct {
	TxID        string    `bson:"_id"`
	RawTx       []byte    `bson:"raw_tx"`
	RetryCount  int       `bson:"retry_count"`
	NextRetryAt time.Time `bson:"next_retry_at"`
	RetryReason string    `bson:"retry_reason"`
}

// GetReadyRetries implements store.Store via the partial retry index. Rows
// without a raw_tx (legacy) are skipped like every other backend.
func (s *Store) GetReadyRetries(ctx context.Context, now time.Time, limit int) ([]*store.PendingRetry, error) {
	if limit <= 0 {
		return nil, nil
	}
	filter := doc(
		kv(fStatus, string(models.StatusPendingRetry)),
		kv(fNextRetryAt, doc(kv(opLte, msTrunc(now)))),
		kv(fRawTx, doc(kv(opExists, true))),
	)
	qctx, cancel := s.queryCtx(ctx)
	defer cancel()
	cur, err := s.tx.Find(qctx, filter, options.Find().
		SetSort(doc(kv(fNextRetryAt, 1))).SetLimit(int64(limit)).SetProjection(projRetry).SetHint(idxTxRetryReady))
	if err != nil {
		return nil, fmt.Errorf("get ready retries: %w", err)
	}
	defer closeCursor(ctx, cur)
	var out []*store.PendingRetry
	for cur.Next(qctx) {
		var d retryDoc
		if err := cur.Decode(&d); err != nil {
			return out, fmt.Errorf("get ready retries: decode: %w", err)
		}
		if len(d.RawTx) == 0 {
			continue
		}
		out = append(out, &store.PendingRetry{TxID: d.TxID, RawTx: d.RawTx, RetryCount: d.RetryCount, NextRetryAt: d.NextRetryAt, LastReason: d.RetryReason})
	}
	return out, cur.Err()
}

// ClearRetryState implements store.Store. Missing rows are a no-op.
func (s *Store) ClearRetryState(ctx context.Context, txid string, finalStatus models.Status, extraInfo string) error {
	set := doc(kv(fStatus, string(finalStatus)), kv(fTimestamp, msNow()))
	if extraInfo != "" {
		set = append(set, kv(fExtraInfo, extraInfo))
	}
	update := doc(kv(opSet, set), kv(opUnset, doc(kv(fRawTx, ""), kv(fNextRetryAt, ""), kv(fRetryReason, ""))), incVersion())
	octx, cancel := s.opCtx(ctx)
	defer cancel()
	if _, err := s.tx.UpdateOne(octx, idFilter(txid), update); err != nil {
		return fmt.Errorf("clear retry state %s: %w", txid, err)
	}
	return nil
}

// MarkMerkleRegisteredByTxIDs implements store.Store; unknown txids are
// silently skipped.
func (s *Store) MarkMerkleRegisteredByTxIDs(ctx context.Context, txids []string, ts time.Time) error {
	update := doc(kv(opSet, doc(kv(fMerkleRegisteredAt, msTrunc(ts)))), incVersion())
	for _, chunk := range chunks(dedupe(txids), s.batchSize) {
		qctx, cancel := s.queryCtx(ctx)
		_, err := s.tx.UpdateMany(qctx, doc(kv(fID, doc(kv(opIn, chunk)))), update)
		cancel()
		if err != nil {
			return fmt.Errorf("mark merkle registered: %w", err)
		}
	}
	return nil
}

// exists reports whether a transaction document is present.
func (s *Store) exists(ctx context.Context, txid string) (bool, error) {
	var d struct {
		TxID string `bson:"_id"`
	}
	err := s.tx.FindOne(ctx, idFilter(txid), options.FindOne().SetProjection(projID)).Decode(&d)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	return err == nil, err
}

// cursorBatch is the per-getMore batch for streaming reads of FULL rows.
// Projected scans (IterateTrackerRows, tokenTxIDs) deliberately leave it
// unset and let the driver fill its reply budget instead — see there.
func (s *Store) cursorBatch() int32 {
	if s.batchSize > 1<<30 {
		return 1 << 30
	}
	return int32(s.batchSize) //nolint:gosec // bounded just above
}

// LookupPartitionKeys implements store.Store with one projected query.
func (s *Store) LookupPartitionKeys(ctx context.Context, txids []string) (map[string]store.ParentKey, error) {
	if len(txids) == 0 {
		return nil, nil
	}
	octx, cancel := s.opCtx(ctx)
	defer cancel()
	cur, err := s.tx.Find(octx, doc(kv(fID, doc(kv(opIn, txids)))),
		options.Find().SetProjection(doc(kv(fStatus, 1), kv(fPartitionKey, 1))))
	if err != nil {
		return nil, fmt.Errorf("lookup partition keys: %w", err)
	}
	defer func() { _ = cur.Close(octx) }()
	out := make(map[string]store.ParentKey, len(txids))
	for cur.Next(octx) {
		var d txDoc
		if err := cur.Decode(&d); err != nil {
			return nil, fmt.Errorf("lookup partition keys: decode: %w", err)
		}
		out[d.TxID] = store.ParentKey{Status: models.Status(d.Status), PartitionKey: d.PartitionKey}
	}
	if err := cur.Err(); err != nil {
		return nil, fmt.Errorf("lookup partition keys: %w", err)
	}
	return out, nil
}

// LookupRawTxs implements store.Store with projected, chunked queries.
func (s *Store) LookupRawTxs(ctx context.Context, txids []string) (map[string]store.RawTxRow, error) {
	if len(txids) == 0 {
		return nil, nil
	}
	out := make(map[string]store.RawTxRow, len(txids))
	// Chunked under the query timeout, not one op-timeout read: a hydrate
	// batch can carry hundreds of full tx bodies.
	for _, chunk := range chunks(dedupe(txids), rawTxLookupChunk) {
		if err := s.lookupRawTxChunk(ctx, chunk, out); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// rawTxLookupChunk bounds the bodies one LookupRawTxs query returns. Smaller
// than batchSize: these rows carry the full tx.
const rawTxLookupChunk = 100

func (s *Store) lookupRawTxChunk(ctx context.Context, txids []string, out map[string]store.RawTxRow) error {
	qctx, cancel := s.queryCtx(ctx)
	defer cancel()
	cur, err := s.tx.Find(qctx, doc(kv(fID, doc(kv(opIn, txids)))),
		options.Find().SetProjection(doc(kv(fStatus, 1), kv(fRawTx, 1))))
	if err != nil {
		return fmt.Errorf("lookup raw txs: %w", err)
	}
	defer closeCursor(qctx, cur)
	for cur.Next(qctx) {
		var d txDoc
		if cur.Decode(&d) != nil {
			// An undecodable doc reads as absent (see store.Store.LookupRawTxs).
			continue
		}
		out[d.TxID] = store.RawTxRow{Status: models.Status(d.Status), RawTx: d.RawTx}
	}
	if err := cur.Err(); err != nil {
		return fmt.Errorf("lookup raw txs: %w", err)
	}
	return nil
}

// SetRawTx implements store.Store.
func (s *Store) SetRawTx(ctx context.Context, txid string, rawTx []byte) error {
	octx, cancel := s.opCtx(ctx)
	defer cancel()
	res, err := s.tx.UpdateOne(octx, idFilter(txid), doc(kv(opSet, doc(kv(fRawTx, rawTx))), incVersion()))
	if err != nil {
		return fmt.Errorf("set raw tx %s: %w", txid, err)
	}
	if res.MatchedCount == 0 {
		return fmt.Errorf("set raw tx %s: %w", txid, store.ErrNotFound)
	}
	return nil
}
