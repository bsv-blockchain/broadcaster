package pebble

import (
	"context"
	"errors"
	"sort"
	"testing"
	"time"

	"github.com/bsv-blockchain/broadcaster/internal/synthblock"
	"github.com/bsv-blockchain/broadcaster/models"
	"github.com/bsv-blockchain/broadcaster/store"
)

// testBlockA is the primary anchor block used across these tests.
const testBlockA = "blk-A"

// Store-layer reorg semantics for issue #279: IMMUTABLE rows are never
// touched by block-scoped rewrites, superseded MINED anchors are preserved
// in the row's orphaned-anchor history (capped, dup-collapsed), and the
// history's proofs are re-derived at read time from each orphaned block's
// retained compound BUMP.

// TestSetMinedByTxIDs_SkipsImmutable pins the lattice hardening: a replayed
// BLOCK_PROCESSED must never demote a confirmation-depth promotion, so an
// IMMUTABLE row keeps its status AND its original anchor, and does not
// appear in the returned slices.
func TestSetMinedByTxIDs_SkipsImmutable(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	txid := "imm-tx"

	if _, _, err := s.GetOrInsertStatus(ctx, &models.TransactionStatus{
		TxID: txid, Status: models.StatusImmutable,
		BlockHash: testBlockA, BlockHeight: 10, Timestamp: time.Now(),
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}

	prevs, mined, err := s.SetMinedByTxIDs(ctx, "blk-B", 10, []string{txid}, false)
	if err != nil {
		t.Fatalf("SetMinedByTxIDs: %v", err)
	}
	if len(prevs) != 0 || len(mined) != 0 {
		t.Fatalf("IMMUTABLE row must not be returned: prevs=%d mined=%d", len(prevs), len(mined))
	}

	got, err := s.GetStatus(ctx, txid)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != models.StatusImmutable {
		t.Errorf("status = %s, want IMMUTABLE", got.Status)
	}
	if got.BlockHash != testBlockA || got.BlockHeight != 10 {
		t.Errorf("anchor moved: hash=%q height=%d, want blk-A/10", got.BlockHash, got.BlockHeight)
	}
	if len(got.OrphanedProofs) != 0 {
		t.Errorf("IMMUTABLE row must not gain history: %+v", got.OrphanedProofs)
	}
}

// TestSetMinedByTxIDs_ReanchorAppendsOrphanedAnchor covers the same-height
// re-anchor path: MINED against a DIFFERENT block preserves the superseded
// anchor, idempotent same-block replays leave history untouched, and a
// first-time MINED appends nothing.
func TestSetMinedByTxIDs_ReanchorAppendsOrphanedAnchor(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	txid := "reanchor-tx"

	if _, _, err := s.GetOrInsertStatus(ctx, &models.TransactionStatus{
		TxID: txid, Status: models.StatusMined,
		BlockHash: testBlockA, BlockHeight: 10, Timestamp: time.Now(),
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}

	// Re-anchor A → B at the same height.
	before := time.Now()
	if _, mined, err := s.SetMinedByTxIDs(ctx, "blk-B", 10, []string{txid}, false); err != nil {
		t.Fatalf("re-anchor: %v", err)
	} else if len(mined) != 1 {
		t.Fatalf("re-anchor returned %d rows, want 1", len(mined))
	}

	got, err := s.GetStatus(ctx, txid)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != models.StatusMined || got.BlockHash != "blk-B" || got.BlockHeight != 10 {
		t.Fatalf("row after re-anchor: status=%s hash=%q height=%d, want MINED/blk-B/10",
			got.Status, got.BlockHash, got.BlockHeight)
	}
	if len(got.OrphanedProofs) != 1 {
		t.Fatalf("OrphanedProofs = %+v, want exactly 1 entry", got.OrphanedProofs)
	}
	entry := got.OrphanedProofs[0]
	if entry.BlockHash != testBlockA || entry.BlockHeight != 10 {
		t.Errorf("orphaned anchor = {%s %d}, want {blk-A 10}", entry.BlockHash, entry.BlockHeight)
	}
	if entry.OrphanedAt.Before(before.Add(-time.Minute)) || entry.OrphanedAt.After(time.Now().Add(time.Minute)) {
		t.Errorf("OrphanedAt = %v, want ~now", entry.OrphanedAt)
	}

	// Idempotent replay against the SAME block must not grow history.
	if _, _, err := s.SetMinedByTxIDs(ctx, "blk-B", 10, []string{txid}, false); err != nil {
		t.Fatalf("replay: %v", err)
	}
	got, _ = s.GetStatus(ctx, txid)
	if len(got.OrphanedProofs) != 1 {
		t.Fatalf("history grew on idempotent replay: %+v", got.OrphanedProofs)
	}

	// Re-anchor back to A: the current anchor (B) joins the history.
	if _, _, err := s.SetMinedByTxIDs(ctx, testBlockA, 10, []string{txid}, false); err != nil {
		t.Fatalf("re-anchor back: %v", err)
	}
	got, _ = s.GetStatus(ctx, txid)
	if got.BlockHash != testBlockA {
		t.Errorf("hash after re-anchor back = %q, want blk-A", got.BlockHash)
	}
	if len(got.OrphanedProofs) != 2 ||
		got.OrphanedProofs[0].BlockHash != testBlockA || got.OrphanedProofs[1].BlockHash != "blk-B" {
		t.Fatalf("history after flip back = %+v, want [blk-A blk-B]", got.OrphanedProofs)
	}

	// First-time MINED (from SEEN_ON_NETWORK) appends nothing.
	if _, _, err := s.GetOrInsertStatus(ctx, &models.TransactionStatus{
		TxID: "fresh-tx", Status: models.StatusSeenOnNetwork, Timestamp: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.SetMinedByTxIDs(ctx, "blk-B", 10, []string{"fresh-tx"}, false); err != nil {
		t.Fatal(err)
	}
	fresh, _ := s.GetStatus(ctx, "fresh-tx")
	if len(fresh.OrphanedProofs) != 0 {
		t.Errorf("first-time MINED must not append history: %+v", fresh.OrphanedProofs)
	}
}

// TestSetMinedByTxIDs_HistoryCap drives 7 alternating re-anchors and asserts
// the history caps at models.MaxOrphanedAnchors, keeping the newest entries.
func TestSetMinedByTxIDs_HistoryCap(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	txid := "cap-tx"

	if _, _, err := s.GetOrInsertStatus(ctx, &models.TransactionStatus{
		TxID: txid, Status: models.StatusMined,
		BlockHash: "cap-0", BlockHeight: 10, Timestamp: time.Now(),
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}

	// Alternate cap-A / cap-B so every re-anchor supersedes a different
	// block and no consecutive-dup collapse kicks in.
	var last string
	for i := 0; i < 7; i++ {
		next := "cap-A"
		if i%2 == 1 {
			next = "cap-B"
		}
		if _, _, err := s.SetMinedByTxIDs(ctx, next, 10, []string{txid}, false); err != nil {
			t.Fatalf("re-anchor %d → %s: %v", i, next, err)
		}
		last = next
	}

	got, err := s.GetStatus(ctx, txid)
	if err != nil {
		t.Fatal(err)
	}
	if got.BlockHash != last {
		t.Errorf("current anchor = %q, want %q", got.BlockHash, last)
	}
	if len(got.OrphanedProofs) != models.MaxOrphanedAnchors {
		t.Fatalf("history len = %d, want cap %d: %+v",
			len(got.OrphanedProofs), models.MaxOrphanedAnchors, got.OrphanedProofs)
	}
	// The oldest entries (the original cap-0 anchor) were evicted.
	for _, e := range got.OrphanedProofs {
		if e.BlockHash == "cap-0" {
			t.Errorf("oldest anchor cap-0 survived the cap: %+v", got.OrphanedProofs)
		}
	}
	// Newest entry is the anchor superseded by the last re-anchor: with the
	// A/B alternation that is the opposite block of the current anchor.
	newest := got.OrphanedProofs[len(got.OrphanedProofs)-1].BlockHash
	wantNewest := "cap-A"
	if last == "cap-A" {
		wantNewest = "cap-B"
	}
	if newest != wantNewest {
		t.Errorf("newest history entry = %q, want %q", newest, wantNewest)
	}
}

// TestSetStatusByBlockHash_RevertAppendsHistoryAndSkipsImmutable pins the
// reorg-revert path: MINED rows in the orphaned block are returned and
// reverted with block fields cleared plus the cleared anchor appended to
// history; IMMUTABLE rows are untouched and NOT returned.
func TestSetStatusByBlockHash_RevertAppendsHistoryAndSkipsImmutable(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	for _, txid := range []string{"rv-1", "rv-2"} {
		if _, _, err := s.GetOrInsertStatus(ctx, &models.TransactionStatus{
			TxID: txid, Status: models.StatusMined,
			BlockHash: testBlockA, BlockHeight: 10, Timestamp: time.Now(),
		}); err != nil {
			t.Fatalf("seed %s: %v", txid, err)
		}
	}
	if _, _, err := s.GetOrInsertStatus(ctx, &models.TransactionStatus{
		TxID: "rv-imm", Status: models.StatusImmutable,
		BlockHash: testBlockA, BlockHeight: 10, Timestamp: time.Now(),
	}); err != nil {
		t.Fatalf("seed rv-imm: %v", err)
	}

	updated, err := s.SetStatusByBlockHash(ctx, testBlockA, models.StatusSeenOnNetwork)
	if err != nil {
		t.Fatalf("SetStatusByBlockHash: %v", err)
	}
	sort.Strings(updated)
	if len(updated) != 2 || updated[0] != "rv-1" || updated[1] != "rv-2" {
		t.Fatalf("updated = %v, want [rv-1 rv-2]", updated)
	}

	for _, txid := range []string{"rv-1", "rv-2"} {
		got, getErr := s.GetStatus(ctx, txid)
		if getErr != nil {
			t.Fatal(getErr)
		}
		if got.Status != models.StatusSeenOnNetwork {
			t.Errorf("%s: status = %s, want SEEN_ON_NETWORK", txid, got.Status)
		}
		if got.BlockHash != "" || got.BlockHeight != 0 {
			t.Errorf("%s: block fields not cleared: hash=%q height=%d", txid, got.BlockHash, got.BlockHeight)
		}
		if len(got.OrphanedProofs) != 1 ||
			got.OrphanedProofs[0].BlockHash != testBlockA || got.OrphanedProofs[0].BlockHeight != 10 {
			t.Errorf("%s: OrphanedProofs = %+v, want [{blk-A 10}]", txid, got.OrphanedProofs)
		}
	}

	imm, err := s.GetStatus(ctx, "rv-imm")
	if err != nil {
		t.Fatal(err)
	}
	if imm.Status != models.StatusImmutable || imm.BlockHash != testBlockA || imm.BlockHeight != 10 {
		t.Errorf("IMMUTABLE row touched: status=%s hash=%q height=%d", imm.Status, imm.BlockHash, imm.BlockHeight)
	}
	if len(imm.OrphanedProofs) != 0 {
		t.Errorf("IMMUTABLE row gained history: %+v", imm.OrphanedProofs)
	}
}

// TestSetStatusByBlockHash_SkipsConcurrentlyReanchoredRow exercises the
// stale-index/hash-recheck guard: a row that moved to a different anchor
// between the index snapshot and the write must not be reverted. The stale
// index entry is injected by hand to simulate the race deterministically.
func TestSetStatusByBlockHash_SkipsConcurrentlyReanchoredRow(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	txid := "cr-1"

	if _, _, err := s.GetOrInsertStatus(ctx, &models.TransactionStatus{
		TxID: txid, Status: models.StatusMined,
		BlockHash: testBlockA, BlockHeight: 10, Timestamp: time.Now(),
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	// Concurrent re-anchor to the canonical block.
	if _, _, err := s.SetMinedByTxIDs(ctx, "blk-B", 10, []string{txid}, false); err != nil {
		t.Fatalf("re-anchor: %v", err)
	}
	// Re-inject the now-stale blk-A index entry, as if the revert's index
	// snapshot had been taken before the re-anchor removed it.
	if err := s.db.Set(idxTxBlockKey(testBlockA, txid), nil, s.writeOpts); err != nil {
		t.Fatalf("inject stale index: %v", err)
	}

	updated, err := s.SetStatusByBlockHash(ctx, testBlockA, models.StatusSeenOnNetwork)
	if err != nil {
		t.Fatalf("SetStatusByBlockHash: %v", err)
	}
	if len(updated) != 0 {
		t.Fatalf("re-anchored row must be skipped, got %v", updated)
	}

	got, err := s.GetStatus(ctx, txid)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != models.StatusMined || got.BlockHash != "blk-B" {
		t.Errorf("row reverted despite re-anchor: status=%s hash=%q, want MINED/blk-B", got.Status, got.BlockHash)
	}
}

// TestGetTxIDsByBlockHash covers the reorg reconciler's affected-set read:
// only rows CURRENTLY anchored to the block are returned, so a re-anchored
// row leaves the set.
func TestGetTxIDsByBlockHash(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	for _, txid := range []string{"ba-1", "ba-2", "ba-3"} {
		if _, _, err := s.GetOrInsertStatus(ctx, &models.TransactionStatus{
			TxID: txid, Status: models.StatusMined,
			BlockHash: testBlockA, BlockHeight: 10, Timestamp: time.Now(),
		}); err != nil {
			t.Fatalf("seed %s: %v", txid, err)
		}
	}
	if _, _, err := s.GetOrInsertStatus(ctx, &models.TransactionStatus{
		TxID: "bb-1", Status: models.StatusMined,
		BlockHash: "blk-B", BlockHeight: 10, Timestamp: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}

	got, err := s.GetTxIDsByBlockHash(ctx, testBlockA)
	if err != nil {
		t.Fatalf("GetTxIDsByBlockHash: %v", err)
	}
	sort.Strings(got)
	if len(got) != 3 || got[0] != "ba-1" || got[1] != "ba-2" || got[2] != "ba-3" {
		t.Fatalf("blk-A txids = %v, want [ba-1 ba-2 ba-3]", got)
	}

	// Re-anchor one row to blk-B — it must leave blk-A's set.
	if _, _, mineErr := s.SetMinedByTxIDs(ctx, "blk-B", 10, []string{"ba-2"}, false); mineErr != nil {
		t.Fatalf("re-anchor: %v", mineErr)
	}
	got, err = s.GetTxIDsByBlockHash(ctx, testBlockA)
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(got)
	if len(got) != 2 || got[0] != "ba-1" || got[1] != "ba-3" {
		t.Fatalf("blk-A txids after re-anchor = %v, want [ba-1 ba-3]", got)
	}
}

// TestDeleteBUMPByBlockHash: delete removes the stored compound and is
// idempotent — a second delete of the same (now missing) block is a no-op.
func TestDeleteBUMPByBlockHash(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	if err := s.InsertBUMP(ctx, "blk-del", 42, []byte{0xde, 0xad, 0xbe, 0xef}); err != nil {
		t.Fatalf("InsertBUMP: %v", err)
	}
	if h, data, err := s.GetBUMP(ctx, "blk-del"); err != nil || h != 42 || len(data) != 4 {
		t.Fatalf("GetBUMP before delete: h=%d data=%x err=%v", h, data, err)
	}

	if err := s.DeleteBUMPByBlockHash(ctx, "blk-del"); err != nil {
		t.Fatalf("DeleteBUMPByBlockHash: %v", err)
	}
	if _, _, err := s.GetBUMP(ctx, "blk-del"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetBUMP after delete: err=%v, want ErrNotFound", err)
	}
	if err := s.DeleteBUMPByBlockHash(ctx, "blk-del"); err != nil {
		t.Fatalf("second delete must be a no-op, got %v", err)
	}
}

// TestMarkBlockReconciled_And_ListOrphanedBlocksToReconcile covers the
// reconciler's durable work queue: orphaned-and-unreconciled rows surface
// oldest-first, MarkBlockReconciled removes a row from the queue, and a
// resurrected block clears both orphaned_at and reconciled_at.
func TestMarkBlockReconciled_And_ListOrphanedBlocksToReconcile(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	t0 := time.Unix(1700000500, 0).UTC()

	for i, hash := range []string{"rb-1", "rb-2", "rb-3"} {
		if err := s.UpsertBlockHeaderSeen(ctx, hash, uint64(600+i), t0); err != nil {
			t.Fatalf("seed %s: %v", hash, err)
		}
	}
	// Orphan rb-2 first in wall-clock terms so the list orders by
	// orphaned_at, not by insertion or height.
	if _, err := s.MarkBlocksOrphaned(ctx, []string{"rb-2"}, t0.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.MarkBlocksOrphaned(ctx, []string{"rb-1"}, t0.Add(2*time.Minute)); err != nil {
		t.Fatal(err)
	}

	rows, err := s.ListOrphanedBlocksToReconcile(ctx, 10)
	if err != nil {
		t.Fatalf("ListOrphanedBlocksToReconcile: %v", err)
	}
	if len(rows) != 2 || rows[0].BlockHash != "rb-2" || rows[1].BlockHash != "rb-1" {
		t.Fatalf("queue = %v, want [rb-2 rb-1] oldest-first", hashesOf(rows))
	}
	for _, r := range rows {
		if r.ReconciledAt != nil {
			t.Errorf("%s: ReconciledAt = %v, want nil while queued", r.BlockHash, r.ReconciledAt)
		}
	}

	// Reconcile rb-2 — only rb-1 remains queued.
	if stamped, mrErr := s.MarkBlockReconciled(ctx, "rb-2", t0.Add(time.Minute), t0.Add(3*time.Minute)); mrErr != nil || !stamped {
		t.Fatalf("MarkBlockReconciled: stamped=%v err=%v", stamped, mrErr)
	}
	rows, err = s.ListOrphanedBlocksToReconcile(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].BlockHash != "rb-1" {
		t.Fatalf("queue after reconcile = %v, want [rb-1]", hashesOf(rows))
	}
	got, err := s.GetBlockProcessingStatus(ctx, "rb-2")
	if err != nil {
		t.Fatal(err)
	}
	if got.ReconciledAt == nil {
		t.Error("rb-2: ReconciledAt should be set after MarkBlockReconciled")
	}

	// Missing rows are silently skipped.
	if stamped, missErr := s.MarkBlockReconciled(ctx, "never-seen", t0, t0); missErr != nil || stamped {
		t.Fatalf("MarkBlockReconciled on missing row: stamped=%v err=%v", stamped, missErr)
	}

	// Resurrection: the reconciled block re-joins the main chain with both
	// reorg markers cleared, so a future re-orphaning reconciles again.
	if upErr := s.UpsertBlockHeaderSeen(ctx, "rb-2", 601, t0.Add(time.Hour)); upErr != nil {
		t.Fatalf("resurrect: %v", upErr)
	}
	got, err = s.GetBlockProcessingStatus(ctx, "rb-2")
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != models.BlockStatusActive {
		t.Errorf("resurrected status = %q, want active", got.Status)
	}
	if got.OrphanedAt != nil || got.ReconciledAt != nil {
		t.Errorf("resurrection must clear reorg markers: orphanedAt=%v reconciledAt=%v",
			got.OrphanedAt, got.ReconciledAt)
	}

	// Generation check (issue #339): the stamp is a CAS on the orphan
	// generation the reconciler processed. A stamp for an older generation is
	// a no-op and rb-1 stays queued…
	stamped, err := s.MarkBlockReconciled(ctx, "rb-1", t0 /* not rb-1's orphaned_at */, t0.Add(4*time.Minute))
	if err != nil || stamped {
		t.Fatalf("stale-generation stamp must be a no-op, got stamped=%v err=%v", stamped, err)
	}
	if rows, err = s.ListOrphanedBlocksToReconcile(ctx, 10); err != nil || len(rows) != 1 || rows[0].BlockHash != "rb-1" {
		t.Fatalf("queue after stale stamp = %v (err=%v), want [rb-1]", hashesOf(rows), err)
	}
	// …a resurrected (active) row is never stamped, even without a generation…
	stamped, err = s.MarkBlockReconciled(ctx, "rb-2", time.Time{}, t0.Add(4*time.Minute))
	if err != nil || stamped {
		t.Fatalf("stamp on a resurrected row must be a no-op, got stamped=%v err=%v", stamped, err)
	}
	if got, gerr := s.GetBlockProcessingStatus(ctx, "rb-2"); gerr != nil || got.ReconciledAt != nil {
		t.Fatalf("resurrected row must stay clean, got %+v err=%v", got, gerr)
	}
	// …and a zero generation only requires the row to still be orphaned.
	stamped, err = s.MarkBlockReconciled(ctx, "rb-1", time.Time{}, t0.Add(5*time.Minute))
	if err != nil || !stamped {
		t.Fatalf("zero-generation stamp on an orphaned row must apply, got stamped=%v err=%v", stamped, err)
	}
	if rows, err = s.ListOrphanedBlocksToReconcile(ctx, 10); err != nil || len(rows) != 0 {
		t.Fatalf("queue must be empty after the stamp, got %v err=%v", hashesOf(rows), err)
	}
}

// TestListOrphanedBlocksToReconcile_PrioritizesReanchorable pins the
// work-queue prioritization: an orphan whose active (canonical) block at the
// same height already has a stored BUMP — so the reconciler can re-anchor it
// right now — surfaces AHEAD of orphans whose canonical block has no BUMP,
// even when it was orphaned more recently. Within the un-re-anchorable group
// the original oldest-orphaned_at ordering is preserved. A BUMP stored for the
// ORPHAN's own hash (not the active block) must NOT make it re-anchorable.
func TestListOrphanedBlocksToReconcile_PrioritizesReanchorable(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	t0 := time.Unix(1700000500, 0).UTC()

	// Three un-re-anchorable competitions: the active block at each height has
	// NO stored BUMP. Orphaned oldest→newest across heights 100/101/102.
	for i, h := range []uint64{100, 101, 102} {
		active := "act-" + string(rune('A'+i))
		orphan := "orph-" + string(rune('A'+i))
		if err := s.UpsertBlockHeaderSeen(ctx, active, h, t0); err != nil {
			t.Fatalf("seed active %s: %v", active, err)
		}
		if err := s.UpsertBlockHeaderSeen(ctx, orphan, h, t0); err != nil {
			t.Fatalf("seed orphan %s: %v", orphan, err)
		}
		if _, err := s.MarkBlocksOrphaned(ctx, []string{orphan}, t0.Add(time.Duration(i+1)*time.Minute)); err != nil {
			t.Fatalf("orphan %s: %v", orphan, err)
		}
	}
	// A BUMP stored for the ORPHAN's own hash (orph-A) must not count — only
	// the active block's BUMP makes a height re-anchorable.
	if err := s.InsertBUMP(ctx, "orph-A", 100, []byte{0x01}); err != nil {
		t.Fatalf("InsertBUMP orph-A: %v", err)
	}

	// One re-anchorable competition at height 200: the active block HAS a
	// stored BUMP, but it was orphaned LAST (newest orphaned_at).
	if err := s.UpsertBlockHeaderSeen(ctx, "act-canon", 200, t0); err != nil {
		t.Fatalf("seed act-canon: %v", err)
	}
	if err := s.UpsertBlockHeaderSeen(ctx, "orph-canon", 200, t0); err != nil {
		t.Fatalf("seed orph-canon: %v", err)
	}
	if _, err := s.MarkBlocksOrphaned(ctx, []string{"orph-canon"}, t0.Add(10*time.Minute)); err != nil {
		t.Fatalf("orphan orph-canon: %v", err)
	}
	if err := s.InsertBUMP(ctx, "act-canon", 200, []byte{0xde, 0xad}); err != nil {
		t.Fatalf("InsertBUMP act-canon: %v", err)
	}

	rows, err := s.ListOrphanedBlocksToReconcile(ctx, 10)
	if err != nil {
		t.Fatalf("ListOrphanedBlocksToReconcile: %v", err)
	}
	got := hashesOf(rows)
	want := []string{"orph-canon", "orph-A", "orph-B", "orph-C"}
	if len(got) != len(want) {
		t.Fatalf("queue = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("queue = %v, want %v (re-anchorable first, then oldest orphaned_at)", got, want)
		}
	}

	// LIMIT still applies after prioritization: the re-anchorable one wins the
	// single slot even though it is the newest orphan.
	rows, err = s.ListOrphanedBlocksToReconcile(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].BlockHash != "orph-canon" {
		t.Fatalf("limit=1 queue = %v, want [orph-canon]", hashesOf(rows))
	}
}

// TestGetStatus_EnrichesOrphanedProofPaths builds a real compound BUMP for
// the orphaned block so GetStatus can re-derive the historical anchor's
// minimal path at read time; the extracted path must parse and compute the
// orphaned block's root. Once the BUMP is deleted the entry is served
// without a path (best-effort contract).
func TestGetStatus_EnrichesOrphanedProofPaths(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	const (
		blockA = "000000000000000000000000000000000000000000000000000000000000aaaa"
		blockB = "000000000000000000000000000000000000000000000000000000000000bbbb"
	)
	blk, err := synthblock.Build(4, 900010)
	if err != nil {
		t.Fatalf("synthblock.Build: %v", err)
	}
	txid := blk.Txids[0]

	if _, _, seedErr := s.GetOrInsertStatus(ctx, &models.TransactionStatus{
		TxID: txid, Status: models.StatusSeenOnNetwork, Timestamp: time.Now(),
	}); seedErr != nil {
		t.Fatalf("seed: %v", seedErr)
	}
	// Mine into blockA (whose compound BUMP is retained), then re-anchor to
	// blockB so blockA lands in the orphaned-anchor history.
	if _, _, mineErr := s.SetMinedByTxIDs(ctx, blockA, 900010, []string{txid}, false); mineErr != nil {
		t.Fatalf("mine @A: %v", mineErr)
	}
	if insErr := s.InsertBUMP(ctx, blockA, 900010, blk.BumpBytes); insErr != nil {
		t.Fatalf("InsertBUMP: %v", insErr)
	}
	if _, _, mineBErr := s.SetMinedByTxIDs(ctx, blockB, 900010, []string{txid}, false); mineBErr != nil {
		t.Fatalf("re-anchor @B: %v", mineBErr)
	}

	got, err := s.GetStatus(ctx, txid)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.OrphanedProofs) != 1 || got.OrphanedProofs[0].BlockHash != blockA {
		t.Fatalf("OrphanedProofs = %+v, want one entry for blockA", got.OrphanedProofs)
	}
	path := got.OrphanedProofs[0].MerklePath
	if len(path) == 0 {
		t.Fatal("historical anchor's MerklePath not enriched from retained BUMP")
	}
	// The path must parse (NewMerklePathFromBinary) and compute the orphaned
	// block's merkle root for this txid.
	if verErr := synthblock.VerifyMerklePath(path, txid, blk.Root); verErr != nil {
		t.Fatalf("orphaned proof does not verify: %v", verErr)
	}

	// Best-effort: once blockA's BUMP is gone the entry is served without a
	// path rather than failing the read.
	if delErr := s.DeleteBUMPByBlockHash(ctx, blockA); delErr != nil {
		t.Fatalf("DeleteBUMPByBlockHash: %v", delErr)
	}
	got, err = s.GetStatus(ctx, txid)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.OrphanedProofs) != 1 {
		t.Fatalf("history lost after BUMP delete: %+v", got.OrphanedProofs)
	}
	if len(got.OrphanedProofs[0].MerklePath) != 0 {
		t.Errorf("entry must be served without a path once the BUMP is deleted, got %x",
			got.OrphanedProofs[0].MerklePath)
	}
}

// TestMarkBlocksOrphaned_ReorphanRequeuesAndCountsTransitions pins the two
// contract points the reconciler queue depends on (issue #339 review):
//
//  1. Re-orphaning a row that was already reconciled CLEARS reconciled_at,
//     so it re-enters `status='orphaned' AND reconciled_at IS NULL`. Leaving
//     the old stamp would strand the block: the old stamp describes the old
//     generation, and nothing else puts an already-orphaned row back on the
//     queue.
//  2. The returned count is applied status TRANSITIONS — a hash with no row
//     and a row that was already orphaned are both written/skipped without
//     being counted, which is what the block-status metric reports.
func TestMarkBlocksOrphaned_ReorphanRequeuesAndCountsTransitions(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	t0 := time.Unix(1700000700, 0).UTC()

	if err := s.UpsertBlockHeaderSeen(ctx, "rq-1", 800, t0); err != nil {
		t.Fatalf("seed: %v", err)
	}

	// First orphaning: one real transition, plus a hash with no row at all.
	n, err := s.MarkBlocksOrphaned(ctx, []string{"rq-1", "rq-missing"}, t0.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("transitions = %d, want 1 (a hash with no row is not a transition)", n)
	}
	ok, err := s.MarkBlockReconciled(ctx, "rq-1", t0.Add(time.Minute), t0.Add(2*time.Minute))
	if err != nil || !ok {
		t.Fatalf("MarkBlockReconciled: ok=%v err=%v", ok, err)
	}
	if rows, lErr := s.ListOrphanedBlocksToReconcile(ctx, 10); lErr != nil || len(rows) != 0 {
		t.Fatalf("reconciled row must leave the queue, got %v err=%v", hashesOf(rows), lErr)
	}

	// Re-orphaned by a later reorg: already orphaned, so not a transition,
	// but the stamp must clear so the new generation is reconciled.
	n, err = s.MarkBlocksOrphaned(ctx, []string{"rq-1"}, t0.Add(3*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("transitions = %d, want 0 (the row was already orphaned)", n)
	}
	row, err := s.GetBlockProcessingStatus(ctx, "rq-1")
	if err != nil {
		t.Fatalf("GetBlockProcessingStatus: %v", err)
	}
	if row.ReconciledAt != nil {
		t.Fatalf("re-orphaning must clear reconciled_at, got %v", row.ReconciledAt)
	}
	if row.OrphanedAt == nil || !row.OrphanedAt.Equal(t0.Add(3*time.Minute)) {
		t.Fatalf("re-orphaning must stamp the new generation, got %v", row.OrphanedAt)
	}
	rows, err := s.ListOrphanedBlocksToReconcile(ctx, 10)
	if err != nil || len(rows) != 1 || rows[0].BlockHash != "rq-1" {
		t.Fatalf("re-orphaned row must re-enter the queue, got %v err=%v", hashesOf(rows), err)
	}

	// The stale generation cannot stamp the new one.
	stale, err := s.MarkBlockReconciled(ctx, "rq-1", t0.Add(time.Minute), t0.Add(4*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if stale {
		t.Fatal("a stamp carrying the OLD generation must not apply")
	}
}

// cancelAfterCalls is a context whose Err reports Canceled from its n-th
// call on. The store only ever consults ctx.Err (its pebble operations take
// no context), so this pins exactly where in a batch a cancellation is
// noticed. Single-goroutine use only.
type cancelAfterCalls struct {
	context.Context //nolint:containedctx // test double: a context whose Err is scripted

	calls, n int
}

func (c *cancelAfterCalls) Err() error {
	c.calls++
	if c.calls >= c.n {
		return context.Canceled
	}
	return nil
}

// TestMarkBlocksOrphaned_CancelledContextStopsMidBatch: the reconciler's
// lease heartbeat cancels the context mid-batch when the lease is lost, and
// every row written after that overlaps the new holder's pass. The loop must
// notice before each row, return the rows that landed alongside
// context.Canceled, and leave the rest untouched. MarkBlocksParked is held
// to the same rule.
func TestMarkBlocksOrphaned_CancelledContextStopsMidBatch(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	t0 := time.Unix(1700001100, 0).UTC()
	hashes := []string{"cc-a", "cc-b", "cc-c"}
	for i, h := range hashes {
		if err := s.UpsertBlockHeaderSeen(ctx, h, uint64(900+i), t0); err != nil {
			t.Fatalf("seed %s: %v", h, err)
		}
	}

	// Err calls: 1 = the entry check, 2 = before row a, 3 = before row b.
	cctx := &cancelAfterCalls{Context: ctx, n: 3}
	n, err := s.MarkBlocksOrphaned(cctx, hashes, t0.Add(time.Minute))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if n != 1 {
		t.Fatalf("transitions = %d, want 1 (only the row written before the cancellation)", n)
	}
	for _, h := range hashes {
		got, gerr := s.GetBlockProcessingStatus(ctx, h)
		if gerr != nil {
			t.Fatal(gerr)
		}
		want := models.BlockStatusActive
		if h == "cc-a" {
			want = models.BlockStatusOrphaned
		}
		if got.Status != want {
			t.Fatalf("%s: status = %s, want %s", h, got.Status, want)
		}
	}

	pctx := &cancelAfterCalls{Context: ctx, n: 3}
	if perr := s.MarkBlocksParked(pctx, []string{"cc-b", "cc-c"}); !errors.Is(perr, context.Canceled) {
		t.Fatalf("MarkBlocksParked err = %v, want context.Canceled", perr)
	}
	if got, _ := s.GetBlockProcessingStatus(ctx, "cc-b"); got.Status != models.BlockStatusParked {
		t.Fatalf("cc-b: status = %s, want parked (written before the cancellation)", got.Status)
	}
	if got, _ := s.GetBlockProcessingStatus(ctx, "cc-c"); got.Status != models.BlockStatusActive {
		t.Fatalf("cc-c: status = %s, want active (untouched after the cancellation)", got.Status)
	}
}
