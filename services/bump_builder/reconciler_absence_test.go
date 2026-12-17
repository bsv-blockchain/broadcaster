package bump_builder

import (
	"context"
	"testing"
	"time"

	"github.com/bsv-blockchain/broadcaster/config"
	"github.com/bsv-blockchain/broadcaster/models"
	"github.com/bsv-blockchain/broadcaster/store"
)

// absenceFixture is an orphan at height 10 holding txids. The canonical
// block C at 10 has no stored BUMP; the next canonical block N at 11 has
// one, built from other txs. The reconciler is wired to a merkleTTLStub, so
// the orphan's txs must be re-watched before anything is decided.
func absenceFixture(t *testing.T, maxDefer int, txids ...string) (store.Store, *capturePublisher, *merkleTTLStub, *Reconciler) {
	t.Helper()
	ctx := context.Background()
	st := newPebbleForTest(t)
	pub := &capturePublisher{}
	chain := &stubChaintracks{}
	chain.setHeightHeader(10, headerWithHash(t, recCanonical, 10))
	chain.setHeightHeader(11, headerWithHash(t, recNeighbor, 11))
	seedMined(t, st, recOrphan, 10, txids...)
	_ = st.UpsertBlockHeaderSeen(ctx, recOrphan, 10, time.Now())
	_, _ = st.MarkBlocksOrphaned(ctx, []string{recOrphan}, time.Now())
	if err := st.InsertBUMP(ctx, recNeighbor, 11, makeCompoundForTest(t, 11, recBOnly)); err != nil {
		t.Fatalf("seed neighbor BUMP: %v", err)
	}
	merkle := newMerkleTTLStub(t)
	r := newTestReconciler(st, pub, chain, func(c *config.ReconcilerConfig) { c.MaxDeferAttempts = maxDefer })
	r.publisher = pub
	withMerkleTTLStub(r, merkle)
	return st, pub, merkle, r
}

func revertedEvents(pub *capturePublisher) int {
	pub.mu.Lock()
	defer pub.mu.Unlock()
	n := 0
	for _, ev := range pub.bulks {
		if ev.Status == models.StatusSeenOnNetwork && ev.ExtraInfo == models.ExtraInfoReorgUnmined {
			n += len(ev.TxIDs)
		}
	}
	return n
}

// TestReconciler_EmptyWinnerProvenAbsentReverts is testnet 1773592
// (arcade-v2-testnet-us-1, 2026-12-08): the winner …f58b held none of the
// orphan …3cdb's txs, so it never had a BUMP, and nothing re-mined them. The
// pass used to defer to the cap and park, leaving them MINED against the
// orphan — and its merkle path on GET /tx — for good. Now the winner's and
// the next block's verified contents prove the txs are in neither, so they
// revert to SEEN_ON_NETWORK (reorg_unmined) on the first pass after the
// re-watch, with no wait for a BUMP that will never come.
func TestReconciler_EmptyWinnerProvenAbsentReverts(t *testing.T) {
	ctx := context.Background()
	st, pub, merkle, r := absenceFixture(t, 3, recShared1, recAOnly)
	inCanonical(r, recCanonical, recShared2) // the winner's own, untracked txs
	inCanonical(r, recNeighbor, recBOnly)

	r.tick(ctx)
	if rows, _ := st.ListOrphanedBlocksToReconcile(ctx, 10); len(rows) != 0 {
		t.Fatalf("the orphan must be reconciled in one pass, got %d queued rows", len(rows))
	}
	for _, id := range []string{recShared1, recAOnly} {
		if got := statusOf(t, st, id); got.Status != models.StatusSeenOnNetwork {
			t.Errorf("tx %s: want SEEN_ON_NETWORK, got %s@%s", id, got.Status, got.BlockHash)
		}
		if n := merkle.watchCount(id); n != 1 {
			t.Errorf("tx %s: want it re-watched before the revert, got %d /watch", id, n)
		}
	}
	if n := revertedEvents(pub); n != 2 {
		t.Errorf("want a reorg_unmined event for both txs, got %d", n)
	}
	if got := merkle.reprocessed(); len(got) != 0 {
		t.Errorf("nothing to rebuild when the txs are proven absent, got /reprocess %v", got)
	}
}

// TestReconciler_TxInChildWithoutItsBUMPIsNotReverted is review P0 #2 on
// #465: an empty winner says nothing about the next block. N at 11 holds the
// tx, but its BUMP was built while the orphan's registrations had lapsed,
// so the neighborhood walk cannot claim it. The proof finds it in N's
// contents: the pass asks merkle-service to redeliver N and waits, and at
// the cap parks — never reverts a mined tx.
func TestReconciler_TxInChildWithoutItsBUMPIsNotReverted(t *testing.T) {
	ctx := context.Background()
	st, pub, merkle, r := absenceFixture(t, 2, recRebin)
	inCanonical(r, recNeighbor, recBOnly, recRebin)

	for range 3 { // defer 1/2, defer 2/2, park
		r.tick(ctx)
	}
	if got := statusOf(t, st, recRebin); got.Status != models.StatusMined || got.BlockHash != recOrphan {
		t.Fatalf("a tx mined in the child must not be reverted, got %s@%s", got.Status, got.BlockHash)
	}
	if n := revertedEvents(pub); n != 0 {
		t.Errorf("no reorg_unmined event for a mined tx, got %d", n)
	}
	got := merkle.reprocessed()
	if len(got) < 2 || got[0] != recNeighbor {
		t.Errorf("the child must be redelivered once per pass, got /reprocess %v", got)
	}
}

// TestReconciler_UnprovableContentsParks is review P0 #1 on #465: nothing
// short of the block's verified contents licenses a revert. When a canonical
// block cannot be read and proven (every DataHub down, or serving data that
// does not hash to the header), the pass waits and then parks, leaving the
// tx MINED@orphan, exactly as before this change.
func TestReconciler_UnprovableContentsParks(t *testing.T) {
	ctx := context.Background()
	st, pub, _, r := absenceFixture(t, 2, recShared1)
	r.contents.(*fakeContents).setFail(recCanonical, true)

	for range 3 {
		r.tick(ctx)
	}
	if rows, _ := st.ListOrphanedBlocksToReconcile(ctx, 10); len(rows) != 0 {
		t.Fatalf("the orphan must park at the cap, got %d queued rows", len(rows))
	}
	if got := statusOf(t, st, recShared1); got.Status != models.StatusMined || got.BlockHash != recOrphan {
		t.Errorf("an unproven tx must stay parked MINED@orphan, got %s@%s", got.Status, got.BlockHash)
	}
	if n := revertedEvents(pub); n != 0 {
		t.Errorf("no reorg_unmined event without a proof, got %d", n)
	}
}

// TestReconciler_NoRevertUntilEveryTxRewatched is review P1 #2 on #465. The
// proof covers the chain up to now; a reverted tx relies on its re-watch to
// be reported when it is mined later. So while one of the orphan's
// registrations keeps failing — past the hold cap, when the pass goes on —
// a proof of absence must not revert anything; once the last registration
// lands, the next pass does.
func TestReconciler_NoRevertUntilEveryTxRewatched(t *testing.T) {
	ctx := context.Background()
	st, _, merkle, r := absenceFixture(t, 5, recShared1, recAOnly)

	merkle.setFailTx(recAOnly, true)
	for range 6 { // 5 holds, then a pass past the hold cap
		r.tick(ctx)
	}
	for _, id := range []string{recShared1, recAOnly} {
		if got := statusOf(t, st, id); got.Status != models.StatusMined {
			t.Fatalf("tx %s reverted while %s was not re-watched: %s", id, recAOnly, got.Status)
		}
	}
	if rows, _ := st.ListOrphanedBlocksToReconcile(ctx, 10); len(rows) != 1 {
		t.Fatalf("the orphan must stay queued, got %d rows", len(rows))
	}

	merkle.setFailTx(recAOnly, false)
	r.tick(ctx)
	for _, id := range []string{recShared1, recAOnly} {
		if got := statusOf(t, st, id); got.Status != models.StatusSeenOnNetwork {
			t.Errorf("tx %s: once every tx is re-watched the proof reverts it, got %s", id, got.Status)
		}
	}
}
