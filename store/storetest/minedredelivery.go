package storetest

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/bsv-blockchain/broadcaster/models"
)

// MinedRedeliveryBackend is the slice of store.Store the mined-redelivery
// suite drives.
type MinedRedeliveryBackend interface {
	GetOrInsertStatus(ctx context.Context, status *models.TransactionStatus) (*models.TransactionStatus, bool, error)
	GetStatus(ctx context.Context, txid string) (*models.TransactionStatus, error)
	SetMinedByTxIDs(ctx context.Context, blockHash string, blockHeight uint64, txids []string, onlyChanged bool) ([]*models.TransactionStatus, []*models.TransactionStatus, error)
	ClearRetryState(ctx context.Context, txid string, finalStatus models.Status, extraInfo string) error
}

// RunMinedRedeliverySuite asserts the onlyChanged contract of SetMinedByTxIDs:
// a redelivered BLOCK_PROCESSED leaves rows already MINED on that block and
// height untouched — their timestamp is the SSE Last-Event-ID domain, and
// moving it without an event replays those rows on the next reconnect — while
// every row that actually changes is still written.
//
// Txids and block hashes carry a per-run prefix, so the suite is safe in a
// namespace shared with other integration tests.
func RunMinedRedeliverySuite(t *testing.T, newBackend func(t *testing.T) MinedRedeliveryBackend) {
	t.Helper()
	b := newBackend(t)
	ctx := context.Background()

	base := time.Now().UnixNano()
	newTxid := func(tag byte) string { return fmt.Sprintf("%048x%016x", base, tag) }
	blockA := fmt.Sprintf("%056x%08x", base, 0xa)
	blockB := fmt.Sprintf("%056x%08x", base, 0xb)

	get := func(t *testing.T, txid string) *models.TransactionStatus {
		t.Helper()
		row, err := b.GetStatus(ctx, txid)
		if err != nil || row == nil {
			t.Fatalf("GetStatus %s: %v (nil=%v)", txid, err, row == nil)
		}
		return row
	}
	// mine inserts a SEEN row and mines it on blockA at height 10. The pause
	// after it lets a later re-stamp show up on millisecond-resolution stores.
	mine := func(t *testing.T, txid string) *models.TransactionStatus {
		t.Helper()
		if _, _, err := b.GetOrInsertStatus(ctx, &models.TransactionStatus{TxID: txid, Status: models.StatusSeenOnNetwork, Timestamp: time.Now()}); err != nil {
			t.Fatalf("insert: %v", err)
		}
		if _, mined, err := b.SetMinedByTxIDs(ctx, blockA, 10, []string{txid}, false); err != nil || len(mined) != 1 {
			t.Fatalf("first mine: %d rows, %v", len(mined), err)
		}
		time.Sleep(5 * time.Millisecond)
		return get(t, txid)
	}
	redeliver := func(t *testing.T, blockHash string, height uint64, txid string, onlyChanged bool) int {
		t.Helper()
		prevs, mined, err := b.SetMinedByTxIDs(ctx, blockHash, height, []string{txid}, onlyChanged)
		if err != nil {
			t.Fatalf("redelivery: %v", err)
		}
		if len(prevs) != len(mined) {
			t.Fatalf("prevs/mined not parallel: %d vs %d", len(prevs), len(mined))
		}
		return len(mined)
	}
	assertMined := func(t *testing.T, txid, blockHash string, height uint64) *models.TransactionStatus {
		t.Helper()
		row := get(t, txid)
		if row.Status != models.StatusMined || row.BlockHash != blockHash || row.BlockHeight != height {
			t.Fatalf("row = %s on %q@%d, want MINED on %q@%d", row.Status, row.BlockHash, row.BlockHeight, blockHash, height)
		}
		return row
	}

	t.Run("onlyChanged leaves a row mined on the block untouched", func(t *testing.T) {
		txid := newTxid(0xb1)
		first := mine(t, txid)
		if n := redeliver(t, blockA, 10, txid, true); n != 0 {
			t.Fatalf("redelivery reported %d rows, want 0", n)
		}
		if row := assertMined(t, txid, blockA, 10); !row.Timestamp.Equal(first.Timestamp) {
			t.Fatalf("timestamp moved: %v -> %v", first.Timestamp, row.Timestamp)
		}
	})

	t.Run("without onlyChanged the row is re-stamped", func(t *testing.T) {
		txid := newTxid(0xb2)
		first := mine(t, txid)
		if n := redeliver(t, blockA, 10, txid, false); n != 1 {
			t.Fatalf("redelivery reported %d rows, want 1", n)
		}
		if row := assertMined(t, txid, blockA, 10); !row.Timestamp.After(first.Timestamp) {
			t.Fatalf("timestamp not advanced: %v -> %v", first.Timestamp, row.Timestamp)
		}
	})

	t.Run("onlyChanged still re-anchors to another block", func(t *testing.T) {
		txid := newTxid(0xb3)
		mine(t, txid)
		if n := redeliver(t, blockB, 10, txid, true); n != 1 {
			t.Fatalf("re-anchor reported %d rows, want 1", n)
		}
		assertMined(t, txid, blockB, 10)
	})

	t.Run("onlyChanged still repairs the height", func(t *testing.T) {
		txid := newTxid(0xb4)
		mine(t, txid)
		if n := redeliver(t, blockA, 11, txid, true); n != 1 {
			t.Fatalf("height repair reported %d rows, want 1", n)
		}
		assertMined(t, txid, blockA, 11)
	})

	t.Run("onlyChanged re-mines a row a retry give-up took off MINED", func(t *testing.T) {
		// The propagator's give-up (ClearRetryState → REJECTED) can land
		// after the mine; the row keeps its block hash. A redelivery must
		// still bring it back to MINED.
		txid := newTxid(0xb5)
		mine(t, txid)
		if err := b.ClearRetryState(ctx, txid, models.StatusRejected, "gave up"); err != nil {
			t.Fatalf("ClearRetryState: %v", err)
		}
		before := get(t, txid)
		if before.Status != models.StatusRejected || before.BlockHash != blockA || before.BlockHeight != 10 {
			t.Fatalf("after give-up: status=%s hash=%s height=%d, want REJECTED on %s at 10",
				before.Status, before.BlockHash, before.BlockHeight, blockA)
		}
		if n := redeliver(t, blockA, 10, txid, true); n != 1 {
			t.Fatalf("redelivery of a REJECTED row reported %d rows, want 1", n)
		}
		assertMined(t, txid, blockA, 10)
	})
}
