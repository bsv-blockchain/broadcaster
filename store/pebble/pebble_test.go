package pebble

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pebbledb "github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/cockroachdb/pebble/vfs/errorfs"

	"github.com/bsv-blockchain/broadcaster/config"
	"github.com/bsv-blockchain/broadcaster/models"
	"github.com/bsv-blockchain/broadcaster/store"
)

func newTestStore(t *testing.T) *Store {
	t.Helper()
	dir := t.TempDir()
	s, err := New(config.Pebble{
		Path:                  dir,
		MemTableSizeMB:        4,
		L0CompactionThreshold: 2,
		SyncWrites:            false,
	})
	if err != nil {
		t.Fatalf("open pebble: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func TestGetOrInsertStatus_InsertsNew(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	in := &models.TransactionStatus{TxID: "abc", Status: models.StatusReceived}
	got, inserted, err := s.GetOrInsertStatus(ctx, in)
	if err != nil {
		t.Fatalf("GetOrInsertStatus: %v", err)
	}
	if !inserted {
		t.Fatal("expected inserted=true for new txid")
	}
	if got.TxID != "abc" || got.Status != models.StatusReceived {
		t.Fatalf("unexpected status: %+v", got)
	}
}

func TestGetOrInsertStatus_ReturnsExisting(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	first := &models.TransactionStatus{TxID: "abc", Status: models.StatusReceived}
	_, inserted, err := s.GetOrInsertStatus(ctx, first)
	if err != nil || !inserted {
		t.Fatalf("first insert: inserted=%v err=%v", inserted, err)
	}

	second := &models.TransactionStatus{TxID: "abc", Status: models.StatusSentToNetwork}
	got, inserted, err := s.GetOrInsertStatus(ctx, second)
	if err != nil {
		t.Fatal(err)
	}
	if inserted {
		t.Fatal("expected inserted=false for existing txid")
	}
	if got.Status != models.StatusReceived {
		t.Fatalf("expected existing status RECEIVED, got %s", got.Status)
	}
}

// TestGetOrInsertStatus_ConcurrentRace verifies that N goroutines inserting
// the same txid collapse to a single insert — proving the per-txid mutex
// actually serializes read-modify-write.
func TestGetOrInsertStatus_ConcurrentRace(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	const N = 100
	var wg sync.WaitGroup
	var insertedCount int64
	var mu sync.Mutex

	wg.Add(N)
	for i := 0; i < N; i++ {
		go func() {
			defer wg.Done()
			_, ok, err := s.GetOrInsertStatus(ctx, &models.TransactionStatus{
				TxID: "racey", Status: models.StatusReceived,
			})
			if err != nil {
				t.Errorf("concurrent insert: %v", err)
				return
			}
			if ok {
				mu.Lock()
				insertedCount++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	if insertedCount != 1 {
		t.Fatalf("expected exactly 1 successful insert, got %d", insertedCount)
	}
}

func TestUpdateStatus_ClearsOldStatusIndex(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	// Seed with RECEIVED then transition to SENT_TO_NETWORK.
	txid := "tx1"
	if _, _, err := s.GetOrInsertStatus(ctx, &models.TransactionStatus{TxID: txid, Status: models.StatusReceived}); err != nil {
		t.Fatal(err)
	}
	if err := s.UpdateStatus(ctx, &models.TransactionStatus{
		TxID: txid, Status: models.StatusSentToNetwork, Timestamp: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}

	// The RECEIVED index entry should no longer resolve to this txid.
	got, err := s.GetStatus(ctx, txid)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != models.StatusSentToNetwork {
		t.Fatalf("expected SENT_TO_NETWORK, got %s", got.Status)
	}

	// Manually verify no ghost index entry by scanning RECEIVED index.
	v, closer, err := s.db.Get(idxTxStatusKey(string(models.StatusReceived), txid))
	if err == nil {
		_ = closer.Close()
		t.Fatal("old status index entry was not cleaned up — ghost row risk")
	}
	_ = v
}

// TestUpdateStatus_TerminalNotOverwritten is the regression for F-003 (#61):
// once a tx is in a strictly-terminal status (MINED, IMMUTABLE,
// DOUBLE_SPEND_ATTEMPTED), a later lower-priority UpdateStatus call (e.g. a
// stray SEEN_ON_NETWORK callback) must be a silent no-op rather than a clobber.
// REJECTED is covered separately in TestUpdateStatus_RejectedRecovery — it
// blocks regressions to pre-broadcast states but allows forward recovery to
// ACCEPTED_BY_NETWORK / SEEN_ON_NETWORK / SEEN_MULTIPLE_NODES so a late peer
// acceptance can correct an earlier rejection.
func TestUpdateStatus_TerminalNotOverwritten(t *testing.T) {
	terminals := []models.Status{
		models.StatusMined,
		models.StatusImmutable,
		models.StatusDoubleSpendAttempted,
	}
	regressions := []models.Status{
		models.StatusSeenOnNetwork,
		models.StatusSeenMultipleNodes,
		models.StatusSentToNetwork,
		models.StatusPendingRetry,
	}
	for _, terminal := range terminals {
		for _, regression := range regressions {
			name := string(terminal) + "_then_" + string(regression)
			t.Run(name, func(t *testing.T) {
				s := newTestStore(t)
				ctx := context.Background()
				txid := "tx-" + name

				// Seed a row in the terminal state.
				if _, _, err := s.GetOrInsertStatus(ctx, &models.TransactionStatus{
					TxID: txid, Status: models.StatusReceived,
				}); err != nil {
					t.Fatal(err)
				}
				if err := s.UpdateStatus(ctx, &models.TransactionStatus{
					TxID: txid, Status: terminal, Timestamp: time.Now(),
				}); err != nil {
					t.Fatalf("seed terminal: %v", err)
				}

				// A late lower-priority callback must not regress the row.
				if err := s.UpdateStatus(ctx, &models.TransactionStatus{
					TxID: txid, Status: regression, Timestamp: time.Now(),
				}); err != nil {
					t.Fatalf("regression update: %v", err)
				}

				got, err := s.GetStatus(ctx, txid)
				if err != nil {
					t.Fatal(err)
				}
				if got.Status != terminal {
					t.Fatalf("terminal status %s was overwritten by %s (got %s)",
						terminal, regression, got.Status)
				}
			})
		}
	}
}

// TestUpdateStatusReturning_SkipIsNotApplied pins the applied-result
// contract. A lattice skip must not hand back the blocking row: a non-nil
// previous row means this call wrote the requested transition.
func TestUpdateStatusReturning_SkipIsNotApplied(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	const txid = "tx-returning-skip"

	if _, _, err := s.GetOrInsertStatus(ctx, &models.TransactionStatus{
		TxID: txid, Status: models.StatusAcceptedByNetwork, Timestamp: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.UpdateStatus(ctx, &models.TransactionStatus{
		TxID: txid, Status: models.StatusMined, BlockHash: "blk", BlockHeight: 9, Timestamp: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}

	prev, err := s.UpdateStatusReturning(ctx, &models.TransactionStatus{
		TxID: txid, Status: models.StatusSeenOnNetwork, Timestamp: time.Now(),
	})
	if err != nil {
		t.Fatalf("lattice skip must not be an error, got %v", err)
	}
	if prev.Prev != nil {
		t.Fatalf("lattice skip returned applied prev %+v", prev.Prev)
	}
	if prev.Current == nil || prev.Current.Status != models.StatusMined {
		t.Fatalf("known skip current = %+v, want MINED", prev.Current)
	}
	got, err := s.GetStatus(ctx, txid)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != models.StatusMined {
		t.Fatalf("status = %s, want MINED", got.Status)
	}
}

func TestUpdateStatusReturning_AppliedReturnsPrevious(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	const txid = "tx-returning-applied"

	if _, _, err := s.GetOrInsertStatus(ctx, &models.TransactionStatus{
		TxID: txid, Status: models.StatusAcceptedByNetwork, Timestamp: time.Now().Add(-time.Second),
	}); err != nil {
		t.Fatal(err)
	}
	prev, err := s.UpdateStatusReturning(ctx, &models.TransactionStatus{
		TxID: txid, Status: models.StatusSeenOnNetwork, Timestamp: time.Now(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if prev.Prev == nil || prev.Prev.Status != models.StatusAcceptedByNetwork {
		t.Fatalf("prev = %+v, want ACCEPTED_BY_NETWORK", prev.Prev)
	}
	if prev.Current != nil {
		t.Fatalf("applied write must not also report a skip: %+v", prev.Current)
	}
	got, err := s.GetStatus(ctx, txid)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != models.StatusSeenOnNetwork {
		t.Fatalf("status = %s, want SEEN_ON_NETWORK", got.Status)
	}
}

// TestUpdateStatus_RejectedRecovery pins REJECTED's partial-terminal behavior
// at the store layer: forward recovery (ACCEPTED_BY_NETWORK / SEEN_ON_NETWORK
// / SEEN_MULTIPLE_NODES) is allowed so a late callback from a peer that did
// accept the tx can correct the status, but regressions to pre-broadcast or
// retry states must still be silently dropped.
func TestUpdateStatus_RejectedRecovery(t *testing.T) {
	allowedForward := []models.Status{
		models.StatusAcceptedByNetwork,
		models.StatusSeenOnNetwork,
		models.StatusSeenMultipleNodes,
	}
	blockedRegressions := []models.Status{
		models.StatusSentToNetwork,
		models.StatusPendingRetry,
	}
	for _, next := range allowedForward {
		t.Run("REJECTED_then_"+string(next), func(t *testing.T) {
			s := newTestStore(t)
			ctx := context.Background()
			txid := "tx-rejrec-" + string(next)

			if _, _, err := s.GetOrInsertStatus(ctx, &models.TransactionStatus{
				TxID: txid, Status: models.StatusReceived,
			}); err != nil {
				t.Fatal(err)
			}
			if err := s.UpdateStatus(ctx, &models.TransactionStatus{
				TxID: txid, Status: models.StatusRejected, Timestamp: time.Now(),
			}); err != nil {
				t.Fatalf("seed REJECTED: %v", err)
			}
			if err := s.UpdateStatus(ctx, &models.TransactionStatus{
				TxID: txid, Status: next, Timestamp: time.Now(),
			}); err != nil {
				t.Fatalf("forward update: %v", err)
			}
			got, err := s.GetStatus(ctx, txid)
			if err != nil {
				t.Fatal(err)
			}
			if got.Status != next {
				t.Fatalf("REJECTED → %s wrongly dropped (got %s)", next, got.Status)
			}
		})
	}
	for _, next := range blockedRegressions {
		t.Run("REJECTED_then_"+string(next)+"_blocked", func(t *testing.T) {
			s := newTestStore(t)
			ctx := context.Background()
			txid := "tx-rejblk-" + string(next)

			if _, _, err := s.GetOrInsertStatus(ctx, &models.TransactionStatus{
				TxID: txid, Status: models.StatusReceived,
			}); err != nil {
				t.Fatal(err)
			}
			if err := s.UpdateStatus(ctx, &models.TransactionStatus{
				TxID: txid, Status: models.StatusRejected, Timestamp: time.Now(),
			}); err != nil {
				t.Fatalf("seed REJECTED: %v", err)
			}
			if err := s.UpdateStatus(ctx, &models.TransactionStatus{
				TxID: txid, Status: next, Timestamp: time.Now(),
			}); err != nil {
				t.Fatalf("regression update: %v", err)
			}
			got, err := s.GetStatus(ctx, txid)
			if err != nil {
				t.Fatal(err)
			}
			if got.Status != models.StatusRejected {
				t.Fatalf("REJECTED was overwritten by %s (got %s)", next, got.Status)
			}
		})
	}
}

// TestUpdateStatus_UnknownTxidReturnsErrNotFound is the regression for F-033
// (#91): UpdateStatus on a txid that has no existing row must return
// store.ErrNotFound and must NOT create a phantom record. Previously,
// callbacks pointing at unknown txids could synthesize bogus rows in the
// store, turning the callback endpoint into a write-anywhere primitive.
func TestUpdateStatus_UnknownTxidReturnsErrNotFound(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	txid := "ghost-tx"

	err := s.UpdateStatus(ctx, &models.TransactionStatus{
		TxID:      txid,
		Status:    models.StatusSeenOnNetwork,
		Timestamp: time.Now(),
	})
	if !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected store.ErrNotFound for unknown txid, got %v", err)
	}

	// And critically: no phantom row was created.
	got, gerr := s.GetStatus(ctx, txid)
	if gerr != nil {
		t.Fatalf("GetStatus after rejected update: %v", gerr)
	}
	if got != nil {
		t.Fatalf("expected nil status for ghost txid, got %+v", got)
	}

	// The status index must also be empty — i.e. no idx:tx:status:SEEN_ON_NETWORK:ghost-tx.
	v, closer, gErr := s.db.Get(idxTxStatusKey(string(models.StatusSeenOnNetwork), txid))
	if gErr == nil {
		_ = closer.Close()
		t.Fatalf("phantom secondary index entry was written for ghost txid: %x", v)
	}
}

// TestUpdateStatus_ExistingTxidStillWorks is the regression for the happy
// path: the F-033 guard must not break legitimate updates against rows that
// were created via GetOrInsertStatus.
func TestUpdateStatus_ExistingTxidStillWorks(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	txid := "real-tx"

	if _, _, err := s.GetOrInsertStatus(ctx, &models.TransactionStatus{
		TxID: txid, Status: models.StatusReceived,
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}

	if err := s.UpdateStatus(ctx, &models.TransactionStatus{
		TxID:      txid,
		Status:    models.StatusSeenOnNetwork,
		Timestamp: time.Now(),
	}); err != nil {
		t.Fatalf("UpdateStatus on existing row: %v", err)
	}

	got, err := s.GetStatus(ctx, txid)
	if err != nil {
		t.Fatal(err)
	}
	if got == nil || got.Status != models.StatusSeenOnNetwork {
		t.Fatalf("expected SEEN_ON_NETWORK, got %+v", got)
	}
}

// TestUpdateStatus_ForwardTransitionsStillWork sanity-checks that the lattice
// guard does not break legitimate forward transitions.
func TestUpdateStatus_ForwardTransitionsStillWork(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	txid := "tx-forward"

	if _, _, err := s.GetOrInsertStatus(ctx, &models.TransactionStatus{
		TxID: txid, Status: models.StatusReceived,
	}); err != nil {
		t.Fatal(err)
	}
	for _, st := range []models.Status{
		models.StatusSentToNetwork,
		models.StatusAcceptedByNetwork,
		models.StatusSeenOnNetwork,
		models.StatusSeenMultipleNodes,
		models.StatusMined,
		models.StatusImmutable,
	} {
		if err := s.UpdateStatus(ctx, &models.TransactionStatus{
			TxID: txid, Status: st, Timestamp: time.Now(),
		}); err != nil {
			t.Fatalf("forward transition to %s: %v", st, err)
		}
		got, err := s.GetStatus(ctx, txid)
		if err != nil {
			t.Fatal(err)
		}
		if got.Status != st {
			t.Fatalf("forward transition lost: expected %s, got %s", st, got.Status)
		}
	}
}

func TestPendingRetryLifecycle(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	txid := "retry-tx"
	rawTx := []byte{0x01, 0x02}
	nextRetry := time.Now().Add(-time.Second) // already due

	// Seed the row first.
	if _, _, err := s.GetOrInsertStatus(ctx, &models.TransactionStatus{TxID: txid, Status: models.StatusReceived}); err != nil {
		t.Fatal(err)
	}

	n, err := s.BumpRetryCount(ctx, txid)
	if err != nil || n != 1 {
		t.Fatalf("BumpRetryCount: n=%d err=%v", n, err)
	}

	if sErr := s.SetPendingRetryFields(ctx, txid, rawTx, nextRetry, ""); sErr != nil {
		t.Fatal(sErr)
	}

	ready, err := s.GetReadyRetries(ctx, time.Now(), 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(ready) != 1 || ready[0].TxID != txid {
		t.Fatalf("GetReadyRetries: %+v", ready)
	}
	if ready[0].RetryCount != 1 {
		t.Fatalf("expected RetryCount=1, got %d", ready[0].RetryCount)
	}

	if cErr := s.ClearRetryState(ctx, txid, models.StatusRejected, "final"); cErr != nil {
		t.Fatal(cErr)
	}
	ready, err = s.GetReadyRetries(ctx, time.Now(), 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(ready) != 0 {
		t.Fatalf("expected 0 ready retries after clear, got %d", len(ready))
	}
}

func TestGetReadyRetries_SkipsFutureEntries(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	now := time.Now()
	cases := []struct {
		txid    string
		delay   time.Duration
		isReady bool
	}{
		{"past-1", -2 * time.Second, true},
		{"past-2", -time.Second, true},
		{"future-1", time.Hour, false},
	}
	for _, c := range cases {
		if _, _, err := s.GetOrInsertStatus(ctx, &models.TransactionStatus{TxID: c.txid, Status: models.StatusReceived}); err != nil {
			t.Fatal(err)
		}
		if err := s.SetPendingRetryFields(ctx, c.txid, []byte{0xff}, now.Add(c.delay), ""); err != nil {
			t.Fatal(err)
		}
	}

	ready, err := s.GetReadyRetries(ctx, now, 10)
	if err != nil {
		t.Fatal(err)
	}
	gotReady := map[string]bool{}
	for _, r := range ready {
		gotReady[r.TxID] = true
	}
	for _, c := range cases {
		if gotReady[c.txid] != c.isReady {
			t.Errorf("%s: isReady=%v, got=%v", c.txid, c.isReady, gotReady[c.txid])
		}
	}
}

func TestSetStatusByBlockHash_UpdatesAllInBlock(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	blockHash := "bh-1"
	txids := []string{"t1", "t2", "t3"}
	for _, txid := range txids {
		if _, _, err := s.GetOrInsertStatus(ctx, &models.TransactionStatus{
			TxID: txid, Status: models.StatusMined, BlockHash: blockHash, Timestamp: time.Now(),
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Transition to SEEN_ON_NETWORK (reorg path) — block fields should clear.
	updated, err := s.SetStatusByBlockHash(ctx, blockHash, models.StatusSeenOnNetwork)
	if err != nil {
		t.Fatal(err)
	}
	if len(updated) != 3 {
		t.Fatalf("expected 3 updated txids, got %d", len(updated))
	}
	for _, txid := range txids {
		got, _ := s.GetStatus(ctx, txid)
		if got == nil || got.Status != models.StatusSeenOnNetwork {
			t.Errorf("%s: expected SEEN_ON_NETWORK, got %+v", txid, got)
		}
		if got.BlockHash != "" {
			t.Errorf("%s: expected empty BlockHash after reorg, got %s", txid, got.BlockHash)
		}
	}
}

func TestMarkMerkleRegisteredByTxIDs_UpdatesExistingRows(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	txids := []string{"mr-1", "mr-2", "mr-3"}
	for _, txid := range txids {
		if _, _, err := s.GetOrInsertStatus(ctx, &models.TransactionStatus{
			TxID: txid, Status: models.StatusReceived, Timestamp: time.Now(),
		}); err != nil {
			t.Fatalf("seed %s: %v", txid, err)
		}
	}

	ts := time.Now().Add(-5 * time.Minute)
	if err := s.MarkMerkleRegisteredByTxIDs(ctx, txids, ts); err != nil {
		t.Fatalf("mark: %v", err)
	}

	for _, txid := range txids {
		got, err := s.GetStatus(ctx, txid)
		if err != nil {
			t.Fatalf("GetStatus %s: %v", txid, err)
		}
		if got == nil {
			t.Fatalf("%s: missing after mark", txid)
		}
		if !got.MerkleRegisteredAt.Equal(ts) {
			t.Errorf("%s: MerkleRegisteredAt=%v want %v", txid, got.MerkleRegisteredAt, ts)
		}
	}
}

func TestMarkMerkleRegisteredByTxIDs_SkipsUnknownTxIDs(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	if _, _, err := s.GetOrInsertStatus(ctx, &models.TransactionStatus{
		TxID: "known", Status: models.StatusReceived, Timestamp: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}

	if err := s.MarkMerkleRegisteredByTxIDs(ctx, []string{"known", "ghost-a", "ghost-b"}, time.Now()); err != nil {
		t.Fatalf("mark: %v", err)
	}

	got, _ := s.GetStatus(ctx, "known")
	if got == nil || got.MerkleRegisteredAt.IsZero() {
		t.Errorf("known: MerkleRegisteredAt should be set, got %+v", got)
	}
	for _, txid := range []string{"ghost-a", "ghost-b"} {
		got, _ := s.GetStatus(ctx, txid)
		if got != nil {
			t.Errorf("%s: unknown txid should not have created a row", txid)
		}
	}
}

func TestMarkMerkleRegisteredByTxIDs_RoundTripsThroughIterate(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	if _, _, err := s.GetOrInsertStatus(ctx, &models.TransactionStatus{
		TxID: "iter-1", Status: models.StatusReceived, Timestamp: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}

	ts := time.Now()
	if err := s.MarkMerkleRegisteredByTxIDs(ctx, []string{"iter-1"}, ts); err != nil {
		t.Fatal(err)
	}

	var seen *models.TransactionStatus
	if err := s.IterateStatusesSince(ctx, time.Now().Add(-time.Hour), func(st *models.TransactionStatus) error {
		if st.TxID == "iter-1" {
			seen = st
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if seen == nil {
		t.Fatalf("iter-1 not seen")
	}
	if !seen.MerkleRegisteredAt.Equal(ts) {
		t.Errorf("MerkleRegisteredAt=%v want %v", seen.MerkleRegisteredAt, ts)
	}
}

func TestSubmissions_InsertAndQueryByTxID(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	sub := &models.Submission{
		SubmissionID: "sub-1",
		TxID:         "tx-a",
		CallbackURL:  "https://example.test/cb",
		CreatedAt:    time.Now(),
	}
	if err := s.InsertSubmission(ctx, sub); err != nil {
		t.Fatal(err)
	}
	got, err := s.GetSubmissionsByTxID(ctx, "tx-a")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].SubmissionID != "sub-1" {
		t.Fatalf("GetSubmissionsByTxID: %+v", got)
	}
}

func TestLease_AcquireAndRenew(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	held, err := s.TryAcquireOrRenew(ctx, "reaper", "holder-a", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if held.IsZero() {
		t.Fatal("expected non-zero heldUntil for fresh lease")
	}

	// Same holder can renew.
	renewed, err := s.TryAcquireOrRenew(ctx, "reaper", "holder-a", time.Second)
	if err != nil || renewed.IsZero() {
		t.Fatalf("renew: heldUntil=%v err=%v", renewed, err)
	}

	// Different holder is blocked.
	blocked, err := s.TryAcquireOrRenew(ctx, "reaper", "holder-b", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if !blocked.IsZero() {
		t.Fatal("expected zero heldUntil for contention")
	}
}

// Verify BumpRetryCount returns ErrNotFound for unknown txids so callers can
// distinguish real errors from a row that was cleared concurrently.
func TestBumpRetryCount_UnknownTxID(t *testing.T) {
	s := newTestStore(t)
	_, err := s.BumpRetryCount(context.Background(), "ghost")
	if err == nil {
		t.Fatal("expected error for unknown txid")
	}
	if !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}

func TestDatahubEndpoints_UpsertAndList(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 4, 24, 12, 0, 0, 0, time.UTC)

	in := []store.DatahubEndpoint{
		{URL: "https://a.example", Network: ppNetMainnet, Source: store.DatahubEndpointSourceConfigured, LastSeen: now},
		{URL: "https://b.example", Network: ppNetMainnet, Source: store.DatahubEndpointSourceDiscovered, LastSeen: now.Add(time.Minute)},
	}
	for _, ep := range in {
		if err := s.UpsertDatahubEndpoint(ctx, ep); err != nil {
			t.Fatalf("upsert %s: %v", ep.URL, err)
		}
	}

	out, err := s.ListDatahubEndpoints(ctx, ppNetMainnet)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(out) != 2 {
		t.Fatalf("expected 2 endpoints, got %d: %+v", len(out), out)
	}
	got := map[string]store.DatahubEndpoint{}
	for _, ep := range out {
		got[ep.URL] = ep
	}
	for _, want := range in {
		gotEp, ok := got[want.URL]
		if !ok {
			t.Fatalf("missing endpoint %s", want.URL)
		}
		if gotEp.Network != want.Network {
			t.Errorf("%s network: got %q want %q", want.URL, gotEp.Network, want.Network)
		}
		if gotEp.Source != want.Source {
			t.Errorf("%s source: got %q want %q", want.URL, gotEp.Source, want.Source)
		}
		if !gotEp.LastSeen.Equal(want.LastSeen) {
			t.Errorf("%s last_seen: got %v want %v", want.URL, gotEp.LastSeen, want.LastSeen)
		}
	}
}

// TestDatahubEndpoints_NetworkScoped asserts that List returns only endpoints
// for the requested network. This is the regression for the bug where a
// regtest pod served mainnet URLs left in the store from a prior run.
func TestDatahubEndpoints_NetworkScoped(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 4, 30, 12, 0, 0, 0, time.UTC)

	rows := []store.DatahubEndpoint{
		{URL: "https://main-a.example", Network: ppNetMainnet, Source: store.DatahubEndpointSourceDiscovered, LastSeen: now},
		{URL: "https://main-b.example", Network: ppNetMainnet, Source: store.DatahubEndpointSourceDiscovered, LastSeen: now},
		{URL: "https://regtest-a.example", Network: "regtest", Source: store.DatahubEndpointSourceConfigured, LastSeen: now},
	}
	for _, ep := range rows {
		if err := s.UpsertDatahubEndpoint(ctx, ep); err != nil {
			t.Fatalf("upsert %s: %v", ep.URL, err)
		}
	}

	regtest, err := s.ListDatahubEndpoints(ctx, "regtest")
	if err != nil {
		t.Fatalf("list regtest: %v", err)
	}
	if len(regtest) != 1 || regtest[0].URL != "https://regtest-a.example" {
		t.Fatalf("regtest list: got %+v", regtest)
	}

	mainnet, err := s.ListDatahubEndpoints(ctx, ppNetMainnet)
	if err != nil {
		t.Fatalf("list mainnet: %v", err)
	}
	if len(mainnet) != 2 {
		t.Fatalf("mainnet list: got %d entries, want 2: %+v", len(mainnet), mainnet)
	}

	empty, err := s.ListDatahubEndpoints(ctx, "")
	if err != nil {
		t.Fatalf("list empty: %v", err)
	}
	if len(empty) != 0 {
		t.Fatalf("empty network filter must not match scoped rows: %+v", empty)
	}
}

func TestDatahubEndpoints_UpsertOverwrites(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	t1 := time.Date(2026, 4, 24, 12, 0, 0, 0, time.UTC)
	t2 := t1.Add(time.Hour)

	if err := s.UpsertDatahubEndpoint(ctx, store.DatahubEndpoint{
		URL: "https://a.example", Network: ppNetMainnet, Source: store.DatahubEndpointSourceConfigured, LastSeen: t1,
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.UpsertDatahubEndpoint(ctx, store.DatahubEndpoint{
		URL: "https://a.example", Network: ppNetMainnet, Source: store.DatahubEndpointSourceDiscovered, LastSeen: t2,
	}); err != nil {
		t.Fatal(err)
	}

	out, err := s.ListDatahubEndpoints(ctx, ppNetMainnet)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 1 {
		t.Fatalf("expected 1 endpoint after upsert overwrite, got %d", len(out))
	}
	if out[0].Source != store.DatahubEndpointSourceDiscovered {
		t.Errorf("source not overwritten: %q", out[0].Source)
	}
	if !out[0].LastSeen.Equal(t2) {
		t.Errorf("last_seen not overwritten: got %v want %v", out[0].LastSeen, t2)
	}
}

func TestDatahubEndpoints_RejectsEmptyURL(t *testing.T) {
	s := newTestStore(t)
	err := s.UpsertDatahubEndpoint(context.Background(), store.DatahubEndpoint{
		URL: "", Source: store.DatahubEndpointSourceDiscovered, LastSeen: time.Now(),
	})
	if err == nil {
		t.Fatal("expected error for empty URL")
	}
}

// --- Block processing status ---

func TestBlockProcessing_Upsert_Header_Then_Processed(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	hash := "aa11"
	t0 := time.Unix(1700000000, 0).UTC()
	t1 := t0.Add(2 * time.Second)
	t2 := t0.Add(4 * time.Second)

	if err := s.UpsertBlockHeaderSeen(ctx, hash, 100, t0); err != nil {
		t.Fatalf("header seen: %v", err)
	}
	if err := s.MarkBlockProcessed(ctx, hash, 100, t1); err != nil {
		t.Fatalf("processed: %v", err)
	}
	if err := s.MarkBlockBUMPBuilt(ctx, hash, 100, t2); err != nil {
		t.Fatalf("bump built: %v", err)
	}

	got, err := s.GetBlockProcessingStatus(ctx, hash)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.BlockHeight != 100 {
		t.Errorf("BlockHeight=%d, want 100", got.BlockHeight)
	}
	if !got.HeaderSeenAt.Equal(t0) {
		t.Errorf("HeaderSeenAt=%v, want %v", got.HeaderSeenAt, t0)
	}
	if got.ProcessedAt == nil || !got.ProcessedAt.Equal(t1) {
		t.Errorf("ProcessedAt=%v, want %v", got.ProcessedAt, t1)
	}
	if got.BUMPBuiltAt == nil || !got.BUMPBuiltAt.Equal(t2) {
		t.Errorf("BUMPBuiltAt=%v, want %v", got.BUMPBuiltAt, t2)
	}
	if got.Status != models.BlockStatusActive {
		t.Errorf("Status=%q, want active", got.Status)
	}
}

func TestBlockProcessing_OutOfOrder_Processed_Then_Header(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	hash := "bb22"
	tProc := time.Unix(1700000010, 0).UTC()
	tSeen := tProc.Add(time.Second)

	// BLOCK_PROCESSED arrives first with height=0 (callback has no height).
	if err := s.MarkBlockProcessed(ctx, hash, 0, tProc); err != nil {
		t.Fatalf("processed: %v", err)
	}
	got, _ := s.GetBlockProcessingStatus(ctx, hash)
	if !got.HeaderSeenAt.Equal(tProc) {
		t.Errorf("synthesized HeaderSeenAt=%v, want %v", got.HeaderSeenAt, tProc)
	}
	if got.BlockHeight != 0 {
		t.Errorf("BlockHeight before header=%d, want 0", got.BlockHeight)
	}

	// Header lands later with the real height.
	if err := s.UpsertBlockHeaderSeen(ctx, hash, 200, tSeen); err != nil {
		t.Fatalf("header seen: %v", err)
	}
	got, _ = s.GetBlockProcessingStatus(ctx, hash)
	if got.BlockHeight != 200 {
		t.Errorf("BlockHeight after header=%d, want 200 (chaintracks authoritative)", got.BlockHeight)
	}
	// Original processed_at must be preserved.
	if got.ProcessedAt == nil || !got.ProcessedAt.Equal(tProc) {
		t.Errorf("ProcessedAt clobbered: got %v, want %v", got.ProcessedAt, tProc)
	}
	// Original synthesized header_seen_at must be preserved (not bumped to tSeen).
	if !got.HeaderSeenAt.Equal(tProc) {
		t.Errorf("HeaderSeenAt should be preserved at %v, got %v", tProc, got.HeaderSeenAt)
	}
}

func TestBlockProcessing_HeaderReArrival_Idempotent(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	hash := "cc33"
	t0 := time.Unix(1700000020, 0).UTC()

	if err := s.UpsertBlockHeaderSeen(ctx, hash, 300, t0); err != nil {
		t.Fatalf("first seen: %v", err)
	}
	if err := s.MarkBlockProcessed(ctx, hash, 300, t0.Add(time.Second)); err != nil {
		t.Fatalf("processed: %v", err)
	}
	// Re-arrive with a later timestamp.
	if err := s.UpsertBlockHeaderSeen(ctx, hash, 300, t0.Add(time.Hour)); err != nil {
		t.Fatalf("second seen: %v", err)
	}
	got, _ := s.GetBlockProcessingStatus(ctx, hash)
	if !got.HeaderSeenAt.Equal(t0) {
		t.Errorf("HeaderSeenAt should be preserved at %v, got %v", t0, got.HeaderSeenAt)
	}
	if got.ProcessedAt == nil {
		t.Error("ProcessedAt cleared on header re-arrival")
	}
}

func TestBlockProcessing_MarkOrphaned_AndResurrection(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	hash := "dd44"
	t0 := time.Unix(1700000030, 0).UTC()

	if err := s.UpsertBlockHeaderSeen(ctx, hash, 400, t0); err != nil {
		t.Fatalf("seen: %v", err)
	}
	if _, err := s.MarkBlocksOrphaned(ctx, []string{hash}, t0.Add(time.Minute)); err != nil {
		t.Fatalf("orphan: %v", err)
	}
	got, _ := s.GetBlockProcessingStatus(ctx, hash)
	if got.Status != models.BlockStatusOrphaned {
		t.Errorf("Status=%q, want orphaned", got.Status)
	}
	if got.OrphanedAt == nil {
		t.Error("OrphanedAt should be set")
	}

	// Resurrection: header re-arrives.
	if err := s.UpsertBlockHeaderSeen(ctx, hash, 400, t0.Add(time.Hour)); err != nil {
		t.Fatalf("resurrect: %v", err)
	}
	got, _ = s.GetBlockProcessingStatus(ctx, hash)
	if got.Status != models.BlockStatusActive {
		t.Errorf("Status after resurrection=%q, want active", got.Status)
	}
	if got.OrphanedAt != nil {
		t.Errorf("OrphanedAt should be cleared, got %v", got.OrphanedAt)
	}
}

func TestBlockProcessing_MarkOrphaned_MissingRow_NoOp(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	if _, err := s.MarkBlocksOrphaned(ctx, []string{"never-seen"}, time.Now()); err != nil {
		t.Fatalf("orphan missing: %v", err)
	}
}

func TestBlockProcessing_NotFound(t *testing.T) {
	s := newTestStore(t)
	_, err := s.GetBlockProcessingStatus(context.Background(), "missing")
	if !errors.Is(err, store.ErrNotFound) {
		t.Errorf("err=%v, want ErrNotFound", err)
	}
}

func TestBlockProcessing_List_DescendingHeight_Pagination(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	t0 := time.Unix(1700000100, 0).UTC()
	for i := uint64(1); i <= 75; i++ {
		hash := fmt.Sprintf("h%04d", i)
		if err := s.UpsertBlockHeaderSeen(ctx, hash, i, t0); err != nil {
			t.Fatalf("seed %d: %v", i, err)
		}
	}

	// Walk via cursor pages of 20.
	var seen []uint64
	cursor := uint64(0)
	for {
		page, err := s.ListBlockProcessingStatus(ctx, cursor, 20)
		if err != nil {
			t.Fatalf("list cursor=%d: %v", cursor, err)
		}
		if len(page) == 0 {
			break
		}
		for _, bp := range page {
			seen = append(seen, bp.BlockHeight)
		}
		// Next page starts strictly before the lowest height we just saw.
		cursor = page[len(page)-1].BlockHeight
		if len(page) < 20 {
			break
		}
	}
	if len(seen) != 75 {
		t.Fatalf("walked %d rows, want 75", len(seen))
	}
	for i := 1; i < len(seen); i++ {
		if seen[i-1] <= seen[i] {
			t.Fatalf("not strictly descending at i=%d: %d <= %d", i, seen[i-1], seen[i])
		}
	}
	if seen[0] != 75 || seen[len(seen)-1] != 1 {
		t.Errorf("unexpected endpoints first=%d last=%d", seen[0], seen[len(seen)-1])
	}
}

func TestBlockProcessing_List_BeforeHeight_ExcludesEqualAndAbove(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	t0 := time.Unix(1700000200, 0).UTC()
	for _, h := range []uint64{10, 20, 30, 40, 50} {
		if err := s.UpsertBlockHeaderSeen(ctx, fmt.Sprintf("h%d", h), h, t0); err != nil {
			t.Fatalf("seed %d: %v", h, err)
		}
	}
	page, err := s.ListBlockProcessingStatus(ctx, 30, 100)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(page) != 2 {
		t.Fatalf("got %d rows, want 2 (heights 10, 20)", len(page))
	}
	if page[0].BlockHeight != 20 || page[1].BlockHeight != 10 {
		t.Errorf("got heights %d,%d want 20,10", page[0].BlockHeight, page[1].BlockHeight)
	}
}

func TestBlockProcessing_GetActiveTipBlockHeight(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	if h, err := s.GetActiveTipBlockHeight(ctx); err != nil || h != 0 {
		t.Fatalf("empty: got h=%d err=%v want 0/nil", h, err)
	}

	t0 := time.Unix(1700003000, 0).UTC()
	for _, h := range []uint64{100, 200, 150} {
		if err := s.UpsertBlockHeaderSeen(ctx, fmt.Sprintf("h%d", h), h, t0); err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.GetActiveTipBlockHeight(ctx)
	if err != nil || got != 200 {
		t.Errorf("tip=%d err=%v want 200/nil", got, err)
	}

	// Orphaning the highest row drops the tip to the next active row.
	if _, oErr := s.MarkBlocksOrphaned(ctx, []string{"h200"}, t0); oErr != nil {
		t.Fatal(oErr)
	}
	got, err = s.GetActiveTipBlockHeight(ctx)
	if err != nil || got != 150 {
		t.Errorf("after orphan tip=%d err=%v want 150/nil", got, err)
	}
}

func TestBlockProcessing_ListStale_FiltersAndOrders(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	baseSeen := time.Unix(1700004000, 0).UTC()
	threshold := baseSeen.Add(5 * time.Minute)

	if err := s.UpsertBlockHeaderSeen(ctx, "recent", 500, threshold.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := s.UpsertBlockHeaderSeen(ctx, "processed", 400, baseSeen); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkBlockProcessed(ctx, "processed", 400, baseSeen.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := s.UpsertBlockHeaderSeen(ctx, "orphaned", 410, baseSeen); err != nil {
		t.Fatal(err)
	}
	if _, err := s.MarkBlocksOrphaned(ctx, []string{"orphaned"}, baseSeen.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := s.UpsertBlockHeaderSeen(ctx, "old", 100, baseSeen.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := s.UpsertBlockHeaderSeen(ctx, "stale-a", 450, baseSeen); err != nil {
		t.Fatal(err)
	}
	if err := s.UpsertBlockHeaderSeen(ctx, "stale-b", 460, baseSeen.Add(2*time.Minute)); err != nil {
		t.Fatal(err)
	}

	rows, err := s.ListStaleBlockProcessingStatus(ctx, threshold, 200, 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 || rows[0].BlockHash != "stale-a" || rows[1].BlockHash != "stale-b" {
		t.Errorf("got %v want [stale-a stale-b]", hashesOf(rows))
	}

	rows, err = s.ListStaleBlockProcessingStatus(ctx, threshold, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 3 {
		t.Fatalf("rows=%d want 3 (%v)", len(rows), hashesOf(rows))
	}

	rows, err = s.ListStaleBlockProcessingStatus(ctx, threshold, 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].BlockHash != "stale-a" {
		t.Errorf("limit truncation: %v", hashesOf(rows))
	}
}

func hashesOf(rows []*models.BlockProcessingStatus) []string {
	out := make([]string, len(rows))
	for i, r := range rows {
		out[i] = r.BlockHash
	}
	return out
}

func TestBlockProcessing_MarkParked(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	t0 := time.Now().Add(-time.Hour).UTC().Truncate(time.Millisecond)

	if err := s.UpsertBlockHeaderSeen(ctx, "parkme", 500, t0); err != nil {
		t.Fatalf("seen: %v", err)
	}
	if err := s.MarkBlocksParked(ctx, []string{"parkme"}); err != nil {
		t.Fatalf("park: %v", err)
	}
	got, err := s.GetBlockProcessingStatus(ctx, "parkme")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Status != models.BlockStatusParked {
		t.Errorf("Status=%q, want parked", got.Status)
	}

	// Parked rows leave the stale scan (status='active' predicate).
	stale, err := s.ListStaleBlockProcessingStatus(ctx, time.Now(), 0, 10)
	if err != nil {
		t.Fatalf("list stale: %v", err)
	}
	for _, r := range stale {
		if r.BlockHash == "parkme" {
			t.Error("parked row must not surface in the stale scan")
		}
	}

	// A fresh header arrival revives the row to active (recovery resumes).
	if err := s.UpsertBlockHeaderSeen(ctx, "parkme", 500, t0.Add(time.Minute)); err != nil {
		t.Fatalf("re-seen: %v", err)
	}
	got, _ = s.GetBlockProcessingStatus(ctx, "parkme")
	if got.Status != models.BlockStatusActive {
		t.Errorf("Status after re-seen=%q, want active", got.Status)
	}
}

func TestBlockProcessing_MarkParked_SkipsOrphanedAndMissing(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	t0 := time.Now().Add(-time.Hour)

	if err := s.UpsertBlockHeaderSeen(ctx, "reorged", 501, t0); err != nil {
		t.Fatalf("seen: %v", err)
	}
	if _, err := s.MarkBlocksOrphaned(ctx, []string{"reorged"}, t0.Add(time.Minute)); err != nil {
		t.Fatalf("orphan: %v", err)
	}
	// Parking must not relabel an orphaned (off-chain) row, and a missing
	// row is a silent no-op.
	if err := s.MarkBlocksParked(ctx, []string{"reorged", "never-seen"}); err != nil {
		t.Fatalf("park: %v", err)
	}
	got, _ := s.GetBlockProcessingStatus(ctx, "reorged")
	if got.Status != models.BlockStatusOrphaned {
		t.Errorf("Status=%q, want orphaned (park must not override)", got.Status)
	}
}

// TestIterateStatusesByToken covers the SSE-catchup hot path: distinct
// txids, since/only filters, ascending order, and the no-heavy-fields
// projection (raw tx / merkle path stripped).
func TestIterateStatusesByToken(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	base := time.Now().Add(-time.Hour).UTC().Truncate(time.Millisecond)
	rows := []*models.TransactionStatus{
		{TxID: "tx-mined", Status: models.StatusMined, Timestamp: base, RawTx: []byte{0xde, 0xad}, MerklePath: []byte{0xbe, 0xef}},
		{TxID: "tx-pending", Status: models.StatusSeenOnNetwork, Timestamp: base.Add(time.Minute)},
		{TxID: "tx-received", Status: models.StatusReceived, Timestamp: base.Add(2 * time.Minute)},
		{TxID: "tx-other", Status: models.StatusReceived, Timestamp: base.Add(3 * time.Minute)},
	}
	for _, r := range rows {
		if _, _, err := s.GetOrInsertStatus(ctx, r); err != nil {
			t.Fatalf("insert %s: %v", r.TxID, err)
		}
	}
	subs := []*models.Submission{
		{SubmissionID: "s1", TxID: "tx-mined", CallbackToken: "tok-1", CreatedAt: base},
		{SubmissionID: "s2", TxID: "tx-pending", CallbackToken: "tok-1", CreatedAt: base},
		// Duplicate submission for the same txid — must not double-emit.
		{SubmissionID: "s3", TxID: "tx-pending", CallbackToken: "tok-1", CreatedAt: base},
		{SubmissionID: "s4", TxID: "tx-received", CallbackToken: "tok-1", CreatedAt: base},
		{SubmissionID: "s5", TxID: "tx-other", CallbackToken: "tok-2", CreatedAt: base},
	}
	for _, sub := range subs {
		if err := s.InsertSubmission(ctx, sub); err != nil {
			t.Fatalf("insert submission %s: %v", sub.SubmissionID, err)
		}
	}

	collect := func(since time.Time, only []models.Status) []*models.TransactionStatus {
		t.Helper()
		var got []*models.TransactionStatus
		if err := s.IterateStatusesByToken(ctx, "tok-1", since, only, func(st *models.TransactionStatus) error {
			got = append(got, st)
			return nil
		}); err != nil {
			t.Fatalf("IterateStatusesByToken: %v", err)
		}
		return got
	}

	// Unfiltered: 3 distinct txids in ascending timestamp order, projected.
	got := collect(time.Time{}, nil)
	if len(got) != 3 {
		t.Fatalf("unfiltered rows = %d, want 3 (%+v)", len(got), got)
	}
	wantOrder := []string{"tx-mined", "tx-pending", "tx-received"}
	for i, want := range wantOrder {
		if got[i].TxID != want {
			t.Errorf("row %d = %s, want %s", i, got[i].TxID, want)
		}
	}
	if len(got[0].RawTx) != 0 || len(got[0].MerklePath) != 0 {
		t.Errorf("projection leaked heavy fields: rawTx=%d merklePath=%d bytes", len(got[0].RawTx), len(got[0].MerklePath))
	}

	// onlyStatuses filter: non-terminal only drops the MINED row.
	got = collect(time.Time{}, models.NonTerminalStatuses())
	if len(got) != 2 || got[0].TxID != "tx-pending" || got[1].TxID != "tx-received" {
		t.Fatalf("non-terminal rows = %+v, want [tx-pending tx-received]", got)
	}

	// since filter is strictly-after: cutting at tx-pending's timestamp
	// leaves only tx-received.
	got = collect(base.Add(time.Minute), nil)
	if len(got) != 1 || got[0].TxID != "tx-received" {
		t.Fatalf("since rows = %+v, want [tx-received]", got)
	}

	// fn error stops iteration and propagates.
	sentinel := errors.New("stop")
	calls := 0
	err := s.IterateStatusesByToken(ctx, "tok-1", time.Time{}, nil, func(*models.TransactionStatus) error {
		calls++
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Errorf("fn error not propagated: %v", err)
	}
	if calls != 1 {
		t.Errorf("iteration continued after fn error: %d calls", calls)
	}
}

// TestStatusesByTokenSince covers the reconnect path: what it reads is bounded
// by the window, not by the token's history, and it returns exactly what the
// submission walk returns.
func TestStatusesByTokenSince(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	base := time.Now().Add(-time.Hour).UTC().Truncate(time.Millisecond)
	add := func(txid string, at time.Time, tokens ...string) {
		t.Helper()
		if _, _, err := s.GetOrInsertStatus(ctx, &models.TransactionStatus{
			TxID: txid, Status: models.StatusMined, Timestamp: at, RawTx: []byte{0xde, 0xad},
		}); err != nil {
			t.Fatalf("insert %s: %v", txid, err)
		}
		for i, token := range tokens {
			if err := s.InsertSubmission(ctx, &models.Submission{
				SubmissionID: fmt.Sprintf("%s-%d", txid, i), TxID: txid, CallbackToken: token,
			}); err != nil {
				t.Fatalf("insert submission %s: %v", txid, err)
			}
		}
	}
	for i := 0; i < 20; i++ {
		add(fmt.Sprintf("old-%02d", i), base.Add(-time.Duration(i)*time.Minute), "tok-1")
	}
	block := base.Add(time.Minute)
	add("cut", base.Add(time.Second), "tok-1") // the resume point itself: not even walked
	add("tie-a", block, "tok-1")
	add("other", block, "tok-2")
	add("none", block)
	// Several submissions, one frame. They also give tok-1 as many submissions as
	// there are rows, so that its fallbacks below are not down to the row count.
	add("tie-b", block, "tok-2", "tok-1", "tok-1", "tok-1")
	since := base.Add(time.Second)

	ids := func(rows []*models.TransactionStatus) []string {
		out := make([]string, 0, len(rows))
		for _, st := range rows {
			if len(st.RawTx) != 0 {
				t.Errorf("%s: projection leaked raw tx", st.TxID)
			}
			out = append(out, st.TxID)
		}
		return out
	}
	// The window holds 4 index entries; neither "cut" nor the token's 20 older
	// rows count.
	got, err := s.statusesByTokenSince(ctx, "tok-1", since, nil, 4)
	if err != nil {
		t.Fatalf("statusesByTokenSince: %v", err)
	}
	if want := []string{"tie-a", "tie-b"}; !slices.Equal(ids(got), want) {
		t.Fatalf("rows = %v, want %v", ids(got), want)
	}
	walk, err := s.statusesByTokenSubmissions(ctx, "tok-1", since, nil)
	if err != nil {
		t.Fatalf("statusesByTokenSubmissions: %v", err)
	}
	walked := ids(walk)
	sort.Strings(walked) // rows of one block share a timestamp; the walk leaves their order open
	if !slices.Equal(ids(got), walked) {
		t.Errorf("index path = %v, submission walk = %v", ids(got), walked)
	}

	only := map[models.Status]struct{}{models.StatusReceived: {}}
	if got, err := s.statusesByTokenSince(ctx, "tok-1", since, only, 4); err != nil || len(got) != 0 {
		t.Errorf("filtered rows = %v, err = %v, want none", ids(got), err)
	}

	// Past the bound, and without a usable resume point, the caller falls back.
	for name, tc := range map[string]struct {
		since time.Time
		limit int
	}{"wide window": {since, 3}, "zero": {time.Time{}, 100}, "pre-epoch": {time.Unix(-1, 0), 100}, "largest": {time.Unix(0, math.MaxInt64), 100}} {
		if got, err := s.statusesByTokenSince(ctx, "tok-1", tc.since, nil, tc.limit); !errors.Is(err, store.ErrReplayUnavailable) || got != nil {
			t.Errorf("%s: rows = %v, err = %v, want store.ErrReplayUnavailable", name, ids(got), err)
		}
	}

	// tok-2 has 2 submissions and 4 rows changed: walking its submissions is
	// cheaper, and the replay still delivers.
	if _, err := s.statusesByTokenSince(ctx, "tok-2", since, nil, 4); !errors.Is(err, store.ErrReplayUnavailable) {
		t.Errorf("small token: err = %v, want store.ErrReplayUnavailable", err)
	}
	var small []*models.TransactionStatus
	if err := s.IterateStatusesByToken(ctx, "tok-2", since, nil, func(st *models.TransactionStatus) error {
		small = append(small, st)
		return nil
	}); err != nil || len(small) != 2 {
		t.Errorf("small token: rows = %v, err = %v, want other and tie-b", ids(small), err)
	}

	// raw_tx is never decoded: a row whose raw_tx is not base64 still replays.
	if err := s.db.Set(txKey("tie-a"), fmt.Appendf(nil, `{"txid":"tie-a","status":"MINED","raw_tx":"!","ts":%d}`, block.UnixNano()), nil); err != nil {
		t.Fatal(err)
	}
	if got, err := s.statusesByTokenSince(ctx, "tok-1", since, nil, 4); err != nil || len(got) != 2 {
		t.Errorf("rows = %v, err = %v, want tie-a and tie-b", ids(got), err)
	}

	// What the index path cannot trust, it leaves to the submission walk: an
	// index key its row has moved past, and a submission that does not decode.
	stale := idxTxUpdatedKey(since.Add(time.Second).UnixNano(), "tie-b")
	if err := s.db.Set(stale, nil, nil); err != nil {
		t.Fatal(err)
	}
	if got, err := s.statusesByTokenSince(ctx, "tok-1", since, nil, 100); err == nil {
		t.Errorf("stale index key: rows = %v and no error", ids(got))
	}
	if err := errors.Join(s.db.Delete(stale, nil), s.db.Set(subKey("other-0"), []byte("{"), nil)); err != nil {
		t.Fatal(err)
	}
	if got, err := s.statusesByTokenSince(ctx, "tok-1", since, nil, 100); err == nil {
		t.Errorf("unreadable submission: rows = %v and no error", ids(got))
	}
}

// TestSubmittedWithToken_StopsOnCancel pins that a txid with many submissions
// does not keep a gone client's replay running.
func TestSubmittedWithToken_StopsOnCancel(t *testing.T) {
	s := newTestStore(t)
	if err := s.InsertSubmission(context.Background(), &models.Submission{SubmissionID: "s-1", TxID: "tx-1", CallbackToken: "tok"}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := submittedWithToken(ctx, s.db, "tx-1", "tok"); !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want context.Canceled", err)
	}
}

// hookCtx runs hook on every Err call, which the replay makes while it walks.
type hookCtx struct {
	context.Context //nolint:containedctx // the wrapped context is the point of the type

	hook func()
}

func (c hookCtx) Err() error {
	c.hook()
	return c.Context.Err()
}

// TestStatusesByTokenSince_ReadsOneSnapshot pins that a row advancing while
// the replay runs is emitted as it was when the replay began. Emitted with its
// new timestamp it would precede older rows, and a client resuming from that
// id would never receive them.
func TestStatusesByTokenSince_ReadsOneSnapshot(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	base := time.Now().Add(-time.Hour).UTC().Truncate(time.Millisecond)
	for i := 1; i <= 3; i++ {
		txid := fmt.Sprintf("tx-%d", i)
		if _, _, err := s.GetOrInsertStatus(ctx, &models.TransactionStatus{
			TxID: txid, Status: models.StatusReceived, Timestamp: base.Add(time.Duration(i) * time.Second),
		}); err != nil {
			t.Fatal(err)
		}
		if err := s.InsertSubmission(ctx, &models.Submission{SubmissionID: "s-" + txid, TxID: txid, CallbackToken: "tok-1"}); err != nil {
			t.Fatal(err)
		}
	}
	advanced := false
	hooked := hookCtx{Context: ctx, hook: func() {
		if advanced {
			return
		}
		advanced = true
		if err := s.UpdateStatus(ctx, &models.TransactionStatus{
			TxID: "tx-2", Status: models.StatusSeenOnNetwork, Timestamp: base.Add(time.Minute),
		}); err != nil {
			t.Fatal(err)
		}
	}}
	got, err := s.statusesByTokenSince(hooked, "tok-1", base, nil, 100)
	if err != nil {
		t.Fatalf("statusesByTokenSince: %v", err)
	}
	if !advanced || len(got) != 3 {
		t.Fatalf("advanced = %v, rows = %d, want true and 3", advanced, len(got))
	}
	for i, st := range got {
		if want := base.Add(time.Duration(i+1) * time.Second); !st.Timestamp.Equal(want) {
			t.Errorf("row %d: %s at %v, want %v", i, st.TxID, st.Timestamp, want)
		}
	}
}

// TestTokenReplay_ReadFailure fails each block read in turn: the index path must
// not lose its bound, and must leave the replay to the submission walk rather
// than return part of it.
func TestTokenReplay_ReadFailure(t *testing.T) {
	ctx := context.Background()
	mem := vfs.NewMem()
	open := func(fs vfs.FS) *Store {
		t.Helper()
		// One key per block, so that every key costs a read that can fail.
		db, err := pebbledb.Open("db", &pebbledb.Options{FS: fs, Levels: []pebbledb.LevelOptions{{BlockSize: 1}}})
		if err != nil {
			t.Fatal(err)
		}
		return &Store{db: db, writeOpts: pebbledb.NoSync}
	}
	base := time.Now().Add(-time.Hour)
	s := open(mem)
	for i := 1; i <= 3; i++ {
		txid := fmt.Sprintf("tx-%d", i)
		if _, _, err := s.GetOrInsertStatus(ctx, &models.TransactionStatus{
			TxID: txid, Status: models.StatusReceived, Timestamp: base.Add(time.Duration(i) * time.Second),
		}); err != nil {
			t.Fatal(err)
		}
		if err := s.InsertSubmission(ctx, &models.Submission{SubmissionID: "s-" + txid, TxID: txid, CallbackToken: "tok"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := errors.Join(s.db.Flush(), s.Close()); err != nil {
		t.Fatal(err)
	}

	for name, check := range map[string]func(*Store) string{
		"bound": func(s *Store) string {
			if got, err := s.statusesByTokenSince(ctx, "tok", base, nil, 1); err == nil {
				return fmt.Sprintf("%d rows past a bound of 1", len(got))
			}
			return ""
		},
		"replay": func(s *Store) string {
			rows := 0
			err := s.IterateStatusesByToken(ctx, "tok", base, nil, func(*models.TransactionStatus) error {
				rows++
				return nil
			})
			if err != nil || rows != 3 {
				return fmt.Sprintf("%d of 3 rows, err = %v", rows, err)
			}
			return ""
		},
	} {
		failed := 0
		for k := int64(1); k <= 40; k++ {
			var left atomic.Int64 // 0 while the store opens: nothing fails
			s := open(errorfs.Wrap(mem, errorfs.InjectorFunc(func(op errorfs.Op, _ string) error {
				if op == errorfs.OpFileReadAt && left.Add(-1) == 0 {
					return errorfs.ErrInjected
				}
				return nil
			})))
			left.Store(k)
			if msg := check(s); msg != "" {
				t.Errorf("%s, read %d failed: %s", name, k, msg)
			}
			if left.Load() <= 0 {
				failed++
			}
			_ = s.Close()
		}
		if failed < 3 {
			t.Errorf("%s: only %d reads failed; the test no longer reaches the walk", name, failed)
		}
	}
}

// TestTokensForTxIDs covers the SSE fan-out membership resolution: multiple
// tokens on one txid, a txid with a single token, unknown txids, duplicate
// inputs, submissions without a token, and the empty batch.
func TestTokensForTxIDs(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	subs := []*models.Submission{
		{SubmissionID: "p1", TxID: "tx-probe", CallbackToken: "tok-1", CreatedAt: time.Now()},
		{SubmissionID: "p2", TxID: "tx-probe", CallbackToken: "tok-2", CreatedAt: time.Now()},
		// Same (txid, token) twice: the result must be de-duplicated.
		{SubmissionID: "p2b", TxID: "tx-probe", CallbackToken: "tok-2", CreatedAt: time.Now()},
		{SubmissionID: "p3", TxID: "tx-solo", CallbackToken: "tok-1", CreatedAt: time.Now()},
		// SSE-less submission: no callback token, so it contributes nothing.
		{SubmissionID: "p4", TxID: "tx-notoken", CreatedAt: time.Now()},
	}
	for _, sub := range subs {
		if err := s.InsertSubmission(ctx, sub); err != nil {
			t.Fatalf("insert %s: %v", sub.SubmissionID, err)
		}
	}

	// One batch resolves every txid, duplicates included.
	got, err := s.TokensForTxIDs(ctx, []string{"tx-probe", "tx-probe", "tx-solo", "tx-notoken", "tx-ghost"})
	if err != nil {
		t.Fatalf("TokensForTxIDs: %v", err)
	}
	want := map[string][]string{
		"tx-probe": {"tok-1", "tok-2"},
		"tx-solo":  {"tok-1"},
	}
	if len(got) != len(want) {
		t.Fatalf("TokensForTxIDs returned %d txids (%v), want %d", len(got), got, len(want))
	}
	for txid, wantTokens := range want {
		gotTokens := append([]string(nil), got[txid]...)
		sort.Strings(gotTokens)
		if !slices.Equal(gotTokens, wantTokens) {
			t.Errorf("tokens for %s = %v, want %v", txid, gotTokens, wantTokens)
		}
	}
	// Absent, never present-but-empty: fan-out treats a missing key as
	// "nobody subscribed".
	for _, txid := range []string{"tx-ghost", "tx-notoken"} {
		if _, ok := got[txid]; ok {
			t.Errorf("%s must be absent from the result, got %v", txid, got[txid])
		}
	}

	empty, err := s.TokensForTxIDs(ctx, nil)
	if err != nil {
		t.Fatalf("TokensForTxIDs(nil): %v", err)
	}
	if len(empty) != 0 {
		t.Errorf("TokensForTxIDs(nil) = %v, want empty", empty)
	}
}

// TestSetPendingRetryFields_RespectsStatusLattice is the pebble half of the
// backend-parity guard; see the postgres test of the same name for why the
// second write of the park path must not bypass the lattice.
func TestSetPendingRetryFields_RespectsStatusLattice(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	for _, prev := range models.StatusPendingRetry.DisallowedPreviousStatuses() {
		t.Run(string(prev), func(t *testing.T) {
			txid := "lattice-" + string(prev)
			if _, _, err := s.GetOrInsertStatus(ctx, &models.TransactionStatus{
				TxID: txid, Status: models.StatusReceived,
			}); err != nil {
				t.Fatal(err)
			}
			if err := s.UpdateStatus(ctx, &models.TransactionStatus{TxID: txid, Status: prev}); err != nil {
				t.Fatalf("seed %s: %v", prev, err)
			}

			if err := s.SetPendingRetryFields(ctx, txid, []byte{0xaa}, time.Now().Add(-time.Second), ""); err != nil {
				t.Fatalf("SetPendingRetryFields: %v", err)
			}

			got, err := s.GetStatus(ctx, txid)
			if err != nil {
				t.Fatal(err)
			}
			if got.Status != prev {
				t.Errorf("status = %s, want %s left untouched", got.Status, prev)
			}
			ready, err := s.GetReadyRetries(ctx, time.Now(), 10)
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range ready {
				if r.TxID == txid {
					t.Errorf("%s row entered the durable retry queue", prev)
				}
			}
		})
	}
}

// TestSubmissionsByIndexBounded_StopsDuringIteration pins WHERE the replay scan
// budget is enforced.
//
// Checking the length of an already-materialized list is no protection: by the
// time such a check could run, the allocation that causes the OOM has already
// happened. The bound has to abandon the scan mid-iteration, so peak memory is
// capped at the limit regardless of how many submissions the token really has.
func TestSubmissionsByIndexBounded_StopsDuringIteration(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	const (
		token = "tok-huge"
		total = 50
		limit = 10
	)
	for i := 0; i < total; i++ {
		sub := &models.Submission{
			SubmissionID:  fmt.Sprintf("sub-%03d", i),
			TxID:          fmt.Sprintf("tx-%03d", i),
			CallbackToken: token,
		}
		if err := s.InsertSubmission(ctx, sub); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}

	// Unbounded still returns everything — the bound must not change the
	// behavior of the normal read path.
	all, err := s.GetSubmissionsByToken(ctx, token)
	if err != nil {
		t.Fatalf("unbounded read: %v", err)
	}
	if len(all) != total {
		t.Fatalf("unbounded read returned %d submissions, want %d", len(all), total)
	}

	got, err := s.submissionsByIndexBounded(ctx, idxSubTokenPrefix(token), limit)
	if !errors.Is(err, store.ErrReplayUnavailable) {
		t.Fatalf("bounded read err = %v, want store.ErrReplayUnavailable", err)
	}
	if got != nil {
		t.Errorf("bounded read returned %d submissions alongside its refusal; "+
			"the point of refusing is to not hold them", len(got))
	}

	// A token that fits stays served.
	fits, err := s.submissionsByIndexBounded(ctx, idxSubTokenPrefix(token), total+1)
	if err != nil {
		t.Fatalf("within-budget read: %v", err)
	}
	if len(fits) != total {
		t.Errorf("within-budget read returned %d, want %d", len(fits), total)
	}
}

// TestDatahubEndpoints_AdvertisedPolicy covers the policy a node advertises
// alongside its URL: it round-trips intact, "advertised none" stays
// distinguishable from "advertised zeros", and — the subtle one — a write
// carrying no policy leaves a recorded one alone.
//
// That last rule is what keeps the configured-URL seed, which re-upserts every
// URL on each process start with no policy attached, from blanking an announced
// endpoint's policy on every restart.
func TestDatahubEndpoints_AdvertisedPolicy(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 4, 24, 12, 0, 0, 0, time.UTC)

	const url = "https://announced.example"
	policy := store.EndpointPolicy{
		MiningFeeSatoshis: 100, MiningFeeBytes: 1000,
		MaxTxSizePolicy: 100_000_000, MaxScriptSizePolicy: 500_000,
		MaxTxSigopsCountsPolicy: 4_294_967_295,
	}

	upsert := func(t *testing.T, ep store.DatahubEndpoint) {
		t.Helper()
		if err := s.UpsertDatahubEndpoint(ctx, ep); err != nil {
			t.Fatalf("upsert %s: %v", ep.URL, err)
		}
	}
	get := func(t *testing.T, want string) store.DatahubEndpoint {
		t.Helper()
		out, err := s.ListDatahubEndpoints(ctx, ppNetMainnet)
		if err != nil {
			t.Fatalf("list: %v", err)
		}
		for _, ep := range out {
			if ep.URL == want {
				return ep
			}
		}
		t.Fatalf("endpoint %s missing from %+v", want, out)
		return store.DatahubEndpoint{}
	}

	// An announced endpoint carries its policy; a seeded one carries none.
	upsert(t, store.DatahubEndpoint{
		URL: url, Network: ppNetMainnet,
		Source: store.DatahubEndpointSourceDiscovered, Policy: &policy, LastSeen: now,
	})
	upsert(t, store.DatahubEndpoint{
		URL: "https://seeded.example", Network: ppNetMainnet,
		Source: store.DatahubEndpointSourceConfigured, LastSeen: now,
	})

	if got := get(t, url).Policy; got == nil {
		t.Fatal("announced endpoint lost its policy")
	} else if *got != policy {
		t.Errorf("policy round-trip: got %+v want %+v", *got, policy)
	}
	if got := get(t, "https://seeded.example").Policy; got != nil {
		t.Errorf("a seeded endpoint advertises no policy, got %+v", *got)
	}

	// The restart case: the seed re-upserts the announced URL with no policy.
	upsert(t, store.DatahubEndpoint{
		URL: url, Network: ppNetMainnet,
		Source: store.DatahubEndpointSourceConfigured, LastSeen: now.Add(time.Hour),
	})
	got := get(t, url)
	if got.Policy == nil {
		t.Fatal("a policy-less write erased the recorded policy; the seed would blank it on every restart")
	}
	if *got.Policy != policy {
		t.Errorf("preserved policy changed: got %+v want %+v", *got.Policy, policy)
	}
	// The rest of the row still updates normally.
	if got.Source != store.DatahubEndpointSourceConfigured {
		t.Errorf("source: got %q want %q", got.Source, store.DatahubEndpointSourceConfigured)
	}
	if !got.LastSeen.Equal(now.Add(time.Hour)) {
		t.Errorf("last_seen: got %v want %v", got.LastSeen, now.Add(time.Hour))
	}

	// A write that does carry a policy replaces the old one.
	updated := policy
	updated.MaxTxSizePolicy = 5_000_000
	upsert(t, store.DatahubEndpoint{
		URL: url, Network: ppNetMainnet,
		Source: store.DatahubEndpointSourceDiscovered, Policy: &updated, LastSeen: now.Add(2 * time.Hour),
	})
	if got := get(t, url).Policy; got == nil || got.MaxTxSizePolicy != 5_000_000 {
		t.Errorf("a policy-carrying write must replace the old policy, got %+v", got)
	}

	// A zero-valued policy is a real advertisement, not absence.
	upsert(t, store.DatahubEndpoint{
		URL: "https://zero.example", Network: ppNetMainnet,
		Source: store.DatahubEndpointSourceDiscovered, Policy: &store.EndpointPolicy{}, LastSeen: now,
	})
	if got := get(t, "https://zero.example").Policy; got == nil {
		t.Error("an all-zero policy must survive as advertised, not read back as nil")
	}
}

func TestLookupPartitionKeys_ReturnsStatusAndKey(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	for _, row := range []*models.TransactionStatus{
		{TxID: "keyed", Status: models.StatusReceived, RawTx: []byte{0x01, 0x02, 0x03}, PartitionKey: "kP", Timestamp: time.Now()},
		{TxID: "unkeyed", Status: models.StatusRejected, RawTx: []byte{0x04}, Timestamp: time.Now()},
	} {
		if _, _, err := s.GetOrInsertStatus(ctx, row); err != nil {
			t.Fatalf("insert %s: %v", row.TxID, err)
		}
	}
	got, err := s.LookupPartitionKeys(ctx, []string{"keyed", "unkeyed", "missing"})
	if err != nil {
		t.Fatalf("LookupPartitionKeys: %v", err)
	}
	want := map[string]store.ParentKey{
		"keyed":   {Status: models.StatusReceived, PartitionKey: "kP"},
		"unkeyed": {Status: models.StatusRejected},
	}
	if len(got) != len(want) {
		t.Fatalf("rows = %v, want %v", got, want)
	}
	for id, w := range want {
		if got[id] != w {
			t.Errorf("%s = %+v, want %+v", id, got[id], w)
		}
	}
}

// TestLookupRawTxs_CorruptRowReadsAbsent: one row that does not unmarshal
// must not fail the batch, or the propagation consumer would retry the same
// claim batch forever.
func TestLookupRawTxs_CorruptRowReadsAbsent(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	good := "aa" + fmt.Sprintf("%062d", 1)
	bad := "bb" + fmt.Sprintf("%062d", 2)
	raw := []byte{0x01, 0x02}
	if _, _, err := s.GetOrInsertStatus(ctx, &models.TransactionStatus{TxID: good, Status: models.StatusReceived, RawTx: raw, Timestamp: time.Now()}); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if err := s.db.Set(txKey(bad), []byte("{not json"), nil); err != nil {
		t.Fatalf("write corrupt row: %v", err)
	}

	got, err := s.LookupRawTxs(ctx, []string{good, bad})
	if err != nil {
		t.Fatalf("lookup failed on a corrupt row: %v", err)
	}
	if _, ok := got[bad]; ok {
		t.Errorf("corrupt row returned: %+v", got[bad])
	}
	if row := got[good]; row.Status != models.StatusReceived || string(row.RawTx) != string(raw) {
		t.Errorf("good row = %+v", row)
	}
}

func assertStatusesSinceTxIDs(t *testing.T, s *Store, since time.Time, want []string) {
	t.Helper()
	ctx := context.Background()
	t.Run("GetStatusesSince", func(t *testing.T) {
		rows, err := s.GetStatusesSince(ctx, since)
		if err != nil {
			t.Fatal(err)
		}
		got := make([]string, 0, len(rows))
		for _, row := range rows {
			got = append(got, row.TxID)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("txids = %v, want %v", got, want)
		}
	})
	t.Run("IterateStatusesSince", func(t *testing.T) {
		var got []string
		if err := s.IterateStatusesSince(ctx, since, func(st *models.TransactionStatus) error {
			got = append(got, st.TxID)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("txids = %v, want %v", got, want)
		}
	})
}

func TestStatusesSince_BoundsAndOrder(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	base := time.Unix(1_700_000_000, 0)
	for _, row := range []struct {
		txid string
		at   time.Time
	}{
		{"later", base.Add(time.Hour)},
		{"at-b", base},
		{"old", base.Add(-time.Nanosecond)},
		{"after", base.Add(time.Nanosecond)},
		{"at-a", base},
	} {
		if _, _, err := s.GetOrInsertStatus(ctx, &models.TransactionStatus{
			TxID: row.txid, Status: models.StatusReceived, Timestamp: row.at,
		}); err != nil {
			t.Fatalf("insert %s: %v", row.txid, err)
		}
	}

	for _, tc := range []struct {
		name  string
		since time.Time
		want  []string
	}{
		{"at", base, []string{"at-a", "at-b", "after", "later"}},
		{"after", base.Add(time.Nanosecond), []string{"after", "later"}},
		{"before", base.Add(-time.Nanosecond), []string{"old", "at-a", "at-b", "after", "later"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assertStatusesSinceTxIDs(t, s, tc.since, tc.want)
		})
	}
}

func TestStatusesSince_ZeroAndPreEpochSince(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	base := time.Unix(1_700_000_000, 0)
	for _, row := range []struct {
		txid string
		at   time.Time
	}{
		{"neg-old", time.Unix(0, -10)},
		{"neg-new", time.Unix(0, -5)},
		{"pos", base},
	} {
		if _, _, err := s.GetOrInsertStatus(ctx, &models.TransactionStatus{
			TxID: row.txid, Status: models.StatusReceived, Timestamp: row.at,
		}); err != nil {
			t.Fatalf("insert %s: %v", row.txid, err)
		}
	}

	// Keys cast timestamps to uint64: positive times sort before negative ones,
	// while the negative timestamps retain their order relative to each other.
	for _, tc := range []struct {
		name  string
		since time.Time
		want  []string
	}{
		{"zero", time.Time{}, []string{"pos", "neg-old", "neg-new"}},
		{"pre-epoch", time.Unix(0, -5), []string{"pos", "neg-new"}},
		{"epoch", time.Unix(0, 0), []string{"pos"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assertStatusesSinceTxIDs(t, s, tc.since, tc.want)
		})
	}
}

func TestStatusesSince_RowCheckGuardsStaleIndexKey(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	base := time.Unix(1_700_000_000, 0)
	if _, _, err := s.GetOrInsertStatus(ctx, &models.TransactionStatus{
		TxID: "stale", Status: models.StatusReceived, Timestamp: base.Add(-48 * time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.db.Set(idxTxUpdatedKey(base.UnixNano(), "stale"), nil, nil); err != nil {
		t.Fatal(err)
	}
	assertStatusesSinceTxIDs(t, s, base.Add(-24*time.Hour), nil)
}

// An update that moves an old row into the window must drop its old index key,
// so the seeked scan returns the row exactly once.
func TestStatusesSince_UpdateMovesRowIntoWindow(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	base := time.Unix(1_700_000_000, 0)
	if _, _, err := s.GetOrInsertStatus(ctx, &models.TransactionStatus{
		TxID: "moved", Status: models.StatusReceived, Timestamp: base.Add(-48 * time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.UpdateStatus(ctx, &models.TransactionStatus{
		TxID: "moved", Status: models.StatusSeenOnNetwork, Timestamp: base,
	}); err != nil {
		t.Fatal(err)
	}
	assertStatusesSinceTxIDs(t, s, base.Add(-24*time.Hour), []string{"moved"})
	assertStatusesSinceTxIDs(t, s, time.Time{}, []string{"moved"})
}

// seedSinceBenchRows writes oldRows rows 48h before base (outside a 24h window)
// and 10 rows at base, each carrying a 1 KiB RawTx.
func seedSinceBenchRows(b *testing.B, s *Store, base time.Time, oldRows int) {
	b.Helper()
	rawTx := make([]byte, 1024)
	for i := 0; i < oldRows+10; i++ {
		at := base.Add(-48*time.Hour + time.Duration(i)*time.Nanosecond)
		if i >= oldRows {
			at = base.Add(time.Duration(i-oldRows) * time.Nanosecond)
		}
		if _, _, err := s.GetOrInsertStatus(context.Background(), &models.TransactionStatus{
			TxID: fmt.Sprintf("tx-%05d", i), Status: models.StatusReceived,
			Timestamp: at, RawTx: rawTx,
		}); err != nil {
			b.Fatalf("insert %d: %v", i, err)
		}
	}
}

func BenchmarkIterateStatusesSince_OldHistory(b *testing.B) {
	for _, oldRows := range []int{1_000, 10_000} {
		b.Run(fmt.Sprintf("old=%d", oldRows), func(b *testing.B) {
			s, err := New(config.Pebble{
				Path:                  b.TempDir(),
				MemTableSizeMB:        4,
				L0CompactionThreshold: 2,
				SyncWrites:            false,
			})
			if err != nil {
				b.Fatalf("open pebble: %v", err)
			}
			b.Cleanup(func() { _ = s.Close() })
			ctx := context.Background()
			base := time.Unix(1_700_000_000, 0)
			seedSinceBenchRows(b, s, base, oldRows)
			since := base.Add(-24 * time.Hour)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				count := 0
				if err := s.IterateStatusesSince(ctx, since, func(*models.TransactionStatus) error {
					count++
					return nil
				}); err != nil {
					b.Fatal(err)
				}
				if count != 10 {
					b.Fatalf("rows = %d, want 10", count)
				}
			}
		})
	}
}

// TestDatahubEndpoints_PolicySeenAt: the policy's own timestamp advances only
// with a write that carries a policy. The configured-URL seed re-upserts every
// endpoint with no policy on each process start; it must keep the policy and
// must not make it look fresh.
func TestDatahubEndpoints_PolicySeenAt(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 4, 24, 12, 0, 0, 0, time.UTC)
	const url = "https://announced.example"
	policy := store.EndpointPolicy{MiningFeeSatoshis: 100, MiningFeeBytes: 1000}

	for _, ep := range []store.DatahubEndpoint{
		{URL: url, Network: ppNetMainnet, Source: store.DatahubEndpointSourceDiscovered, Policy: &policy, LastSeen: now},
		{URL: url, Network: ppNetMainnet, Source: store.DatahubEndpointSourceConfigured, LastSeen: now.Add(time.Hour)},
	} {
		if err := s.UpsertDatahubEndpoint(ctx, ep); err != nil {
			t.Fatalf("upsert: %v", err)
		}
	}
	out, err := s.ListDatahubEndpoints(ctx, ppNetMainnet)
	if err != nil || len(out) != 1 {
		t.Fatalf("list = %+v, %v; want one endpoint", out, err)
	}
	got := out[0]
	if got.Policy == nil || !got.LastSeen.Equal(now.Add(time.Hour)) {
		t.Fatalf("seed write: policy %+v, last_seen %v; want the policy kept and last_seen advanced", got.Policy, got.LastSeen)
	}
	if !got.PolicySeenAt.Equal(now) {
		t.Errorf("policy_seen_at: got %v want %v (a policy-less write must not advance it)", got.PolicySeenAt, now)
	}
}
