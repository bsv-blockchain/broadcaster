package aerospike

import (
	"testing"
	"time"

	aero "github.com/aerospike/aerospike-client-go/v8"

	"github.com/bsv-blockchain/broadcaster/models"
)

func TestStatusUpdateReadBinsAreStatusFieldsOnly(t *testing.T) {
	want := map[string]struct{}{
		"status":       {},
		"timestamp":    {},
		"block_hash":   {},
		"block_height": {},
		"extra_info":   {},
	}
	if len(statusUpdateReadBins) != len(want) {
		t.Fatalf("statusUpdateReadBins = %v, want the five status fields", statusUpdateReadBins)
	}
	for _, bin := range statusUpdateReadBins {
		if _, ok := want[bin]; !ok {
			t.Fatalf("status update read fetches unrelated bin %q", bin)
		}
		delete(want, bin)
	}
	for _, forbidden := range []string{"raw_tx", "merkle_path", "competing_txs"} {
		for _, bin := range statusUpdateReadBins {
			if bin == forbidden {
				t.Fatalf("status update read must not fetch %s", forbidden)
			}
		}
	}
}

func TestStatusFromUpdateBinsIgnoresUnrelatedBins(t *testing.T) {
	rec := &aero.Record{Bins: aero.BinMap{
		"status":        "MINED",
		"timestamp":     1_700_000_000_000,
		"block_hash":    "abc",
		"block_height":  10,
		"extra_info":    "note",
		"raw_tx":        []byte("do-not-decode"),
		"merkle_path":   []byte("do-not-decode"),
		"competing_txs": []byte(`["other"]`),
	}}
	got := statusFromUpdateBins(rec, "txid")
	if got.TxID != "txid" || got.Status != models.StatusMined || got.BlockHash != "abc" || got.BlockHeight != 10 || got.ExtraInfo != "note" {
		t.Fatalf("decoded status = %+v", got)
	}
	if !got.Timestamp.Equal(time.UnixMilli(1_700_000_000_000)) {
		t.Fatalf("timestamp = %s", got.Timestamp)
	}
	if len(got.RawTx) != 0 || len(got.MerklePath) != 0 || len(got.CompetingTxs) != 0 {
		t.Fatalf("unrelated bins were decoded: %+v", got)
	}
}

// The stale-row reaper reads rows through IterateStatusesSince, which decodes
// with recordToStatus, and skips any row without a raw tx — so dropping the
// bin here leaves a stuck RECEIVED row unrecoverable on Aerospike.
func TestRecordToStatusDecodesRawTx(t *testing.T) {
	raw := []byte{0x01, 0x00, 0x00, 0x00, 0xde, 0xad}
	rec := &aero.Record{Bins: aero.BinMap{
		"status":    "RECEIVED",
		"timestamp": 1_700_000_000_000,
		"raw_tx":    raw,
	}}
	got := recordToStatus(rec, "txid")
	if got.Status != models.StatusReceived || string(got.RawTx) != string(raw) {
		t.Fatalf("decoded status = {%s %x}, want {RECEIVED %x}", got.Status, got.RawTx, raw)
	}

	cleared := recordToStatus(&aero.Record{Bins: aero.BinMap{"status": "REJECTED"}}, "txid")
	if len(cleared.RawTx) != 0 {
		t.Fatalf("absent raw_tx bin decoded as %x", cleared.RawTx)
	}
}

// minedWrite's prev feeds SetMinedByTxIDs' per-block prevs; it must not
// carry the tx body.
func TestMinedWritePrevOmitsRawTx(t *testing.T) {
	rec := &aero.Record{Bins: aero.BinMap{
		"status": "SEEN_ON_NETWORK",
		"raw_tx": []byte{0x01, 0x02},
	}}
	_, prev, ok := minedWrite(rec, "txid", "hash", 10, time.Now(), false)
	if !ok || prev == nil {
		t.Fatalf("minedWrite ok=%v prev=%v", ok, prev)
	}
	if len(prev.RawTx) != 0 {
		t.Fatalf("prev carries raw_tx %x", prev.RawTx)
	}
}

// With onlyChanged, a row already MINED on the same block is left alone, so a
// redelivered BLOCK_PROCESSED does not re-stamp its timestamp (and replay the
// block to SSE clients). Any other row is still written.
func TestMinedWrite_OnlyChanged(t *testing.T) {
	const (
		hash   = "blockhash"
		height = uint64(10)
	)
	tests := []struct {
		name        string
		bins        aero.BinMap
		onlyChanged bool
		wantOK      bool
	}{
		{
			name:        "same block skipped",
			bins:        aero.BinMap{binStatus: "MINED", binBlockHash: hash, binBlockHeight: 10},
			onlyChanged: true,
			wantOK:      false,
		},
		{
			name:        "same block re-stamped without onlyChanged",
			bins:        aero.BinMap{binStatus: "MINED", binBlockHash: hash, binBlockHeight: 10},
			onlyChanged: false,
			wantOK:      true,
		},
		{
			name:        "same hash different height repaired",
			bins:        aero.BinMap{binStatus: "MINED", binBlockHash: hash, binBlockHeight: 9},
			onlyChanged: true,
			wantOK:      true,
		},
		{
			name:        "different hash re-anchored",
			bins:        aero.BinMap{binStatus: "MINED", binBlockHash: "otherhash", binBlockHeight: 10},
			onlyChanged: true,
			wantOK:      true,
		},
		{
			name:        "rejected on same block re-mined",
			bins:        aero.BinMap{binStatus: "REJECTED", binBlockHash: hash, binBlockHeight: 10},
			onlyChanged: true,
			wantOK:      true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ops, prev, ok := minedWrite(&aero.Record{Bins: tt.bins}, "txid", hash, height, time.Now(), tt.onlyChanged)
			if ok != tt.wantOK {
				t.Fatalf("minedWrite ok = %v, want %v", ok, tt.wantOK)
			}
			if !ok {
				if len(ops) != 0 || prev != nil {
					t.Fatalf("skipped write returned ops=%d prev=%v", len(ops), prev)
				}
				return
			}
			if len(ops) == 0 || prev == nil {
				t.Fatalf("applied write returned ops=%d prev=%v", len(ops), prev)
			}
		})
	}
}
