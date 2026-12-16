package svnode

import (
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	sdktx "github.com/bsv-blockchain/go-sdk/transaction"
)

// sampleTx returns a one-input, one-output tx whose input carries its source
// output, so it serializes to EF; fee = 1000 - 900 = 100 sats.
func sampleTx(t *testing.T) *sdktx.Transaction {
	t.Helper()
	tx := sdktx.NewTransaction()
	src, _ := chainhash.NewHashFromHex("aa" + "00000000000000000000000000000000000000000000000000000000000000"[:62])
	opTrue := script.Script([]byte{0x51})
	in := &sdktx.TransactionInput{SourceTXID: src, SourceTxOutIndex: 0, SequenceNumber: sdktx.DefaultSequenceNumber, UnlockingScript: &script.Script{}}
	in.SetSourceTxOutput(&sdktx.TransactionOutput{Satoshis: 1000, LockingScript: &opTrue})
	tx.AddInput(in)
	tx.AddOutput(&sdktx.TransactionOutput{Satoshis: 900, LockingScript: &opTrue})
	return tx
}

func TestToRelayTx_EF(t *testing.T) {
	tx := sampleTx(t)
	ef, err := tx.EF()
	if err != nil {
		t.Fatal(err)
	}
	rt, err := toRelayTx(ef)
	if err != nil {
		t.Fatalf("toRelayTx: %v", err)
	}
	std := tx.Bytes()
	if rt.hash.String() != tx.TxID().String() {
		t.Errorf("hash = %s, want %s", rt.hash, tx.TxID())
	}
	if rt.size != len(std) {
		t.Errorf("size = %d, want standard size %d", rt.size, len(std))
	}
	if want := int64(100 * 1000 / len(std)); rt.feePerKB != want {
		t.Errorf("feePerKB = %d, want %d", rt.feePerKB, want)
	}
}

func TestToRelayTx_StandardHasUnknownFee(t *testing.T) {
	rt, err := toRelayTx(sampleTx(t).Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if rt.feePerKB != -1 {
		t.Errorf("feePerKB = %d, want -1 (unknown) for non-EF bytes", rt.feePerKB)
	}
}

func TestToRelayTx_Garbage(t *testing.T) {
	if _, err := toRelayTx([]byte{0x01, 0x02}); err == nil {
		t.Fatal("expected parse error")
	}
}

// TestToRelayTx_ImplausibleInputIsUnknownFee: a source output claiming
// 2^62 satoshis (far past the entire money supply) must not be trusted into
// a huge feePerKB, and must not overflow the int64 conversion either.
func TestToRelayTx_ImplausibleInputIsUnknownFee(t *testing.T) {
	tx := sdktx.NewTransaction()
	src, _ := chainhash.NewHashFromHex("aa" + "00000000000000000000000000000000000000000000000000000000000000"[:62])
	opTrue := script.Script([]byte{0x51})
	in := &sdktx.TransactionInput{SourceTXID: src, SourceTxOutIndex: 0, SequenceNumber: sdktx.DefaultSequenceNumber, UnlockingScript: &script.Script{}}
	in.SetSourceTxOutput(&sdktx.TransactionOutput{Satoshis: 1 << 62, LockingScript: &opTrue})
	tx.AddInput(in)
	tx.AddOutput(&sdktx.TransactionOutput{Satoshis: 900, LockingScript: &opTrue})

	ef, err := tx.EF()
	if err != nil {
		t.Fatal(err)
	}
	rt, err := toRelayTx(ef)
	if err != nil {
		t.Fatalf("toRelayTx: %v", err)
	}
	if rt.feePerKB != -1 {
		t.Errorf("feePerKB = %d, want -1 (unknown) for a claimed 2^62 input amount", rt.feePerKB)
	}
}
