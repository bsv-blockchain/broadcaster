package svnode

import (
	"bytes"
	"fmt"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	sdktx "github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-wire"
)

// relayTx is a transaction ready to announce to SV nodes.
type relayTx struct {
	hash chainhash.Hash
	msg  *wire.MsgTx
	size int
	// feePerKB is sat per 1000 bytes of the standard serialization, or -1
	// when the submitted bytes did not carry input amounts (non-EF). An
	// unknown fee is always announced: the peer decides.
	feePerKB int64
}

// toRelayTx converts submitted bytes (standard or Extended Format) to the
// standard serialization SV nodes expect. Teranode accepts EF; SV nodes do
// not.
func toRelayTx(raw []byte) (relayTx, error) {
	tx, err := sdktx.NewTransactionFromBytes(raw)
	if err != nil {
		return relayTx{}, fmt.Errorf("parse tx: %w", err)
	}
	std := tx.Bytes()
	msg := wire.NewMsgTx(1)
	if err := msg.Deserialize(bytes.NewReader(std)); err != nil {
		return relayTx{}, fmt.Errorf("decode standard tx: %w", err)
	}
	rt := relayTx{hash: msg.TxHash(), msg: msg, size: len(std), feePerKB: -1}
	if in, err := tx.TotalInputSatoshis(); err == nil {
		if out := tx.TotalOutputSatoshis(); in >= out && len(std) > 0 {
			rt.feePerKB = int64((in - out) * 1000 / uint64(len(std))) //nolint:gosec // fee is bounded by the money supply
		}
	}
	return rt, nil
}
