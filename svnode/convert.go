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

// maxMoneySats is BSV's total supply (21,000,000 BSV) in satoshis. A claimed
// input or output amount above it, or a fee derived from one, cannot be
// real: the source output lied (or we mis-tracked it), so the fee is treated
// as unknown rather than trusted.
const maxMoneySats = 21_000_000 * 1e8

// toRelayTx converts submitted bytes (standard or Extended Format) to the
// standard, canonical serialization SV nodes expect: the same bytes
// tx.Bytes() always produces for a given transaction.Transaction, so the
// resulting hash matches go-sdk's TxID() and is identical to the hash intake
// already computed for this tx. Teranode accepts EF; SV nodes do not.
//
// A transaction whose unlocking (signature) script exceeds go-wire's
// per-script read limit fails the Deserialize below and is reported to the
// caller as an error; the relay path counts that outcome under the
// convert_error metric rather than announcing a tx it cannot re-decode.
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
			// A fee this big cannot be real (it exceeds the entire money
			// supply), so a claimed input amount that produces one is
			// untrustworthy and left unknown rather than announced. Bounding
			// fee here also rules out fee*1000 overflowing uint64 (and the
			// int64 conversion going negative) below.
			if fee := in - out; fee <= maxMoneySats {
				rt.feePerKB = int64(fee * 1000 / uint64(len(std))) //nolint:gosec // fee is bounded by maxMoneySats, checked above
			}
		}
	}
	return rt, nil
}
