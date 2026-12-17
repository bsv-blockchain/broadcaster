package bump_builder

import (
	"context"
	"errors"
	"fmt"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"go.uber.org/zap"

	"github.com/bsv-blockchain/broadcaster/bump"
	"github.com/bsv-blockchain/broadcaster/teranode"
)

// BlockContentsReader returns a block's full transaction list, proven
// against headerMerkleRoot (see bump.FetchVerifiedBlockTxIDs). An error means
// the list could not be proven, never that it is empty.
type BlockContentsReader interface {
	BlockTxIDs(ctx context.Context, blockHash string, headerMerkleRoot *chainhash.Hash) (map[chainhash.Hash]struct{}, error)
}

// datahubContents reads block contents from the upstream DataHubs.
type datahubContents struct {
	teranode *teranode.Client
	maxBytes int64
	logger   *zap.Logger
}

// NewDatahubContents reads block contents from client's DataHubs, healthy
// ones first. maxBytes caps one block's subtree bytes (0 = the bump default).
func NewDatahubContents(client *teranode.Client, maxBytes int64, logger *zap.Logger) BlockContentsReader {
	if client == nil {
		return nil
	}
	return &datahubContents{teranode: client, maxBytes: maxBytes, logger: logger}
}

func (d *datahubContents) BlockTxIDs(ctx context.Context, blockHash string, root *chainhash.Hash) (map[chainhash.Hash]struct{}, error) {
	endpoints := d.teranode.GetHealthyEndpoints()
	if len(endpoints) == 0 {
		endpoints = d.teranode.GetEndpoints()
	}
	return bump.FetchVerifiedBlockTxIDs(ctx, endpoints, blockHash, root, d.maxBytes, d.logger)
}

// errAbsenceUnproven wraps every reason proveAbsent cannot decide.
var errAbsenceUnproven = errors.New("absence not proven")

// proveAbsentAt checks txids against the contents of every canonical block
// from the orphan's height up to the neighborhood depth (or the tip). It
// returns, per canonical block hash, the txids that block holds: an empty
// result proves none of txids is in any of those blocks. Any height it
// cannot read and prove — a chain-header gap, an unreachable or lying
// DataHub, a block over the size cap — is an error: the caller must not
// revert on it.
//
// Only once the orphan's re-watch has landed: the proof covers the chain up
// to now, and a tx reverted to SEEN_ON_NETWORK relies on its merkle-service
// registration to be reported when it is mined later.
func (r *Reconciler) proveAbsentAt(ctx context.Context, orphan string, txids []string, height uint64) (map[string][]string, error) {
	if r.contents == nil {
		return nil, fmt.Errorf("%w: no DataHub client", errAbsenceUnproven)
	}
	if height == 0 {
		return nil, fmt.Errorf("%w: the orphan's height is unknown", errAbsenceUnproven)
	}
	if st := r.rewatch[orphan]; r.merkleEnabled() && (st == nil || !st.done) {
		return nil, fmt.Errorf("%w: the orphan's txs are not all re-watched", errAbsenceUnproven)
	}
	want := make(map[chainhash.Hash]string, len(txids))
	for _, id := range txids {
		h, err := chainhash.NewHashFromHex(id)
		if err != nil {
			return nil, fmt.Errorf("%w: txid %q: %w", errAbsenceUnproven, id, err)
		}
		want[*h] = id
	}

	depth := r.cfg.BumpBuilder.Reconciler.NeighborhoodDepth
	if depth < 0 {
		depth = 0
	}
	present := make(map[string][]string)
	for h := height; h <= height+uint64(depth); h++ {
		hash, found, err := r.judgedActiveHashAt(ctx, h)
		if err != nil {
			return nil, fmt.Errorf("%w: chain header at %d: %w", errAbsenceUnproven, h, err)
		}
		if !found {
			if h == height {
				return nil, fmt.Errorf("%w: no canonical block known at the orphan's height %d", errAbsenceUnproven, h)
			}
			break // above the tip: a later mine is reported through the re-watch
		}
		// The merkle root the contents are proven against comes from our own
		// chain source's active-chain header at this height — never from a
		// DataHub — and must be the header of the block just judged.
		header, err := r.chainHeader.GetHeaderByHeight(ctx, uint32(h)) //nolint:gosec // block heights fit uint32
		if err != nil {
			return nil, fmt.Errorf("%w: active header at %d: %w", errAbsenceUnproven, h, err)
		}
		if header == nil || header.Header == nil || header.Hash.String() != hash {
			return nil, fmt.Errorf("%w: active header at %d does not match %s", errAbsenceUnproven, h, hash)
		}
		root := header.MerkleRoot
		contents, err := r.contents.BlockTxIDs(ctx, hash, &root)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", errAbsenceUnproven, err)
		}
		for h, id := range want {
			if _, ok := contents[h]; ok {
				present[hash] = append(present[hash], id)
			}
		}
	}
	return present, nil
}
