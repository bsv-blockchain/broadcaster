package bump

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"

	btchainhash "github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"go.uber.org/zap"
)

// DefaultMaxBlockContentBytes caps the subtree bytes FetchVerifiedBlockTxIDs
// reads for one block: 32 bytes per transaction, so 64 MiB is a block of two
// million transactions. A larger block is reported as unverifiable rather
// than read.
const DefaultMaxBlockContentBytes int64 = 64 * 1024 * 1024

// ErrBlockContentsUnverifiable marks a block whose transaction list could not
// be read and proven against its header from any DataHub: every endpoint
// failed, served data that does not hash to the header's merkle root, or the
// block is over the size cap. It never means "the block does not hold the
// transaction".
var ErrBlockContentsUnverifiable = errors.New("block contents unverifiable")

// FetchVerifiedBlockTxIDs returns every transaction id in blockHash, proven
// against headerMerkleRoot — the merkle root of the block's header as the
// caller's own chain source (chaintracks) knows it, never one a DataHub
// reports. Nothing a DataHub serves is trusted:
//
//   - the subtree-hash list must hash, with the coinbase-corrected first
//     subtree and teranode's lift of a short final subtree, to
//     headerMerkleRoot;
//   - each subtree's leaves (GET /subtree/<hash>, concatenated 32-byte
//     hashes) must hash to that subtree's listed root.
//
// A set built this way is the block's exact transaction list, so absence
// from it is proof that the block does not hold a transaction. The coinbase
// placeholder leaf is not returned. Any failure returns an error wrapping
// ErrBlockContentsUnverifiable.
func FetchVerifiedBlockTxIDs(ctx context.Context, datahubURLs []string, blockHash string,
	headerMerkleRoot *chainhash.Hash, maxContentBytes int64, logger *zap.Logger,
) (map[chainhash.Hash]struct{}, error) {
	if headerMerkleRoot == nil {
		return nil, fmt.Errorf("%w: %s: no header merkle root to verify against", ErrBlockContentsUnverifiable, blockHash)
	}
	if maxContentBytes <= 0 {
		maxContentBytes = DefaultMaxBlockContentBytes
	}
	subtreeHashes, subtree0, err := fetchVerifiedSubtreeList(ctx, datahubURLs, blockHash, headerMerkleRoot, maxContentBytes, logger)
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %w", ErrBlockContentsUnverifiable, blockHash, err)
	}

	txids := make(map[chainhash.Hash]struct{})
	budget := maxContentBytes
	for i := range subtreeHashes {
		leaves := subtree0
		if i > 0 || leaves == nil {
			leaves, err = fetchVerifiedSubtree(ctx, datahubURLs, subtreeHashes[i], budget)
			if err != nil {
				return nil, fmt.Errorf("%w: %s: subtree %d (%s): %w", ErrBlockContentsUnverifiable, blockHash, i, subtreeHashes[i], err)
			}
		}
		budget -= int64(len(leaves)) * chainhash.HashSize
		for _, h := range leaves {
			if h == chainhash.Hash(subtreepkg.CoinbasePlaceholder) {
				continue
			}
			txids[h] = struct{}{}
		}
	}
	return txids, nil
}

// fetchVerifiedSubtreeList reads the block's subtree list from the first
// DataHub whose answer is proven against headerMerkleRoot: the header it
// serves carries that root, its coinbase BUMP (if any) folds to it, and the
// subtree list folds to it (verifySubtreeList). A block with no subtrees
// holds only its coinbase, which is proven by the coinbase txid being the
// header root itself; it returns an empty list.
//
// A block served without a coinbase BUMP is proven from subtree 0's own
// leaves instead (verifySubtreeListFromLeaves), which are then returned so
// the caller does not read them twice; subtree0 is nil otherwise.
func fetchVerifiedSubtreeList(ctx context.Context, datahubURLs []string, blockHash string,
	headerMerkleRoot *chainhash.Hash, maxContentBytes int64, logger *zap.Logger,
) (subtreeHashes, subtree0 []chainhash.Hash, err error) {
	if logger == nil {
		logger = zap.NewNop()
	}
	if len(datahubURLs) == 0 {
		return nil, nil, errors.New("no DataHub URLs")
	}
	var urlErrors []string
	for i, base := range datahubURLs {
		hashes, leaves0, err := func() ([]chainhash.Hash, []chainhash.Hash, error) {
			data, _, err := fetchBlockBytes(ctx, base, blockHash, DefaultMaxBlockBytes)
			if err != nil {
				return nil, nil, err
			}
			b, err := parseBlockBinaryFull(data)
			if err != nil {
				return nil, nil, err
			}
			if b.headerMerkleRoot == nil || !b.headerMerkleRoot.IsEqual(headerMerkleRoot) {
				return nil, nil, fmt.Errorf("served merkle root %v, header has %s", b.headerMerkleRoot, headerMerkleRoot)
			}
			if len(b.subtreeHashes) == 0 {
				if b.coinbaseTxID == nil || !b.coinbaseTxID.IsEqual(headerMerkleRoot) {
					return nil, nil, errors.New("block lists no subtrees and its coinbase is not the whole block")
				}
				return []chainhash.Hash{}, nil, nil
			}
			if len(b.coinbaseBUMP) == 0 {
				leaves0, err := verifySubtreeListFromLeaves(ctx, datahubURLs, b, headerMerkleRoot, maxContentBytes)
				if err != nil {
					return nil, nil, err
				}
				return b.subtreeHashes, leaves0, nil
			}
			if err := coinbaseBUMPReconciles(b.coinbaseBUMP, headerMerkleRoot); err != nil {
				return nil, nil, err
			}
			if err := verifySubtreeList(b.subtreeHashes, b.coinbaseBUMP, headerMerkleRoot); err != nil {
				return nil, nil, err
			}
			return b.subtreeHashes, nil, nil
		}()
		if err == nil {
			return hashes, leaves0, nil
		}
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		logger.Debug("datahub block not proven against its header", zap.String("url", base), zap.Error(err))
		urlErrors = append(urlErrors, fmt.Sprintf("url[%d] %q: %v", i, base, err))
	}
	return nil, nil, errors.New(strings.Join(urlErrors, "; "))
}

// verifySubtreeListFromLeaves proves a block served without a coinbase BUMP:
// subtree 0's leaves (verified against its listed root, placeholder first)
// with the block's own coinbase txid in place of the placeholder give the
// corrected subtree-0 root, and the subtree list must then fold to
// headerMerkleRoot exactly as verifySubtreeList checks. It returns subtree
// 0's leaves.
func verifySubtreeListFromLeaves(ctx context.Context, datahubURLs []string, b blockBinary,
	headerMerkleRoot *chainhash.Hash, maxContentBytes int64,
) ([]chainhash.Hash, error) {
	if b.coinbaseTxID == nil {
		return nil, errors.New("block has no coinbase BUMP and its coinbase does not parse")
	}
	leaves, err := fetchVerifiedSubtree(ctx, datahubURLs, b.subtreeHashes[0], maxContentBytes)
	if err != nil {
		return nil, fmt.Errorf("subtree 0 (%s): %w", b.subtreeHashes[0], err)
	}
	if leaves[0] != chainhash.Hash(subtreepkg.CoinbasePlaceholder) {
		return nil, errors.New("subtree 0 does not open with the coinbase placeholder")
	}
	corrected0 := append([]chainhash.Hash{*b.coinbaseTxID}, leaves[1:]...)
	corrected, err := subtreeRoot(corrected0)
	if err != nil {
		return nil, err
	}
	internalHeight := int(math.Ceil(math.Log2(float64(len(leaves)))))
	if err := verifySubtreeListWith(b.subtreeHashes, &corrected, internalHeight, headerMerkleRoot); err != nil {
		return nil, err
	}
	return leaves, nil
}

// verifySubtreeList proves that subtreeHashes, as a DataHub served them, are
// the block's subtrees: folded to the block root they give headerMerkleRoot.
// Teranode lists subtree 0 with the coinbase placeholder as its first leaf,
// so its root is replaced by the one the (root-reconciled) coinbase BUMP
// gives, and it lifts a short final subtree's root to the common height
// before composing the block root; every lift from 0 to the subtree height
// is tried.
func verifySubtreeList(subtreeHashes []chainhash.Hash, coinbaseBUMP []byte, headerMerkleRoot *chainhash.Hash) error {
	n := len(subtreeHashes)
	if n == 0 {
		return errors.New("block lists no subtrees")
	}
	corrected := correctedSubtree0Root(coinbaseBUMP, n)
	if corrected == nil {
		return errors.New("coinbase BUMP gives no subtree-0 root")
	}
	if n == 1 {
		if !corrected.IsEqual(headerMerkleRoot) {
			return errors.New("the single subtree does not give the header merkle root")
		}
		return nil
	}
	cbPath, err := transaction.NewMerklePathFromBinary(coinbaseBUMP)
	if err != nil {
		return fmt.Errorf("parse coinbase BUMP: %w", err)
	}
	internalHeight := len(cbPath.Path) - int(math.Ceil(math.Log2(float64(n))))
	return verifySubtreeListWith(subtreeHashes, corrected, internalHeight, headerMerkleRoot)
}

// verifySubtreeListWith folds subtreeHashes, with subtree 0's root replaced
// by corrected, to the block root and checks it against headerMerkleRoot,
// trying every lift of a short final subtree up to internalHeight (subtree
// 0's tree height).
func verifySubtreeListWith(subtreeHashes []chainhash.Hash, corrected *chainhash.Hash, internalHeight int, headerMerkleRoot *chainhash.Hash) error {
	n := len(subtreeHashes)
	if n == 1 {
		if !corrected.IsEqual(headerMerkleRoot) {
			return errors.New("the single subtree does not give the header merkle root")
		}
		return nil
	}
	tops := append([]chainhash.Hash(nil), subtreeHashes...)
	tops[0] = *corrected
	lifted := subtreeHashes[n-1]
	for k := 0; k <= internalHeight; k++ {
		tops[n-1] = lifted
		if root := topTreeRoot(tops); root.IsEqual(headerMerkleRoot) {
			return nil
		}
		lifted = *merkleTreeParent(&lifted, &lifted)
	}
	return errors.New("subtree list does not give the header merkle root")
}

// fetchVerifiedSubtree reads one subtree's leaf hashes from the first DataHub
// that serves leaves hashing to root, reading at most budget bytes.
func fetchVerifiedSubtree(ctx context.Context, datahubURLs []string, root chainhash.Hash, budget int64) ([]chainhash.Hash, error) {
	if budget <= 0 {
		return nil, errors.New("block content size cap reached")
	}
	var urlErrors []string
	for i, base := range datahubURLs {
		leaves, err := fetchSubtreeLeaves(ctx, base, root, budget)
		if err == nil {
			got, rootErr := subtreeRoot(leaves)
			switch {
			case rootErr != nil:
				err = rootErr
			case !got.IsEqual(&root):
				err = fmt.Errorf("leaves hash to %s, not the listed root", got)
			default:
				return leaves, nil
			}
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		urlErrors = append(urlErrors, fmt.Sprintf("url[%d] %q: %v", i, base, err))
	}
	if len(urlErrors) == 0 {
		return nil, errors.New("no DataHub URLs")
	}
	return nil, errors.New(strings.Join(urlErrors, "; "))
}

// fetchSubtreeLeaves reads GET <base>/subtree/<root>: the subtree's leaf
// hashes, 32 bytes each, in order.
func fetchSubtreeLeaves(ctx context.Context, base string, root chainhash.Hash, budget int64) ([]chainhash.Hash, error) {
	url := fmt.Sprintf("%s/subtree/%s", strings.TrimSuffix(base, "/"), root)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
		return nil, fmt.Errorf("GET %s: status %d (body: %s)", url, resp.StatusCode, string(body))
	}
	if resp.ContentLength > budget {
		return nil, fmt.Errorf("GET %s: Content-Length %d exceeds the remaining cap of %d bytes", url, resp.ContentLength, budget)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, budget+1))
	if err != nil {
		return nil, fmt.Errorf("GET %s: read body: %w", url, err)
	}
	if int64(len(data)) > budget {
		return nil, fmt.Errorf("GET %s: body exceeds the remaining cap of %d bytes", url, budget)
	}
	if len(data) == 0 || len(data)%chainhash.HashSize != 0 {
		return nil, fmt.Errorf("GET %s: body of %d bytes is not a list of 32-byte hashes", url, len(data))
	}
	leaves := make([]chainhash.Hash, len(data)/chainhash.HashSize)
	for i := range leaves {
		copy(leaves[i][:], data[i*chainhash.HashSize:])
	}
	return leaves, nil
}

// subtreeRoot is a subtree's merkle root exactly as teranode computes it
// (go-subtree's BuildMerkleTreeStoreFromBytes).
func subtreeRoot(leaves []chainhash.Hash) (chainhash.Hash, error) {
	nodes := make([]subtreepkg.Node, len(leaves))
	for i := range leaves {
		nodes[i].Hash = btchainhash.Hash(leaves[i])
	}
	store, err := subtreepkg.BuildMerkleTreeStoreFromBytes(nodes)
	if err != nil {
		return chainhash.Hash{}, err
	}
	if len(*store) == 0 {
		return chainhash.Hash{}, errors.New("empty subtree")
	}
	return chainhash.Hash((*store)[len(*store)-1]), nil
}
