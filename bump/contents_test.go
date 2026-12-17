package bump

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
)

// contentsFixture is a two-subtree block as a teranode DataHub serves it:
// subtree 0 opens with the coinbase placeholder, the coinbase BUMP proves
// the real coinbase up to the header root, and the final subtree may be
// short (lifted to subtree 0's height before the block root is composed).
type contentsFixture struct {
	blockHash  string
	root       chainhash.Hash
	blockBin   []byte
	subtrees   map[string][]byte // subtree root (display hex) -> leaf bytes
	txids      []chainhash.Hash  // every non-coinbase txid in the block
	subtreeIDs []chainhash.Hash
	bumpLen    int // length of the coinbase BUMP that ends blockBin
}

func leafHash(b byte) chainhash.Hash {
	var h chainhash.Hash
	for i := range h {
		h[i] = b
	}
	return h
}

func leafBytes(leaves []chainhash.Hash) []byte {
	var buf bytes.Buffer
	for _, l := range leaves {
		buf.Write(l[:])
	}
	return buf.Bytes()
}

func mustSubtreeRoot(t *testing.T, leaves []chainhash.Hash) chainhash.Hash {
	t.Helper()
	r, err := subtreeRoot(leaves)
	if err != nil {
		t.Fatalf("subtree root: %v", err)
	}
	return r
}

func newContentsFixture(t *testing.T, finalLeaves int) *contentsFixture {
	t.Helper()
	cb := transaction.NewTransaction()
	cb.AddInput(&transaction.TransactionInput{
		SourceTXID:       &chainhash.Hash{},
		SourceTxOutIndex: 0xffffffff,
		UnlockingScript:  script.NewFromBytes([]byte{0x03, 0x01, 0x02, 0x03}),
		SequenceNumber:   0xffffffff,
	})
	cb.AddOutput(&transaction.TransactionOutput{Satoshis: 50, LockingScript: script.NewFromBytes([]byte{0x51})})
	cbID := *cb.TxID()

	placeholder := chainhash.Hash(subtreepkg.CoinbasePlaceholder)
	sub0 := []chainhash.Hash{placeholder, leafHash(1), leafHash(2), leafHash(3)}
	sub1 := make([]chainhash.Hash, finalLeaves)
	for i := range sub1 {
		sub1[i] = leafHash(byte(0x10 + i))
	}
	sub0Root := mustSubtreeRoot(t, sub0)
	sub1Root := mustSubtreeRoot(t, sub1)
	corrected0 := mustSubtreeRoot(t, []chainhash.Hash{cbID, sub0[1], sub0[2], sub0[3]})

	// teranode lifts a short final subtree to subtree 0's height.
	lifted := sub1Root
	for h := len(sub1); h < len(sub0); h *= 2 {
		lifted = *merkleTreeParent(&lifted, &lifted)
	}
	root := *merkleTreeParent(&corrected0, &lifted)

	isTxid := true
	l23 := *merkleTreeParent(&sub0[2], &sub0[3])
	cbBUMP := transaction.NewMerklePath(100, [][]*transaction.PathElement{
		{{Offset: 0, Hash: &cbID, Txid: &isTxid}, {Offset: 1, Hash: &sub0[1]}},
		{{Offset: 1, Hash: &l23}},
		{{Offset: 1, Hash: &lifted}},
	})
	if got, err := cbBUMP.ComputeRoot(&cbID); err != nil || !got.IsEqual(&root) {
		t.Fatalf("fixture coinbase BUMP root = %v (%v), want %s", got, err, root)
	}
	bumpBytes := cbBUMP.Bytes()

	var bin bytes.Buffer
	header := make([]byte, 80)
	copy(header[36:68], root[:])
	bin.Write(header)
	bin.Write([]byte{0x00, 0x00, 0x02}) // txCount, sizeBytes, subtreeCount
	bin.Write(sub0Root[:])
	bin.Write(sub1Root[:])
	bin.Write(cb.Bytes())
	bin.WriteByte(100) // block height varint
	if len(bumpBytes) >= 0xfd {
		t.Fatalf("fixture BUMP of %d bytes needs a wider varint", len(bumpBytes))
	}
	bin.WriteByte(byte(len(bumpBytes))) //nolint:gosec // bounds-checked above
	bin.Write(bumpBytes)

	return &contentsFixture{
		blockHash: "00000000000000000000000000000000000000000000000000000000000000ab",
		root:      root,
		blockBin:  bin.Bytes(),
		subtrees: map[string][]byte{
			sub0Root.String(): leafBytes(sub0),
			sub1Root.String(): leafBytes(sub1),
		},
		txids:      append(append([]chainhash.Hash(nil), sub0[1:]...), sub1...),
		subtreeIDs: []chainhash.Hash{sub0Root, sub1Root},
		bumpLen:    len(bumpBytes),
	}
}

// withoutCoinbaseBUMP is the fixture as a DataHub serves it with no coinbase
// BUMP after the block height (the e2e synthetic blocks are served this way).
func (f *contentsFixture) withoutCoinbaseBUMP() *contentsFixture {
	f2 := *f
	f2.blockBin = append(append([]byte(nil), f.blockBin[:len(f.blockBin)-f.bumpLen-1]...), 0x00)
	return &f2
}

// serve answers /block and /subtree like a DataHub; tamper rewrites a
// subtree's leaves before they are served.
func (f *contentsFixture) serve(t *testing.T, tamper func(leaves []byte) []byte) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/block/"+f.blockHash:
			_, _ = w.Write(f.blockBin)
		case strings.HasPrefix(r.URL.Path, "/subtree/"):
			leaves, ok := f.subtrees[strings.TrimPrefix(r.URL.Path, "/subtree/")]
			if !ok {
				http.NotFound(w, r)
				return
			}
			if tamper != nil {
				leaves = tamper(append([]byte(nil), leaves...))
			}
			_, _ = w.Write(leaves)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func TestFetchVerifiedBlockTxIDs(t *testing.T) {
	for _, finalLeaves := range []int{4, 2, 1} {
		f := newContentsFixture(t, finalLeaves)
		got, err := FetchVerifiedBlockTxIDs(context.Background(), []string{f.serve(t, nil)}, f.blockHash, &f.root, 0, nil)
		if err != nil {
			t.Fatalf("final subtree of %d leaves: %v", finalLeaves, err)
		}
		if len(got) != len(f.txids) {
			t.Errorf("final subtree of %d leaves: got %d txids, want %d", finalLeaves, len(got), len(f.txids))
		}
		for _, id := range f.txids {
			if _, ok := got[id]; !ok {
				t.Errorf("final subtree of %d leaves: txid %s missing", finalLeaves, id)
			}
		}
		if _, ok := got[chainhash.Hash(subtreepkg.CoinbasePlaceholder)]; ok {
			t.Error("the coinbase placeholder is not a transaction")
		}
	}
}

// TestFetchVerifiedBlockTxIDs_RejectsUnprovenContent: nothing a DataHub
// serves is taken on trust. A peer whose subtree leaves do not hash to the
// listed root is skipped for the next one, and with no honest peer the block
// is unverifiable — never "these txids are absent".
func TestFetchVerifiedBlockTxIDs_RejectsUnprovenContent(t *testing.T) {
	f := newContentsFixture(t, 4)
	dropLast := func(leaves []byte) []byte { return leaves[:len(leaves)-chainhash.HashSize] }
	swapLeaf := func(leaves []byte) []byte {
		leaves[len(leaves)-1] ^= 0xff
		return leaves
	}

	liar := f.serve(t, swapLeaf)
	honest := f.serve(t, nil)
	got, err := FetchVerifiedBlockTxIDs(context.Background(), []string{liar, honest}, f.blockHash, &f.root, 0, nil)
	if err != nil || len(got) != len(f.txids) {
		t.Fatalf("liar then honest = %d txids, %v; want the honest peer's %d", len(got), err, len(f.txids))
	}

	for name, urls := range map[string][]string{
		"altered leaf":  {liar},
		"dropped leaf":  {f.serve(t, dropLast)},
		"no datahubs":   nil,
		"unknown block": {f.serve(t, nil) + "/nope"},
	} {
		if _, err := FetchVerifiedBlockTxIDs(context.Background(), urls, f.blockHash, &f.root, 0, nil); !errors.Is(err, ErrBlockContentsUnverifiable) {
			t.Errorf("%s: err = %v, want ErrBlockContentsUnverifiable", name, err)
		}
	}

	// A header root the chain source does not know for this block: the
	// served block does not match it, so nothing is proven.
	other := leafHash(0xee)
	if _, err := FetchVerifiedBlockTxIDs(context.Background(), []string{honest}, f.blockHash, &other, 0, nil); !errors.Is(err, ErrBlockContentsUnverifiable) {
		t.Errorf("wrong header root: err = %v, want ErrBlockContentsUnverifiable", err)
	}
	if _, err := FetchVerifiedBlockTxIDs(context.Background(), []string{honest}, f.blockHash, nil, 0, nil); !errors.Is(err, ErrBlockContentsUnverifiable) {
		t.Errorf("no header root: err = %v, want ErrBlockContentsUnverifiable", err)
	}
}

// TestFetchVerifiedBlockTxIDs_SizeCap: a block over the content cap is
// unverifiable, not partially read.
func TestFetchVerifiedBlockTxIDs_SizeCap(t *testing.T) {
	f := newContentsFixture(t, 4)
	url := f.serve(t, nil)
	if _, err := FetchVerifiedBlockTxIDs(context.Background(), []string{url}, f.blockHash, &f.root, 6*chainhash.HashSize, nil); !errors.Is(err, ErrBlockContentsUnverifiable) {
		t.Errorf("over the cap: err = %v, want ErrBlockContentsUnverifiable", err)
	}
	if _, err := FetchVerifiedBlockTxIDs(context.Background(), []string{url}, f.blockHash, &f.root, 8*chainhash.HashSize, nil); err != nil {
		t.Errorf("at the cap: %v", err)
	}
}

// TestFetchVerifiedBlockTxIDs_RejectsSwappedSubtree: a DataHub that serves
// the right header and coinbase BUMP but lists a different subtree — one
// whose leaves it serves consistently, so the leaves do hash to it — must be
// caught by the subtree list not folding to the header root.
func TestFetchVerifiedBlockTxIDs_RejectsSwappedSubtree(t *testing.T) {
	f := newContentsFixture(t, 4)
	fake := []chainhash.Hash{leafHash(0x41), leafHash(0x42), leafHash(0x43), leafHash(0x44)}
	fakeRoot := mustSubtreeRoot(t, fake)
	bin := bytes.Replace(f.blockBin, f.subtreeIDs[1][:], fakeRoot[:], 1)
	f2 := *f
	f2.blockBin = bin
	f2.subtrees = map[string][]byte{
		f.subtreeIDs[0].String(): f.subtrees[f.subtreeIDs[0].String()],
		fakeRoot.String():        leafBytes(fake),
	}
	if _, err := FetchVerifiedBlockTxIDs(context.Background(), []string{f2.serve(t, nil)}, f.blockHash, &f.root, 0, nil); !errors.Is(err, ErrBlockContentsUnverifiable) {
		t.Errorf("swapped subtree: err = %v, want ErrBlockContentsUnverifiable", err)
	}
}

// coinbaseOnlyBlock is a block holding only its coinbase, as teranode serves
// it: no subtrees and no coinbase BUMP (testnet 1773592's winner was nearly
// this; regtest's empty blocks are exactly this). root is what the header
// carries.
func coinbaseOnlyBlock(t *testing.T, root *chainhash.Hash) (blockBin []byte, coinbaseTxID chainhash.Hash) {
	t.Helper()
	cb := transaction.NewTransaction()
	cb.AddInput(&transaction.TransactionInput{
		SourceTXID:       &chainhash.Hash{},
		SourceTxOutIndex: 0xffffffff,
		UnlockingScript:  script.NewFromBytes([]byte{0x03, 0x07, 0x08, 0x09}),
		SequenceNumber:   0xffffffff,
	})
	cb.AddOutput(&transaction.TransactionOutput{Satoshis: 50, LockingScript: script.NewFromBytes([]byte{0x51})})
	coinbaseTxID = *cb.TxID()
	if root == nil {
		root = &coinbaseTxID
	}
	var bin bytes.Buffer
	header := make([]byte, 80)
	copy(header[36:68], root[:])
	bin.Write(header)
	bin.Write([]byte{0x01, 0x00, 0x00}) // txCount 1, sizeBytes, subtreeCount 0
	bin.Write(cb.Bytes())
	bin.Write([]byte{100, 0x00}) // block height, no coinbase BUMP
	return bin.Bytes(), coinbaseTxID
}

func serveBlock(t *testing.T, blockHash string, blockBin []byte) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/block/"+blockHash {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write(blockBin)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

// TestFetchVerifiedBlockTxIDs_CoinbaseOnlyBlock: a block with no subtrees
// holds nothing but its coinbase — provable only when the coinbase txid IS
// the header's merkle root. Otherwise the block is unverifiable, never empty.
func TestFetchVerifiedBlockTxIDs_CoinbaseOnlyBlock(t *testing.T) {
	const hash = "00000000000000000000000000000000000000000000000000000000000000cd"
	bin, cbID := coinbaseOnlyBlock(t, nil)
	got, err := FetchVerifiedBlockTxIDs(context.Background(), []string{serveBlock(t, hash, bin)}, hash, &cbID, 0, nil)
	if err != nil || len(got) != 0 {
		t.Fatalf("coinbase-only block = %v, %v; want an empty, proven list", got, err)
	}

	// The header claims more than the coinbase, but the DataHub lists no
	// subtrees: that is a DataHub hiding the block's transactions.
	other := leafHash(0x77)
	bin, _ = coinbaseOnlyBlock(t, &other)
	if _, err := FetchVerifiedBlockTxIDs(context.Background(), []string{serveBlock(t, hash, bin)}, hash, &other, 0, nil); !errors.Is(err, ErrBlockContentsUnverifiable) {
		t.Errorf("subtree-less block whose coinbase is not the root: err = %v, want ErrBlockContentsUnverifiable", err)
	}
}

// TestFetchVerifiedBlockTxIDs_NoCoinbaseBUMP: a block served without a
// coinbase BUMP is proven from subtree 0's own leaves, with the block's
// coinbase txid in place of the placeholder; anything that does not then
// fold to the header root is still unverifiable.
func TestFetchVerifiedBlockTxIDs_NoCoinbaseBUMP(t *testing.T) {
	for _, finalLeaves := range []int{4, 2, 1} {
		f := newContentsFixture(t, finalLeaves).withoutCoinbaseBUMP()
		got, err := FetchVerifiedBlockTxIDs(context.Background(), []string{f.serve(t, nil)}, f.blockHash, &f.root, 0, nil)
		if err != nil {
			t.Fatalf("final subtree of %d leaves: %v", finalLeaves, err)
		}
		if len(got) != len(f.txids) {
			t.Errorf("final subtree of %d leaves: got %d txids, want %d", finalLeaves, len(got), len(f.txids))
		}
		for _, id := range f.txids {
			if _, ok := got[id]; !ok {
				t.Errorf("final subtree of %d leaves: txid %s missing", finalLeaves, id)
			}
		}
	}

	f := newContentsFixture(t, 4).withoutCoinbaseBUMP()
	swapLeaf := func(leaves []byte) []byte {
		leaves[len(leaves)-1] ^= 0xff
		return leaves
	}
	if _, err := FetchVerifiedBlockTxIDs(context.Background(), []string{f.serve(t, swapLeaf)}, f.blockHash, &f.root, 0, nil); !errors.Is(err, ErrBlockContentsUnverifiable) {
		t.Errorf("altered leaf: err = %v, want ErrBlockContentsUnverifiable", err)
	}

	// A swapped but self-consistent final subtree does not fold to the root.
	fake := []chainhash.Hash{leafHash(0x41), leafHash(0x42), leafHash(0x43), leafHash(0x44)}
	fakeRoot := mustSubtreeRoot(t, fake)
	swapped := *f
	swapped.blockBin = bytes.Replace(f.blockBin, f.subtreeIDs[1][:], fakeRoot[:], 1)
	swapped.subtrees = map[string][]byte{
		f.subtreeIDs[0].String(): f.subtrees[f.subtreeIDs[0].String()],
		fakeRoot.String():        leafBytes(fake),
	}
	if _, err := FetchVerifiedBlockTxIDs(context.Background(), []string{swapped.serve(t, nil)}, f.blockHash, &f.root, 0, nil); !errors.Is(err, ErrBlockContentsUnverifiable) {
		t.Errorf("swapped subtree: err = %v, want ErrBlockContentsUnverifiable", err)
	}

	// A different coinbase gives a different subtree-0 root.
	otherCB := *f
	otherCB.blockBin = append([]byte(nil), f.blockBin...)
	otherCB.blockBin[len(otherCB.blockBin)-3] ^= 0x01 // the coinbase's last locktime byte
	if _, err := FetchVerifiedBlockTxIDs(context.Background(), []string{otherCB.serve(t, nil)}, f.blockHash, &f.root, 0, nil); !errors.Is(err, ErrBlockContentsUnverifiable) {
		t.Errorf("other coinbase: err = %v, want ErrBlockContentsUnverifiable", err)
	}
}
