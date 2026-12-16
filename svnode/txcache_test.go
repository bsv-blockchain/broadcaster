package svnode

import (
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-wire"
)

func hashN(n byte) chainhash.Hash { var h chainhash.Hash; h[0] = n; return h }

func TestTxCache_TTLAndBytes(t *testing.T) {
	now := time.Now()
	c := newTxCache(time.Minute, 250)
	c.now = func() time.Time { return now }
	tx := wire.NewMsgTx(1)

	c.Put(hashN(1), tx, 100)
	c.Put(hashN(2), tx, 100)
	if _, ok := c.Get(hashN(1)); !ok {
		t.Fatal("hash 1 should be cached")
	}
	c.Put(hashN(3), tx, 100) // 300 > 250: evicts the oldest (1)
	if _, ok := c.Get(hashN(1)); ok {
		t.Fatal("hash 1 should have been evicted for size")
	}
	now = now.Add(2 * time.Minute)
	if _, ok := c.Get(hashN(3)); ok {
		t.Fatal("hash 3 should have expired")
	}
}

func TestTxCache_RejectsOversizedEntry(t *testing.T) {
	c := newTxCache(time.Minute, 250)
	tx := wire.NewMsgTx(1)

	if ok := c.Put(hashN(1), tx, 200); !ok {
		t.Fatal("hash 1 fits the budget and should have been cached")
	}
	if ok := c.Put(hashN(2), tx, 300); ok {
		t.Fatal("hash 2 is bigger than the whole cache budget and should have been rejected")
	}
	if _, ok := c.Get(hashN(1)); !ok {
		t.Fatal("hash 1 should survive a rejected oversized Put")
	}
	if _, ok := c.Get(hashN(2)); ok {
		t.Fatal("rejected hash 2 should not have been cached")
	}
}
