package svnode

import (
	"container/list"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-wire"
)

// txCache holds announced transactions so getdata can be answered. It is
// bounded by age and by total bytes; the oldest entry goes first either way.
// Its contents are exactly the txs this pod announced, so a getdata for
// anything else gets notfound.
type txCache struct {
	mu       sync.Mutex
	ttl      time.Duration
	maxBytes int
	bytes    int
	items    map[chainhash.Hash]*list.Element
	order    *list.List
	now      func() time.Time
}

type cacheEntry struct {
	hash    chainhash.Hash
	tx      *wire.MsgTx
	size    int
	expires time.Time
}

func newTxCache(ttl time.Duration, maxBytes int) *txCache {
	return &txCache{ttl: ttl, maxBytes: maxBytes, items: map[chainhash.Hash]*list.Element{}, order: list.New(), now: time.Now}
}

func (c *txCache) Put(h chainhash.Hash, tx *wire.MsgTx, size int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	if el, ok := c.items[h]; ok {
		el.Value.(*cacheEntry).expires = now.Add(c.ttl)
		c.order.MoveToBack(el)
	} else {
		c.items[h] = c.order.PushBack(&cacheEntry{hash: h, tx: tx, size: size, expires: now.Add(c.ttl)})
		c.bytes += size
	}
	for front := c.order.Front(); front != nil; front = c.order.Front() {
		e := front.Value.(*cacheEntry)
		if c.bytes <= c.maxBytes && e.expires.After(now) {
			break
		}
		c.order.Remove(front)
		delete(c.items, e.hash)
		c.bytes -= e.size
	}
}

func (c *txCache) Get(h chainhash.Hash) (*wire.MsgTx, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.items[h]
	if !ok {
		return nil, false
	}
	e := el.Value.(*cacheEntry)
	if !e.expires.After(c.now()) {
		return nil, false
	}
	return e.tx, true
}
