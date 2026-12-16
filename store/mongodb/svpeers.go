package mongodb

import (
	"context"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/bsv-blockchain/broadcaster/store"
)

// UpsertSVPeer implements store.Store as a full-document replace.
func (s *Store) UpsertSVPeer(ctx context.Context, p store.SVPeer) error {
	if err := p.Validate(); err != nil {
		return err
	}
	d := svPeerToDoc(p)
	err := s.withDupKeyRetry(ctx, func(octx context.Context) error {
		_, err := s.svPeers.ReplaceOne(octx, idFilter(p.Addr), d, options.Replace().SetUpsert(true))
		return err
	})
	if err != nil {
		return fmt.Errorf("upsert sv peer %s: %w", p.Addr, err)
	}
	return nil
}

// ListSVPeers implements store.Store.
func (s *Store) ListSVPeers(ctx context.Context, network string) ([]store.SVPeer, error) {
	qctx, cancel := s.queryCtx(ctx)
	defer cancel()
	cur, err := s.svPeers.Find(qctx, doc(kv(fNetwork, network)))
	if err != nil {
		return nil, fmt.Errorf("list sv peers: %w", err)
	}
	var docs []svPeerDoc
	if err := cur.All(qctx, &docs); err != nil {
		return nil, fmt.Errorf("list sv peers: %w", err)
	}
	out := make([]store.SVPeer, 0, len(docs))
	for _, d := range docs {
		out = append(out, d.toModel())
	}
	return out, nil
}

// DeleteSVPeers implements store.Store.
func (s *Store) DeleteSVPeers(ctx context.Context, addrs []string) error {
	if len(addrs) == 0 {
		return nil
	}
	octx, cancel := s.opCtx(ctx)
	defer cancel()
	if _, err := s.svPeers.DeleteMany(octx, doc(kv(fID, doc(kv(opIn, addrs))))); err != nil {
		return fmt.Errorf("delete sv peers: %w", err)
	}
	return nil
}
