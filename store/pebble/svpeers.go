package pebble

import (
	"context"
	"encoding/json"

	pebbledb "github.com/cockroachdb/pebble"

	"github.com/bsv-blockchain/broadcaster/store"
)

// storedSVPeer is the JSON value under svp:<addr>. Times are Unix ms with 0
// meaning "never", the encoding every backend shares (store.UnixMilliOrZero).
type storedSVPeer struct {
	Addr                string `json:"addr"`
	Network             string `json:"network"`
	Source              string `json:"source"`
	State               string `json:"state"`
	UserAgent           string `json:"user_agent"`
	ProtocolVersion     uint32 `json:"protocol_version"`
	Services            uint64 `json:"services"`
	StartHeight         int32  `json:"start_height"`
	FirstSeenMs         int64  `json:"first_seen_ms"`
	LastAttemptMs       int64  `json:"last_attempt_ms"`
	LastSuccessMs       int64  `json:"last_success_ms"`
	NextAttemptMs       int64  `json:"next_attempt_ms"`
	ConsecutiveFailures int    `json:"consecutive_failures"`
	HandshakeLatencyMs  int64  `json:"handshake_latency_ms"`
}

func (s *Store) UpsertSVPeer(ctx context.Context, p store.SVPeer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := p.Validate(); err != nil {
		return err
	}
	payload, err := json.Marshal(storedSVPeer{
		Addr: p.Addr, Network: p.Network, Source: p.Source, State: p.State,
		UserAgent: p.UserAgent, ProtocolVersion: p.ProtocolVersion, Services: p.Services, StartHeight: p.StartHeight,
		FirstSeenMs:         store.UnixMilliOrZero(p.FirstSeen),
		LastAttemptMs:       store.UnixMilliOrZero(p.LastAttempt),
		LastSuccessMs:       store.UnixMilliOrZero(p.LastSuccess),
		NextAttemptMs:       store.UnixMilliOrZero(p.NextAttemptAt),
		ConsecutiveFailures: p.ConsecutiveFailures,
		HandshakeLatencyMs:  p.HandshakeLatencyMs,
	})
	if err != nil {
		return err
	}
	return s.db.Set(svPeerKey(p.Addr), payload, s.writeOpts)
}

func (s *Store) ListSVPeers(ctx context.Context, network string) ([]store.SVPeer, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	prefix := svPeerPrefix()
	iter, err := s.db.NewIter(&pebbledb.IterOptions{LowerBound: prefix, UpperBound: endOfPrefix(prefix)})
	if err != nil {
		return nil, err
	}
	defer func() { _ = iter.Close() }()

	var out []store.SVPeer
	for iter.First(); iter.Valid(); iter.Next() {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		var row storedSVPeer
		if err := json.Unmarshal(iter.Value(), &row); err != nil || row.Network != network {
			continue
		}
		out = append(out, store.SVPeer{
			Addr: row.Addr, Network: row.Network, Source: row.Source, State: row.State,
			UserAgent: row.UserAgent, ProtocolVersion: row.ProtocolVersion, Services: row.Services, StartHeight: row.StartHeight,
			FirstSeen:           store.TimeFromUnixMilli(row.FirstSeenMs),
			LastAttempt:         store.TimeFromUnixMilli(row.LastAttemptMs),
			LastSuccess:         store.TimeFromUnixMilli(row.LastSuccessMs),
			NextAttemptAt:       store.TimeFromUnixMilli(row.NextAttemptMs),
			ConsecutiveFailures: row.ConsecutiveFailures,
			HandshakeLatencyMs:  row.HandshakeLatencyMs,
		})
	}
	return out, iter.Error()
}

func (s *Store) DeleteSVPeers(ctx context.Context, addrs []string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(addrs) == 0 {
		return nil
	}
	b := s.db.NewBatch()
	defer func() { _ = b.Close() }()
	for _, a := range addrs {
		if err := b.Delete(svPeerKey(a), nil); err != nil {
			return err
		}
	}
	return b.Commit(s.writeOpts)
}
