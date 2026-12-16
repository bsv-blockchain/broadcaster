package postgres

import (
	"context"
	"fmt"

	"github.com/bsv-blockchain/broadcaster/store"
)

func (s *Store) UpsertSVPeer(ctx context.Context, p store.SVPeer) error {
	if err := p.Validate(); err != nil {
		return err
	}
	const q = `
INSERT INTO sv_peers (addr, network, source, state, user_agent, protocol_version, services, start_height,
    first_seen_ms, last_attempt_ms, last_success_ms, next_attempt_ms, consecutive_failures, handshake_latency_ms)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
ON CONFLICT (addr) DO UPDATE SET
    network = EXCLUDED.network,
    source = EXCLUDED.source,
    state = EXCLUDED.state,
    user_agent = EXCLUDED.user_agent,
    protocol_version = EXCLUDED.protocol_version,
    services = EXCLUDED.services,
    start_height = EXCLUDED.start_height,
    first_seen_ms = EXCLUDED.first_seen_ms,
    last_attempt_ms = EXCLUDED.last_attempt_ms,
    last_success_ms = EXCLUDED.last_success_ms,
    next_attempt_ms = EXCLUDED.next_attempt_ms,
    consecutive_failures = EXCLUDED.consecutive_failures,
    handshake_latency_ms = EXCLUDED.handshake_latency_ms`
	services := int64(p.Services) //nolint:gosec // bounded by SVPeer.Validate
	if _, err := s.pool.Exec(ctx, q, p.Addr, p.Network, p.Source, p.State, p.UserAgent, int64(p.ProtocolVersion), services, p.StartHeight,
		store.UnixMilliOrZero(p.FirstSeen), store.UnixMilliOrZero(p.LastAttempt), store.UnixMilliOrZero(p.LastSuccess),
		store.UnixMilliOrZero(p.NextAttemptAt), p.ConsecutiveFailures, p.HandshakeLatencyMs); err != nil {
		return fmt.Errorf("upsert sv peer %s: %w", p.Addr, err)
	}
	return nil
}

func (s *Store) ListSVPeers(ctx context.Context, network string) ([]store.SVPeer, error) {
	const q = `SELECT addr, network, source, state, user_agent, protocol_version, services, start_height,
       first_seen_ms, last_attempt_ms, last_success_ms, next_attempt_ms, consecutive_failures, handshake_latency_ms
FROM sv_peers WHERE network = $1`
	rows, err := s.pool.Query(ctx, q, network)
	if err != nil {
		return nil, fmt.Errorf("list sv peers: %w", err)
	}
	defer rows.Close()
	var out []store.SVPeer
	for rows.Next() {
		var (
			p                                     store.SVPeer
			proto, services                       int64
			firstMs, attemptMs, successMs, nextMs int64
		)
		if err := rows.Scan(&p.Addr, &p.Network, &p.Source, &p.State, &p.UserAgent, &proto, &services, &p.StartHeight,
			&firstMs, &attemptMs, &successMs, &nextMs, &p.ConsecutiveFailures, &p.HandshakeLatencyMs); err != nil {
			return nil, fmt.Errorf("scan sv peer: %w", err)
		}
		p.ProtocolVersion = uint32(proto) //nolint:gosec // written from a uint32
		p.Services = uint64(services)     //nolint:gosec // stored non-negative
		p.FirstSeen = store.TimeFromUnixMilli(firstMs)
		p.LastAttempt = store.TimeFromUnixMilli(attemptMs)
		p.LastSuccess = store.TimeFromUnixMilli(successMs)
		p.NextAttemptAt = store.TimeFromUnixMilli(nextMs)
		out = append(out, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iter sv peers: %w", err)
	}
	return out, nil
}

func (s *Store) DeleteSVPeers(ctx context.Context, addrs []string) error {
	if len(addrs) == 0 {
		return nil
	}
	if _, err := s.pool.Exec(ctx, `DELETE FROM sv_peers WHERE addr = ANY($1)`, addrs); err != nil {
		return fmt.Errorf("delete sv peers: %w", err)
	}
	return nil
}
