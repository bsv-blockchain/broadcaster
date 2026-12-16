package aerospike

import (
	"context"
	"fmt"

	aero "github.com/aerospike/aerospike-client-go/v8"

	"github.com/bsv-blockchain/broadcaster/store"
)

func (s *Store) UpsertSVPeer(ctx context.Context, p store.SVPeer) error {
	if err := p.Validate(); err != nil {
		return err
	}
	key, err := s.key(setSVPeers, p.Addr)
	if err != nil {
		return err
	}
	bins := aero.BinMap{
		"addr":         p.Addr,
		"network":      p.Network,
		"source":       p.Source,
		"state":        p.State,
		"ua":           p.UserAgent,
		"proto_ver":    int64(p.ProtocolVersion),
		"services":     int64(p.Services), //nolint:gosec // bounded by SVPeer.Validate
		"start_ht":     int64(p.StartHeight),
		"first_seen":   store.UnixMilliOrZero(p.FirstSeen),
		"last_attempt": store.UnixMilliOrZero(p.LastAttempt),
		"last_success": store.UnixMilliOrZero(p.LastSuccess),
		"next_attempt": store.UnixMilliOrZero(p.NextAttemptAt),
		"fails":        int64(p.ConsecutiveFailures),
		"hs_lat_ms":    p.HandshakeLatencyMs,
	}
	return s.client.Put(s.writePolicy(ctx), key, bins)
}

// ListSVPeers scans the set and filters by network. Cardinality is bounded by
// sv_nodes.crawler.max_tracked (default 5000), so no pagination.
func (s *Store) ListSVPeers(ctx context.Context, network string) ([]store.SVPeer, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	stmt := aero.NewStatement(s.namespace, setSVPeers)
	rs, err := s.client.Query(s.queryPolicy(ctx), stmt)
	if rs != nil {
		defer func() { _ = rs.Close() }()
	}
	if err != nil {
		return nil, fmt.Errorf("query sv peers: %w", err)
	}
	var out []store.SVPeer
	for {
		select {
		case <-ctx.Done():
			return out, ctx.Err()
		case rec, ok := <-rs.Results():
			if !ok {
				return out, nil
			}
			if rec.Err != nil {
				return out, rec.Err
			}
			r := rec.Record
			p := store.SVPeer{
				Addr: getString(r, "addr"), Network: getString(r, "network"),
				Source: getString(r, "source"), State: getString(r, "state"), UserAgent: getString(r, "ua"),
				ProtocolVersion:     uint32(getInt64(r, "proto_ver")), //nolint:gosec // written from a uint32
				Services:            uint64(getInt64(r, "services")),  //nolint:gosec // stored non-negative
				StartHeight:         int32(getInt64(r, "start_ht")),   //nolint:gosec // written from an int32
				FirstSeen:           store.TimeFromUnixMilli(getInt64(r, "first_seen")),
				LastAttempt:         store.TimeFromUnixMilli(getInt64(r, "last_attempt")),
				LastSuccess:         store.TimeFromUnixMilli(getInt64(r, "last_success")),
				NextAttemptAt:       store.TimeFromUnixMilli(getInt64(r, "next_attempt")),
				ConsecutiveFailures: int(getInt64(r, "fails")),
				HandshakeLatencyMs:  getInt64(r, "hs_lat_ms"),
			}
			if p.Addr != "" && p.Network == network {
				out = append(out, p)
			}
		}
	}
}

func (s *Store) DeleteSVPeers(ctx context.Context, addrs []string) error {
	for _, a := range addrs {
		key, err := s.key(setSVPeers, a)
		if err != nil {
			return err
		}
		if _, err := s.client.Delete(s.writePolicy(ctx), key); err != nil {
			return fmt.Errorf("delete sv peer %s: %w", a, err)
		}
	}
	return nil
}
