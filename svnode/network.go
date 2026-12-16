package svnode

import (
	"context"
	"net"
	"strconv"
	"time"

	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/go-wire"
	"github.com/bsv-blockchain/teranode/services/legacy/addrmgr"

	"github.com/bsv-blockchain/broadcaster/config"
)

// dnsLookupTimeout bounds each DNS seed resolution so one slow resolver
// cannot hold up a bootstrap. Static peers are never resolved: they are
// stored as written (host:port) and dialed as-is.
const dnsLookupTimeout = 5 * time.Second

// lookupFunc resolves a hostname; injectable so tests never hit DNS.
type lookupFunc func(ctx context.Context, host string) ([]net.IP, error)

func defaultLookup(ctx context.Context, host string) ([]net.IP, error) {
	return net.DefaultResolver.LookupIP(ctx, "ip", host)
}

// seedHosts returns the configured DNS seeds, else the network's defaults.
// Teranode-only networks (teratestnet, tstn) have none.
func seedHosts(cfg config.SVNodesConfig, params *chaincfg.Params) []string {
	if len(cfg.DNSSeeds) > 0 {
		return cfg.DNSSeeds
	}
	out := make([]string, 0, len(params.DNSSeeds))
	for _, s := range params.DNSSeeds {
		out = append(out, s.Host)
	}
	return out
}

// resolveHosts turns seed hostnames and host:port entries into ip:port
// addresses. Bare hosts use defaultPort. Failed lookups are skipped: one dead
// seed must not stop the others.
func resolveHosts(ctx context.Context, hosts []string, defaultPort string, lookup lookupFunc) []string {
	var out []string
	for _, h := range hosts {
		host, port := h, defaultPort
		if hh, pp, err := net.SplitHostPort(h); err == nil {
			host, port = hh, pp
		}
		if ip := net.ParseIP(host); ip != nil {
			out = append(out, net.JoinHostPort(ip.String(), port))
			continue
		}
		lctx, cancel := context.WithTimeout(ctx, dnsLookupTimeout)
		ips, err := lookup(lctx, host)
		cancel()
		if err != nil {
			continue
		}
		for _, ip := range ips {
			out = append(out, net.JoinHostPort(ip.String(), port))
		}
	}
	return out
}

// routable reports whether addr is an ip:port we may dial. Gossip is
// unauthenticated, so by default only globally routable addresses (Teranode's
// addrmgr rules) are accepted; allowPrivate admits private and loopback
// addresses too, for regtest and labs.
func routable(addr string, allowPrivate bool) bool {
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	ip := net.ParseIP(host)
	port, perr := strconv.ParseUint(portStr, 10, 16)
	if ip == nil || perr != nil || port == 0 {
		return false
	}
	na := wire.NewNetAddressIPPort(ip, uint16(port), 0)
	// Never dialable over TCP in either mode: multicast, the reserved
	// 240.0.0.0/4 block (which holds the broadcast address) and OnionCat Tor
	// addresses, which need a Tor proxy we don't run. addrmgr.IsRoutable
	// admits all three.
	if ip.IsUnspecified() || ip.IsMulticast() || reservedIPv4.Contains(ip) || addrmgr.IsOnionCatTor(na) {
		return false
	}
	if allowPrivate {
		return true
	}
	return addrmgr.IsRoutable(na)
}

// reservedIPv4 is 240.0.0.0/4 (RFC 1112 "future use"), including
// 255.255.255.255.
var reservedIPv4 = &net.IPNet{IP: net.IPv4(240, 0, 0, 0), Mask: net.CIDRMask(4, 32)}

// netAddrString formats a gossiped address as ip:port.
func netAddrString(na *wire.NetAddress) string {
	return net.JoinHostPort(na.IP.String(), strconv.Itoa(int(na.Port)))
}
