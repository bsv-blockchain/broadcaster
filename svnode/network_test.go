package svnode

import (
	"context"
	"errors"
	"net"
	"reflect"
	"testing"

	"github.com/bsv-blockchain/go-chaincfg"

	"github.com/bsv-blockchain/broadcaster/config"
)

func TestSeedHosts(t *testing.T) {
	if got := seedHosts(config.SVNodesConfig{}, &chaincfg.MainNetParams); len(got) == 0 {
		t.Fatal("mainnet should have default DNS seeds")
	}
	if got := seedHosts(config.SVNodesConfig{}, &chaincfg.TeraTestNetParams); len(got) != 0 {
		t.Fatalf("teratestnet has no SV seeds, got %v", got)
	}
	override := config.SVNodesConfig{DNSSeeds: []string{"seed.example"}}
	if got := seedHosts(override, &chaincfg.MainNetParams); !reflect.DeepEqual(got, []string{"seed.example"}) {
		t.Fatalf("override = %v", got)
	}
}

func TestResolveHosts(t *testing.T) {
	lookup := func(_ context.Context, host string) ([]net.IP, error) {
		if host == "bad.example" {
			return nil, errors.New("nxdomain")
		}
		return []net.IP{net.ParseIP("203.0.113.1"), net.ParseIP("203.0.113.2")}, nil
	}
	got := resolveHosts(context.Background(), []string{"seed.example", "bad.example"}, "8333", lookup)
	want := []string{"203.0.113.1:8333", "203.0.113.2:8333"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("resolveHosts = %v, want %v", got, want)
	}
	// host:port inputs keep their own port; IP literals skip DNS.
	got = resolveHosts(context.Background(), []string{"198.51.100.9:18333"}, "8333", lookup)
	if !reflect.DeepEqual(got, []string{"198.51.100.9:18333"}) {
		t.Fatalf("literal = %v", got)
	}
}

func TestRoutable(t *testing.T) {
	cases := []struct {
		addr         string
		allowPrivate bool
		want         bool
	}{
		{"203.0.113.1:8333", false, false}, // TEST-NET-3 (RFC 5737); drop this case if addrmgr.IsRoutable admits it
		{"8.8.8.8:8333", false, true},
		{"10.0.0.1:8333", false, false},
		{"10.0.0.1:8333", true, true},
		{"127.0.0.1:18444", true, true},
		{"0.0.0.0:8333", true, false},
		{"8.8.8.8:0", false, false},
		{"not-an-ip:8333", false, false},
		{"224.0.0.1:8333", false, false},
		{"224.0.0.1:8333", true, false},
		{"[ff02::1]:8333", true, false},
		{"240.0.0.1:8333", false, false},
		{"240.0.0.1:8333", true, false},
		{"255.255.255.255:8333", true, false},
		{"[fd87:d87e:eb43::1]:8333", false, false},
		{"[fd87:d87e:eb43::1]:8333", true, false},
	}
	for _, c := range cases {
		if got := routable(c.addr, c.allowPrivate); got != c.want {
			t.Errorf("routable(%q, %v) = %v, want %v", c.addr, c.allowPrivate, got, c.want)
		}
	}
}
