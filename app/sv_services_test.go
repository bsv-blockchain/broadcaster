package app

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	"go.uber.org/zap"

	"github.com/bsv-blockchain/broadcaster/config"
)

// loadTestConfig loads the defaulted config the way the binary does, with an
// in-memory kafka and a pebble store, so BuildServices sees real defaults.
func loadTestConfig(t *testing.T) *config.Config {
	t.Helper()
	viper.Reset()
	t.Cleanup(viper.Reset)
	cfgFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(cfgFile, []byte("network: mainnet\nkafka:\n  backend: memory\nstore:\n  backend: pebble\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := &cobra.Command{}
	config.BindFlags(cmd)
	if err := cmd.Flags().Set("config", cfgFile); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(cmd)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	return cfg
}

// TestBuildServices_SVNodes: the SV tracker runs with p2p-client, the relay
// pool with propagation, both in all mode, and neither when sv_nodes is off
// (relay alone also off at relay.peers 0). The pool must follow propagation
// so propagation stops feeding it before it stops.
func TestBuildServices_SVNodes(t *testing.T) {
	cases := []struct {
		name        string
		mode        string
		mutate      func(*config.Config)
		wantTracker bool
		wantRelay   bool
	}{
		{name: "p2p-client", mode: "p2p-client", wantTracker: true},
		{name: "propagation", mode: "propagation", wantRelay: true},
		{name: "all", mode: "all", wantTracker: true, wantRelay: true},
		{name: "p2p-client disabled", mode: "p2p-client", mutate: func(c *config.Config) { c.SVNodes.Enabled = false }},
		{name: "propagation disabled", mode: "propagation", mutate: func(c *config.Config) { c.SVNodes.Enabled = false }},
		{name: "all disabled", mode: "all", mutate: func(c *config.Config) { c.SVNodes.Enabled = false }},
		{name: "propagation zero peers", mode: "propagation", mutate: func(c *config.Config) { c.SVNodes.Relay.Peers = 0 }},
		{name: "all zero peers", mode: "all", mutate: func(c *config.Config) { c.SVNodes.Relay.Peers = 0 }, wantTracker: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := loadTestConfig(t)
			cfg.Mode = tc.mode
			if tc.mutate != nil {
				tc.mutate(cfg)
			}
			svcs := BuildServices(&Deps{Cfg: cfg, Logger: zap.NewNop()})
			index := map[string]int{}
			for i, s := range svcs {
				index[s.Name()] = i
			}
			_, gotTracker := index["sv-tracker"]
			relayAt, gotRelay := index["sv-relay"]
			if gotTracker != tc.wantTracker || gotRelay != tc.wantRelay {
				t.Fatalf("sv-tracker=%v sv-relay=%v, want %v/%v (services %v)", gotTracker, gotRelay, tc.wantTracker, tc.wantRelay, index)
			}
			if gotRelay {
				propAt, ok := index["propagation"]
				if !ok || propAt > relayAt {
					t.Fatalf("propagation at %d (present %v), sv-relay at %d: propagation must come first", propAt, ok, relayAt)
				}
			}
		})
	}
}
