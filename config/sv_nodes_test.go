package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"
)

func TestLoad_SVNodesDefaults(t *testing.T) {
	sv := loadSVNodes(t)
	if !sv.Enabled {
		t.Error("sv_nodes.enabled should default to true")
	}
	if sv.Crawler.Workers != 16 || sv.Crawler.ReprobeIntervalSeconds != 1800 || sv.Crawler.MaxBackoffSeconds != 86400 ||
		sv.Crawler.PruneAfterHours != 168 || sv.Crawler.MaxTracked != 5000 {
		t.Errorf("crawler defaults = %+v", sv.Crawler)
	}
	if sv.Relay.Peers != 8 || sv.Relay.QueueSize != 1000 || sv.Relay.CacheTTLSeconds != 120 || sv.Relay.CacheMaxBytes != 64<<20 {
		t.Errorf("relay defaults = %+v", sv.Relay)
	}
}

// loadSVNodes runs Load against a minimal config file, so env overrides set
// by the caller are applied the way the binary applies them.
func loadSVNodes(t *testing.T) SVNodesConfig {
	t.Helper()
	viper.Reset()
	t.Cleanup(viper.Reset)
	cfgFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(cfgFile, []byte("kafka:\n  backend: memory\nstore:\n  backend: pebble\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := &cobra.Command{}
	BindFlags(cmd)
	if err := cmd.Flags().Set("config", cfgFile); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(cmd)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	return cfg.SVNodes
}

func TestLoad_SVNodesEnvStaticPeers(t *testing.T) {
	t.Setenv("BSV_BROADCASTER_SV_NODES_STATIC_PEERS", "a:1,b:2")
	sv := loadSVNodes(t)
	if len(sv.StaticPeers) != 2 || sv.StaticPeers[0] != "a:1" || sv.StaticPeers[1] != "b:2" {
		t.Fatalf("static_peers = %q, want [a:1 b:2]", sv.StaticPeers)
	}
}

func TestLoad_SVNodesEnvDisabled(t *testing.T) {
	t.Setenv("BSV_BROADCASTER_SV_NODES_ENABLED", "false")
	if sv := loadSVNodes(t); sv.Enabled {
		t.Fatal("BSV_BROADCASTER_SV_NODES_ENABLED=false did not disable sv_nodes")
	}
}

func validSVNodes() SVNodesConfig {
	return SVNodesConfig{
		Enabled: true,
		Crawler: SVCrawlerConfig{Workers: 16, ReprobeIntervalSeconds: 1800, MaxBackoffSeconds: 86400, PruneAfterHours: 168, MaxTracked: 5000},
		Relay:   SVRelayConfig{Peers: 8, QueueSize: 1000, CacheTTLSeconds: 120, CacheMaxBytes: 64 << 20},
	}
}

func TestValidate_SVNodes(t *testing.T) {
	cases := map[string]struct {
		mutate  func(*SVNodesConfig)
		wantErr bool
	}{
		"defaults":                      {func(*SVNodesConfig) {}, false},
		"disabled ignores bad":          {func(s *SVNodesConfig) { s.Enabled = false; s.Crawler.Workers = 0 }, false},
		"static host:port":              {func(s *SVNodesConfig) { s.StaticPeers = []string{"sv.example.com:8333", "203.0.113.1:8333"} }, false},
		"static without port":           {func(s *SVNodesConfig) { s.StaticPeers = []string{"sv.example.com"} }, true},
		"zero workers":                  {func(s *SVNodesConfig) { s.Crawler.Workers = 0 }, true},
		"zero reprobe_interval_seconds": {func(s *SVNodesConfig) { s.Crawler.ReprobeIntervalSeconds = 0 }, true},
		"zero max_backoff_seconds":      {func(s *SVNodesConfig) { s.Crawler.MaxBackoffSeconds = 0 }, true},
		"zero prune_after_hours":        {func(s *SVNodesConfig) { s.Crawler.PruneAfterHours = 0 }, true},
		"negative relay peers":          {func(s *SVNodesConfig) { s.Relay.Peers = -1 }, true},
		"zero queue":                    {func(s *SVNodesConfig) { s.Relay.QueueSize = 0 }, true},
		"zero cache_ttl_seconds":        {func(s *SVNodesConfig) { s.Relay.CacheTTLSeconds = 0 }, true},
		"zero cache_max_bytes":          {func(s *SVNodesConfig) { s.Relay.CacheMaxBytes = 0 }, true},
		"zero max tracked":              {func(s *SVNodesConfig) { s.Crawler.MaxTracked = 0 }, true},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			cfg := baseValidConfig()
			cfg.SVNodes = validSVNodes()
			tc.mutate(&cfg.SVNodes)
			err := validate(cfg)
			if (err != nil) != tc.wantErr {
				t.Fatalf("validate() = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}
