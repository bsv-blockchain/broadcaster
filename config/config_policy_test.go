package config

import (
	"strings"
	"testing"

	"github.com/spf13/viper"
)

// loadValidatorDefaults exercises the real setDefaults + env wiring (minus the
// config file and validate step) so the /policy config surface is tested the
// way Load actually resolves it.
func loadValidatorDefaults(t *testing.T) ValidatorConfig {
	t.Helper()
	viper.Reset()
	t.Cleanup(viper.Reset)
	viper.SetEnvPrefix("BSV_BROADCASTER")
	viper.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	viper.AutomaticEnv()
	setDefaults()

	var cfg Config
	if err := viper.Unmarshal(&cfg); err != nil {
		t.Fatalf("unmarshal config: %v", err)
	}
	return cfg.Validator
}

func TestPolicyConfigDefaults(t *testing.T) {
	v := loadValidatorDefaults(t)

	// min_fee_per_kb and the two size limits default to 0, the
	// "not operator-configured" sentinel: intake and /policy then track what
	// the network will accept, falling back to DefaultValidator* until a peer
	// is heard (issue #212). A non-zero default here would read as an operator
	// override and pin the value, disabling tracking for everyone.
	if v.MinFeePerKB != 0 {
		t.Errorf("MinFeePerKB default = %d, want 0", v.MinFeePerKB)
	}
	if v.MaxTxSizePolicy != 0 {
		t.Errorf("MaxTxSizePolicy default = %d, want 0 (track the network)", v.MaxTxSizePolicy)
	}
	if v.MaxScriptSizePolicy != 0 {
		t.Errorf("MaxScriptSizePolicy default = %d, want 0 (track the network)", v.MaxScriptSizePolicy)
	}
	// The sigop cap is the exception: 0 already means "unlimited" here, so it
	// cannot double as an unset sentinel and is never network-tracked.
	if v.MaxTxSigopsCountsPolicy != 0 {
		t.Errorf("MaxTxSigopsCountsPolicy default = %d, want 0", v.MaxTxSigopsCountsPolicy)
	}
	// Intake rejects standard-format (non-EF) submissions with ARC 460, so
	// /policy must not advertise them: the default is false.
	if v.StandardFormatSupported {
		t.Errorf("StandardFormatSupported default = true, want false (intake rejects non-EF with 460)")
	}
	if v.ObservedFeeTTLMs != DefaultValidatorObservedFeeTTLMs {
		t.Errorf("ObservedFeeTTLMs default = %d, want %d", v.ObservedFeeTTLMs, DefaultValidatorObservedFeeTTLMs)
	}
	if v.ObservedFeeRefreshMs != DefaultValidatorObservedFeeRefreshMs {
		t.Errorf("ObservedFeeRefreshMs default = %d, want %d", v.ObservedFeeRefreshMs, DefaultValidatorObservedFeeRefreshMs)
	}
}

func TestPolicyConfigEnvOverrides(t *testing.T) {
	t.Setenv("BSV_BROADCASTER_VALIDATOR_MIN_FEE_PER_KB", "250")
	t.Setenv("BSV_BROADCASTER_VALIDATOR_MAX_TX_SIZE_POLICY", "7777")
	t.Setenv("BSV_BROADCASTER_VALIDATOR_MAX_SCRIPT_SIZE_POLICY", "8888")
	t.Setenv("BSV_BROADCASTER_VALIDATOR_MAX_TX_SIGOPS_COUNTS_POLICY", "99")
	t.Setenv("BSV_BROADCASTER_VALIDATOR_STANDARD_FORMAT_SUPPORTED", "true")
	t.Setenv("BSV_BROADCASTER_VALIDATOR_OBSERVED_FEE_TTL_MS", "60000")
	t.Setenv("BSV_BROADCASTER_VALIDATOR_OBSERVED_FEE_REFRESH_MS", "5000")

	v := loadValidatorDefaults(t)

	if v.MinFeePerKB != 250 {
		t.Errorf("MinFeePerKB = %d, want 250", v.MinFeePerKB)
	}
	if v.MaxTxSizePolicy != 7777 {
		t.Errorf("MaxTxSizePolicy = %d, want 7777", v.MaxTxSizePolicy)
	}
	if v.MaxScriptSizePolicy != 8888 {
		t.Errorf("MaxScriptSizePolicy = %d, want 8888", v.MaxScriptSizePolicy)
	}
	if v.MaxTxSigopsCountsPolicy != 99 {
		t.Errorf("MaxTxSigopsCountsPolicy = %d, want 99", v.MaxTxSigopsCountsPolicy)
	}
	if !v.StandardFormatSupported {
		t.Errorf("StandardFormatSupported = false, want true (env override)")
	}
	if v.ObservedFeeTTLMs != 60000 {
		t.Errorf("ObservedFeeTTLMs = %d, want 60000", v.ObservedFeeTTLMs)
	}
	if v.ObservedFeeRefreshMs != 5000 {
		t.Errorf("ObservedFeeRefreshMs = %d, want 5000", v.ObservedFeeRefreshMs)
	}
}

// TestMinerQuorumConfig loads the miner_quorum block from YAML through the
// real defaults, so the nested list of miner mappings is known to decode.
func TestMinerQuorumConfig(t *testing.T) {
	v := loadValidatorDefaults(t)
	mq := v.MinerQuorum
	if mq.Disabled || mq.WindowBlocks != DefaultMinerQuorumWindowBlocks ||
		mq.ThresholdPercent != DefaultMinerQuorumThresholdPercent ||
		mq.BlocksRefreshMs != DefaultMinerQuorumBlocksRefreshMs || len(mq.Miners) != 0 ||
		mq.MaxFeePerKB != DefaultMinerQuorumMaxFeePerKB {
		t.Errorf("miner_quorum defaults = %+v", mq)
	}

	viper.Reset()
	t.Cleanup(viper.Reset)
	setDefaults()
	viper.SetConfigType("yaml")
	yaml := `
validator:
  miner_quorum:
    window_blocks: 50
    threshold_percent: 67
    miners:
      - name: "/ExampleMiner/"
        hosts: ["teranode.example.com", "tn2.example.net"]
`
	if err := viper.ReadConfig(strings.NewReader(yaml)); err != nil {
		t.Fatalf("read yaml: %v", err)
	}
	var cfg Config
	if err := viper.Unmarshal(&cfg); err != nil {
		t.Fatalf("unmarshal config: %v", err)
	}
	mq = cfg.Validator.MinerQuorum
	if mq.WindowBlocks != 50 || mq.ThresholdPercent != 67 || mq.BlocksRefreshMs != DefaultMinerQuorumBlocksRefreshMs {
		t.Errorf("miner_quorum = %+v", mq)
	}
	if len(mq.Miners) != 1 || mq.Miners[0].Name != "/ExampleMiner/" ||
		len(mq.Miners[0].Hosts) != 2 || mq.Miners[0].Hosts[1] != "tn2.example.net" {
		t.Errorf("miner_quorum.miners = %+v", mq.Miners)
	}
}

func TestValidateMinerQuorum(t *testing.T) {
	for _, tc := range []struct {
		name string
		mq   MinerQuorumConfig
		ok   bool
	}{
		{"defaults", MinerQuorumConfig{}, true},
		{"max window", MinerQuorumConfig{WindowBlocks: MaxMinerQuorumWindowBlocks}, true},
		{"window too large", MinerQuorumConfig{WindowBlocks: MaxMinerQuorumWindowBlocks + 1}, false},
		{"threshold over 100", MinerQuorumConfig{ThresholdPercent: 101}, false},
		{"bare host", MinerQuorumConfig{Miners: []MinerNodeMapping{{Name: "TAAL", Hosts: []string{"taal.com"}}}}, true},
		{"url not host", MinerQuorumConfig{Miners: []MinerNodeMapping{{Name: "TAAL", Hosts: []string{"https://taal.com/api"}}}}, false},
		{"host with port", MinerQuorumConfig{Miners: []MinerNodeMapping{{Name: "TAAL", Hosts: []string{"taal.com:8090"}}}}, false},
		{"no name", MinerQuorumConfig{Miners: []MinerNodeMapping{{Hosts: []string{"taal.com"}}}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := validateMinerQuorum(tc.mq); (err == nil) != tc.ok {
				t.Errorf("validateMinerQuorum(%+v) = %v, want ok=%v", tc.mq, err, tc.ok)
			}
		})
	}
}
