package app

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"go.uber.org/zap"

	"github.com/bsv-blockchain/broadcaster/config"
	"github.com/bsv-blockchain/broadcaster/kafka"
)

func TestModeNeedsChaintracks(t *testing.T) {
	cases := []struct {
		mode string
		want bool
	}{
		{"all", true},
		{"chaintracks", true},
		{"bump-builder", true},
		{"api-server", false},
		{"sse", false},
		{"propagation", false},
		{"p2p-client", false},
		{"watchdog", false},
		{"", false},
		{"unknown-mode", false},
	}
	for _, tc := range cases {
		t.Run(tc.mode, func(t *testing.T) {
			if got := modeNeedsChaintracks(tc.mode); got != tc.want {
				t.Errorf("modeNeedsChaintracks(%q) = %v, want %v", tc.mode, got, tc.want)
			}
		})
	}
}

func TestModeNeedsTxTracker(t *testing.T) {
	cases := []struct {
		mode string
		want bool
	}{
		{"all", true},
		{"api-server", true},
		{"bump-builder", false},
		{"sse", false},
		{"watchdog", false},
		{"propagation", false},
		{"p2p-client", false},
		{"chaintracks", false},
		{"webhook", false},
		{"", false},
		{"unknown-mode", false},
	}
	for _, tc := range cases {
		t.Run(tc.mode, func(t *testing.T) {
			if got := modeNeedsTxTracker(tc.mode); got != tc.want {
				t.Errorf("modeNeedsTxTracker(%q) = %v, want %v", tc.mode, got, tc.want)
			}
		})
	}
}

func TestModeNeedsValidator(t *testing.T) {
	cases := []struct {
		mode string
		want bool
	}{
		{"all", true},
		{"api-server", true},
		{"bump-builder", false},
		{"sse", false},
		{"watchdog", false},
		{"propagation", false},
		{"p2p-client", false},
		{"chaintracks", false},
		{"webhook", false},
		{"", false},
		{"unknown-mode", false},
	}
	for _, tc := range cases {
		t.Run(tc.mode, func(t *testing.T) {
			if got := modeNeedsValidator(tc.mode); got != tc.want {
				t.Errorf("modeNeedsValidator(%q) = %v, want %v", tc.mode, got, tc.want)
			}
		})
	}
}

func TestValidatorPolicyFromConfig(t *testing.T) {
	// The policy is always non-nil now that the size/sigop fields thread
	// through (issue #212); wantFeeNil asserts only the MinFeePerKB pointer,
	// which drives the validator's DefaultMinFeePerKB fallback when nil.
	cases := []struct {
		name        string
		acceptZero  bool
		minFeePerKB uint64
		wantFeeNil  bool
		wantFee     uint64
	}{
		{
			name:       "unset fee leaves MinFeePerKB nil so NewValidator applies its default",
			wantFeeNil: true,
		},
		{
			name:        "explicit min_fee_per_kb threads through",
			minFeePerKB: 50,
			wantFee:     50,
		},
		{
			name:        "min_fee_per_kb=0 without flag leaves MinFeePerKB nil (default floor)",
			minFeePerKB: 0,
			wantFeeNil:  true,
		},
		{
			name:       "accept_zero_fee pins fee to zero",
			acceptZero: true,
			wantFee:    0,
		},
		{
			name:        "accept_zero_fee wins over min_fee_per_kb",
			acceptZero:  true,
			minFeePerKB: 500,
			wantFee:     0,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.Config{}
			cfg.Validator.AcceptZeroFee = tc.acceptZero
			cfg.Validator.MinFeePerKB = tc.minFeePerKB

			got := validatorPolicyFromConfig(cfg)
			if got == nil {
				t.Fatalf("expected non-nil policy, got nil")
			}
			if tc.wantFeeNil {
				if got.MinFeePerKB != nil {
					t.Fatalf("expected nil MinFeePerKB, got %d", *got.MinFeePerKB)
				}
				return
			}
			if got.MinFeePerKB == nil {
				t.Fatalf("expected non-nil MinFeePerKB, got nil")
			}
			if *got.MinFeePerKB != tc.wantFee {
				t.Errorf("MinFeePerKB = %d, want %d", *got.MinFeePerKB, tc.wantFee)
			}
		})
	}
}

func TestResolveChaintracksBootstrapPeers(t *testing.T) {
	const sharedPeer = "/dns4/shared.example/tcp/9905/p2p/12D3KooWShared"
	const ctSpecific = "/dns4/chaintracks.example/tcp/9905/p2p/12D3KooWCT"

	cases := []struct {
		name             string
		network          string
		p2pPeers         []string
		chaintracksPeers []string
		want             []string
	}{
		{
			name:    "testnet default when nothing set",
			network: config.NetworkTestnet,
			want:    []string{"/dnsaddr/testnet.bootstrap.teranode.bsvb.tech"},
		},
		{
			name:    "regtest default is nil when nothing set",
			network: config.NetworkRegtest,
			want:    nil,
		},
		{
			name:     "p2p.bootstrap_peers feeds chaintracks",
			network:  config.NetworkRegtest,
			p2pPeers: []string{sharedPeer},
			want:     []string{sharedPeer},
		},
		{
			name:             "chaintracks-specific wins over p2p",
			network:          config.NetworkRegtest,
			p2pPeers:         []string{sharedPeer},
			chaintracksPeers: []string{ctSpecific},
			want:             []string{ctSpecific},
		},
		{
			name:             "chaintracks-specific wins over network default",
			network:          config.NetworkTestnet,
			chaintracksPeers: []string{ctSpecific},
			want:             []string{ctSpecific},
		},
		{
			name:     "p2p list wins over network default",
			network:  config.NetworkMainnet,
			p2pPeers: []string{sharedPeer},
			want:     []string{sharedPeer},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.Config{Network: tc.network}
			cfg.P2P.BootstrapPeers = tc.p2pPeers
			cfg.Chaintracks.P2P.MsgBus.BootstrapPeers = tc.chaintracksPeers

			got := resolveChaintracksBootstrapPeers(cfg)
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("resolveChaintracksBootstrapPeers() = %v, want %v", got, tc.want)
			}
		})
	}
}

// partitionProbe records every PartitionCount call. width is returned for
// topics that are not listed in missing; those return ErrTopicNotFound.
type partitionProbe struct {
	width   int
	missing map[string]bool
	seen    []string
}

func (p *partitionProbe) Send(context.Context, string, string, []byte) error { return nil }

func (p *partitionProbe) SendAsync(context.Context, string, string, []byte) error { return nil }

func (p *partitionProbe) SendBatch(context.Context, string, []kafka.KeyValue) error { return nil }

func (p *partitionProbe) Subscribe(string, []string, kafka.StartOffset) (kafka.Subscription, error) {
	return nil, errors.New("partitionProbe: Subscribe not used")
}

func (p *partitionProbe) Close() error { return nil }

func (p *partitionProbe) PartitionCount(topic string) (int, error) {
	p.seen = append(p.seen, topic)
	if p.missing[topic] {
		return 0, kafka.ErrTopicNotFound
	}
	return p.width, nil
}

// Modes that consume TopicBlockProcessed in a shared consumer group, and every
// other mode BuildServices knows. The preflight tests iterate both so a new
// consumer has to be added to modeConsumesBlockProcessed deliberately.
var (
	blockProcessedConsumerModes = []string{"all", "bump-builder"}
	blockProcessedOtherModes    = []string{
		"api-server", "sse", "propagation", "p2p-client", "watchdog", "chaintracks", "webhook",
	}
)

func useDefaultTopicPrefix(t *testing.T) {
	t.Helper()
	kafka.SetTopicPrefix(kafka.DefaultTopicPrefix)
	t.Cleanup(func() { kafka.SetTopicPrefix(kafka.DefaultTopicPrefix) })
}

func preflightConfig(mode string, propagationPartitions, minPartitions int) *config.Config {
	cfg := &config.Config{Mode: mode}
	cfg.Propagation.Partitions = propagationPartitions
	cfg.Kafka.MinPartitions = minPartitions
	return cfg
}

func TestModeConsumesBlockProcessed(t *testing.T) {
	cases := []struct {
		mode string
		want bool
	}{
		{"all", true},
		{"bump-builder", true},
		{"api-server", false},
		{"sse", false},
		{"propagation", false},
		{"p2p-client", false},
		{"watchdog", false},
		{"chaintracks", false},
		{"webhook", false},
		{"", false},
		{"unknown-mode", false},
	}
	for _, tc := range cases {
		t.Run(tc.mode, func(t *testing.T) {
			if got := modeConsumesBlockProcessed(tc.mode); got != tc.want {
				t.Errorf("modeConsumesBlockProcessed(%q) = %v, want %v", tc.mode, got, tc.want)
			}
		})
	}
}

func TestPartitionPreflight_ConsumingModesCheckBlockProcessed(t *testing.T) {
	useDefaultTopicPrefix(t)

	for _, mode := range blockProcessedConsumerModes {
		t.Run(mode, func(t *testing.T) {
			probe := &partitionProbe{width: 4}
			if err := partitionPreflight(probe, preflightConfig(mode, 2, 3), zap.NewNop()); err != nil {
				t.Fatalf("preflight: %v", err)
			}
			want := []string{kafka.TopicPropagation, kafka.TopicBlockProcessed}
			if !reflect.DeepEqual(probe.seen, want) {
				t.Fatalf("checked topics %v, want %v", probe.seen, want)
			}
		})
	}
}

func TestPartitionPreflight_ConsumingModesFailOnMissingBlockProcessed(t *testing.T) {
	useDefaultTopicPrefix(t)

	for _, mode := range blockProcessedConsumerModes {
		t.Run(mode, func(t *testing.T) {
			probe := &partitionProbe{
				width:   4,
				missing: map[string]bool{kafka.TopicBlockProcessed: true},
			}
			err := partitionPreflight(probe, preflightConfig(mode, 1, 3), zap.NewNop())
			if !errors.Is(err, kafka.ErrTopicNotFound) {
				t.Fatalf("error %v should wrap ErrTopicNotFound", err)
			}
			if !strings.Contains(err.Error(), kafka.TopicBlockProcessed) {
				t.Fatalf("error %q should name %s", err, kafka.TopicBlockProcessed)
			}
		})
	}
}

func TestPartitionPreflight_ConsumingModesFailOnNarrowBlockProcessed(t *testing.T) {
	useDefaultTopicPrefix(t)

	for _, mode := range blockProcessedConsumerModes {
		t.Run(mode, func(t *testing.T) {
			probe := &partitionProbe{width: 2}
			err := partitionPreflight(probe, preflightConfig(mode, 1, 3), zap.NewNop())
			if err == nil {
				t.Fatal("expected a 2-partition block_processed to fail a floor of 3")
			}
			if !strings.Contains(err.Error(), kafka.TopicBlockProcessed) {
				t.Fatalf("error %q should name %s", err, kafka.TopicBlockProcessed)
			}
		})
	}
}

// A shared config with kafka.min_partitions > 1 must not take down pods that
// never read block_processed when the topic is missing or narrow.
func TestPartitionPreflight_OtherModesSkipBlockProcessed(t *testing.T) {
	useDefaultTopicPrefix(t)

	for _, mode := range blockProcessedOtherModes {
		t.Run(mode+"/missing", func(t *testing.T) {
			probe := &partitionProbe{
				width:   4,
				missing: map[string]bool{kafka.TopicBlockProcessed: true},
			}
			if err := partitionPreflight(probe, preflightConfig(mode, 1, 3), zap.NewNop()); err != nil {
				t.Fatalf("preflight: %v", err)
			}
			if !reflect.DeepEqual(probe.seen, []string{kafka.TopicPropagation}) {
				t.Fatalf("checked topics %v, want only propagation", probe.seen)
			}
		})
		t.Run(mode+"/narrow", func(t *testing.T) {
			probe := &partitionProbe{width: 1}
			if err := partitionPreflight(probe, preflightConfig(mode, 1, 3), zap.NewNop()); err != nil {
				t.Fatalf("preflight: %v", err)
			}
			if !reflect.DeepEqual(probe.seen, []string{kafka.TopicPropagation}) {
				t.Fatalf("checked topics %v, want only propagation", probe.seen)
			}
		})
	}
}

// Every SSE and webhook subscriber gets its own consumer group, so a
// 1-partition or absent tx_status never fails the floor, in any mode.
func TestPartitionPreflight_NeverChecksTxStatus(t *testing.T) {
	useDefaultTopicPrefix(t)

	modes := append(append([]string{}, blockProcessedConsumerModes...), blockProcessedOtherModes...)
	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			probe := &partitionProbe{
				width:   4,
				missing: map[string]bool{kafka.TopicStatusUpdate: true},
			}
			if err := partitionPreflight(probe, preflightConfig(mode, 1, 3), zap.NewNop()); err != nil {
				t.Fatalf("preflight: %v", err)
			}
			for _, topic := range probe.seen {
				if topic == kafka.TopicStatusUpdate {
					t.Fatalf("preflight checked %s", kafka.TopicStatusUpdate)
				}
			}
		})
	}
}

func TestPartitionPreflight_FloorAtMostOneSkipsBlockProcessed(t *testing.T) {
	useDefaultTopicPrefix(t)

	for _, mode := range blockProcessedConsumerModes {
		for _, floor := range []int{0, 1} {
			probe := &partitionProbe{
				width:   1,
				missing: map[string]bool{kafka.TopicBlockProcessed: true},
			}
			if err := partitionPreflight(probe, preflightConfig(mode, 1, floor), zap.NewNop()); err != nil {
				t.Fatalf("mode %s, min_partitions %d: %v", mode, floor, err)
			}
			if !reflect.DeepEqual(probe.seen, []string{kafka.TopicPropagation}) {
				t.Fatalf("mode %s, min_partitions %d: checked topics %v, want only propagation", mode, floor, probe.seen)
			}
		}
	}
}

func TestPartitionPreflight_PropagationCheckedInEveryMode(t *testing.T) {
	useDefaultTopicPrefix(t)

	modes := append(append([]string{}, blockProcessedConsumerModes...), blockProcessedOtherModes...)
	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			probe := &partitionProbe{
				width:   4,
				missing: map[string]bool{kafka.TopicPropagation: true},
			}
			err := partitionPreflight(probe, preflightConfig(mode, 1, 0), zap.NewNop())
			if !errors.Is(err, kafka.ErrTopicNotFound) {
				t.Fatalf("error %v should wrap ErrTopicNotFound", err)
			}
		})
	}
}

// bootstrapPastPreflight runs Bootstrap on the in-memory broker, where
// block_processed reports one partition, with a floor of 3. The store backend
// is unknown, so a mode that passes the preflight stops at store creation
// instead of dialing a database.
func bootstrapPastPreflight(t *testing.T, mode string) error {
	t.Helper()
	cfg := preflightConfig(mode, 1, 3)
	cfg.Kafka.Backend = "memory"
	cfg.Store.Backend = "partition-preflight-test"

	_, cleanup, err := Bootstrap(context.Background(), cfg, zap.NewNop())
	if cleanup != nil {
		cleanup()
	}
	if err == nil {
		t.Fatal("expected Bootstrap to fail")
	}
	return err
}

func TestBootstrap_ConsumingModesFailOnNarrowBlockProcessed(t *testing.T) {
	for _, mode := range blockProcessedConsumerModes {
		t.Run(mode, func(t *testing.T) {
			err := bootstrapPastPreflight(t, mode)
			if !strings.Contains(err.Error(), "kafka partition check") {
				t.Fatalf("error %q should come from the partition preflight", err)
			}
			if !strings.Contains(err.Error(), kafka.TopicBlockProcessed) {
				t.Fatalf("error %q should name %s", err, kafka.TopicBlockProcessed)
			}
		})
	}
}

func TestBootstrap_OtherModesPassPreflightWithNarrowBlockProcessed(t *testing.T) {
	for _, mode := range blockProcessedOtherModes {
		t.Run(mode, func(t *testing.T) {
			err := bootstrapPastPreflight(t, mode)
			if strings.Contains(err.Error(), "kafka partition check") {
				t.Fatalf("mode %s should not run the block_processed floor: %v", mode, err)
			}
			if !strings.Contains(err.Error(), "creating store") {
				t.Fatalf("error %q should come from store creation, after the preflight", err)
			}
		})
	}
}
