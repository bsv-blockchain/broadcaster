package propagation

// Relayer receives the raw bytes of transactions a Teranode accepted, for
// best-effort relay to SV nodes (svnode.RelayPool). Implementations must not
// block and must not influence a transaction's status. They may hold on to
// the byte slices: the propagator never reuses a RawTx buffer (each comes
// fresh from a store read or JSON decode).
type Relayer interface {
	Relay(rawTxs [][]byte)
}

// SetRelayer installs the SV relay. Call before Start; nil disables relay.
func (p *Propagator) SetRelayer(r Relayer) { p.relayer = r }

// relayAccepted hands every tx some Teranode accepted to the relayer, in
// batch order so parents precede children. Only accepted txs go out: an SV
// node scores peers that relay invalid txs, and Teranode is the verdict.
func (p *Propagator) relayAccepted(rawTxs [][]byte, results []txResult) {
	if p.relayer == nil {
		return
	}
	var accepted [][]byte
	for i, res := range results {
		if res.class == txResultClassAccepted {
			accepted = append(accepted, rawTxs[i])
		}
	}
	if len(accepted) > 0 {
		p.relayer.Relay(accepted)
	}
}
