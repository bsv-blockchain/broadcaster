package propagation

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

type recordingRelayer struct {
	mu  sync.Mutex
	got [][][]byte
}

func (r *recordingRelayer) Relay(raws [][]byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.got = append(r.got, raws)
}

func TestRelayAccepted_OnlyAcceptedInOrder(t *testing.T) {
	rel := &recordingRelayer{}
	p := &Propagator{}
	p.SetRelayer(rel)
	raws := [][]byte{{0xa}, {0xb}, {0xc}, {0xd}}
	results := []txResult{
		{class: txResultClassAccepted},
		{class: txResultClassRejected},
		{class: txResultClassMissingParent},
		{class: txResultClassAccepted},
	}
	p.relayAccepted(raws, results)
	if len(rel.got) != 1 || len(rel.got[0]) != 2 || !bytes.Equal(rel.got[0][0], []byte{0xa}) || !bytes.Equal(rel.got[0][1], []byte{0xd}) {
		t.Fatalf("relayed %v, want [[a d]]", rel.got)
	}
}

func TestRelayAccepted_NothingAcceptedOrNoRelayer(t *testing.T) {
	rel := &recordingRelayer{}
	p := &Propagator{}
	p.SetRelayer(rel)
	p.relayAccepted([][]byte{{0x1}}, []txResult{{class: txResultClassRejected}})
	if len(rel.got) != 0 {
		t.Fatalf("relayed %v for a batch with no accepts", rel.got)
	}
	(&Propagator{}).relayAccepted([][]byte{{0x1}}, []txResult{{class: txResultClassAccepted}}) // nil relayer: no panic
}

// The batch path relays what Teranode accepted: every tx here, since the
// fake Teranode answers 200 for the whole batch.
func TestProcessBatch_RelaysAcceptedToSV(t *testing.T) {
	merkleSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	defer merkleSrv.Close()
	teranodeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	defer teranodeSrv.Close()

	p := newPropagator(merkleSrv.URL, teranodeSrv.URL, newMockStore())
	rel := &recordingRelayer{}
	p.SetRelayer(rel)
	for _, txid := range []string{"txa", "txb", "txc"} {
		if err := p.handleMessage(context.Background(), consumerMsg(makePropMsg(txid))); err != nil {
			t.Fatal(err)
		}
	}
	if err := flushSync(t, p); err != nil {
		t.Fatal(err)
	}
	p.WaitForBatches()
	rel.mu.Lock()
	defer rel.mu.Unlock()
	var n int
	for _, batch := range rel.got {
		n += len(batch)
	}
	if n != 3 {
		t.Fatalf("relayed %d txs, want 3 (batches %v)", n, rel.got)
	}
}
