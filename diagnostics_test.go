// Consistency of the diagnostic snapshot.

package service

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"galben.org/node/internal/block"
	"galben.org/node/internal/genesis"
	"galben.org/node/internal/identity"
	"galben.org/node/internal/monetary"
	"galben.org/node/internal/p2p/discovery"
	"galben.org/node/internal/p2p/transport"
	"galben.org/node/internal/transaction"
	"galben.org/node/internal/validation"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

func TestDiagnosticSnapshot(t *testing.T) {
	k := must(identity.GenerateKey())
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, k))
	var now atomic.Uint64
	a, b := node(t, g, &now), node(t, g, &now)
	initial := a.Snapshot()
	if initial.PeerID == "" || len(initial.ListenAddresses) == 0 || len(initial.Peers) != 0 ||
		initial.Chain.Height != 0 || initial.Chain.Tip != g.Hash || initial.Genesis != g.Hash ||
		initial.Chain.Mempool.Transactions != 0 || initial.State == Synced || initial.MaintenanceError != nil {
		t.Fatal(initial)
	}

	// An ordinary transport connection that never exchanges Galben status.
	h := must(transport.New(a.cfg, must(discovery.Identity(t.TempDir()))))
	t.Cleanup(func() { h.Close() })
	addr := must(ma.NewMultiaddr(fmt.Sprintf("/ip4/127.0.0.1/tcp/%d", a.cfg.Port)))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := h.Connect(ctx, peer.AddrInfo{ID: a.host.ID(), Addrs: []ma.Multiaddr{addr}}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "transport-only connection", func() bool {
		d := a.Snapshot()
		return len(d.Peers) == 1 && d.Peers[0].ID == h.ID().String() && !d.Peers[0].Compatible &&
			d.Peers[0].Inbound == 1 && !d.Peers[0].LatencyMeasured
	})
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "transport disconnected", func() bool { return len(a.Snapshot().Peers) == 0 })

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
				d := a.Snapshot()
				if d.Chain.Tip != g.Hash || d.Chain.Height != 0 {
					t.Error("inconsistent chain snapshot")
					return
				}
				if d.State == Synced {
					accepted := false
					for _, p := range d.Peers {
						accepted = accepted || p.Compatible
					}
					if !accepted {
						t.Error("synced without an accepted peer")
						return
					}
				}
				time.Sleep(time.Millisecond)
			}
		}
	})
	defer func() { close(stop); wg.Wait() }()

	connect(t, b, a, false)
	waitFor(t, "accepted peers", func() bool {
		x, y := a.Snapshot(), b.Snapshot()
		return len(x.Peers) == 1 && len(y.Peers) == 1 && x.Peers[0].Compatible && y.Peers[0].Compatible &&
			x.Peers[0].Inbound == 1 && y.Peers[0].Outbound == 1 &&
			x.Peers[0].AnnouncedHeight == 0 && y.Peers[0].AnnouncedTip == g.Hash
	})
	a.ping(b.host.ID())
	d := a.Snapshot()
	if !d.Peers[0].LatencyMeasured || d.Peers[0].Latency <= 0 {
		t.Fatal("missing RTT", d.Peers)
	}
	d.ListenAddresses[0] = "changed"
	d.Peers[0].Connections[0].RemoteAddress = "changed"
	d.Peers[0].ID = "changed"
	again := a.Snapshot()
	if again.ListenAddresses[0] == "changed" || again.Peers[0].ID == "changed" ||
		again.Peers[0].Connections[0].RemoteAddress == "changed" {
		t.Fatal("mutable snapshot")
	}
	// Pool accounting uses the entire pool, not the first network page.
	txctx := g.Header.Context(block.ChainID{1})
	wd := must(transaction.NewGenesisWithdrawal(0, 20, must(txctx.Hash(g.Body[0])), transaction.Recipient{RecipientAddress: identity.Address{19}, Amount: must(monetary.ParseGLB("0.1"))}))
	if r := a.Ledger.Add(wd); r.Status != validation.Valid {
		t.Fatal(r)
	}
	if pool := a.Snapshot().Chain.Mempool; pool.Transactions != 1 || pool.UsedBytes == 0 {
		t.Fatal(pool)
	}

	if err := a.host.Network().ClosePeer(b.host.ID()); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "no peers", func() bool {
		d := a.Snapshot()
		return len(d.Peers) == 0 && d.State != Synced && d.Progress.LocalHeight == d.Chain.Height
	})
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if d := a.Snapshot(); d.State != Stopping || len(d.Peers) != 0 || len(d.ListenAddresses) != 0 {
		t.Fatal(d)
	}
}
