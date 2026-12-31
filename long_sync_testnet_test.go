//go:build testnet

// Synchronization of a chain with several pages of headers.

package service

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"galben.org/node/internal/block"
	"galben.org/node/internal/genesis"
	"galben.org/node/internal/identity"
	"galben.org/node/internal/protocol"
)

func TestLongHeaderSync(t *testing.T) {
	if testing.Short() {
		t.Skip("requires multiple header refills")
	}
	key := must(identity.GenerateKey())
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, key))
	net := must(protocol.NewTestNetwork(block.ChainID{1}, g.Hash))
	net.Consensus.BaseDifficulty = 2
	net.Rules = block.DefaultRules()
	const height = 108
	net.Rules.StakeActivationHeight = height + 1
	var now atomic.Uint64
	open := func() *Service {
		cfg := bootstrapConfig(t)
		cfg.P2P.MaxPendingHeaders = 3
		cfg.P2P.MaxConcurrentBlockDownloads = 4
		cfg.P2P.MemoryMiB = 1088
		s := must(OpenWithDiscovery(context.Background(), cfg, net, must(g.MarshalBinary()), now.Load, nil, nil, false))
		t.Cleanup(func() {
			if err := s.Close(); err != nil {
				t.Error(err)
			}
		})
		return s
	}
	a := open()
	for range height {
		mine(t, a, key)
		now.Add(block.MinimumBlockInterval)
		if err := a.Ledger.Process(); err != nil {
			t.Fatal(err)
		}
	}
	b := open()
	tip := a.Ledger.View().Tip()
	start := time.Now()
	connect(t, b, a, false)
	for b.Ledger.View().Tip() != tip {
		if time.Since(start) > time.Minute {
			t.Fatal("sync stalled", b.Ledger.View().Height(), b.Progress())
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !a.allowed(b.host.ID()) || !a.host.Guard.InterceptPeerDial(b.host.ID()) {
		t.Fatal("source dropped or banned the syncing peer")
	}
	t.Log("synced", b.Ledger.View().Height(), "blocks in", time.Since(start))
}
