//go:build testnet

// Synchronization and relay with experimental rules.

package service

import (
	"bytes"
	"context"
	"encoding/binary"
	"sync/atomic"
	"testing"
	"time"

	"galben.org/node/internal/block"
	"galben.org/node/internal/crypto"
	"galben.org/node/internal/genesis"
	"galben.org/node/internal/identity"
	"galben.org/node/internal/mining"
	"galben.org/node/internal/monetary"
	"galben.org/node/internal/p2p"
	"galben.org/node/internal/p2p/compact"
	"galben.org/node/internal/protocol"
	"galben.org/node/internal/transaction"
	"galben.org/node/internal/validation"
)

func TestRulesSyncAndCompactRelay(t *testing.T) {
	key := must(identity.GenerateKey())
	pay := identity.DeriveAddress(key.PublicKey())
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, key))
	net := must(protocol.NewTestNetwork(block.ChainID{1}, g.Hash))
	net.Consensus.BaseDifficulty = 2
	net.Rules = block.DefaultRules()
	net.Rules.MinimumBlockInterval = 2
	net.Rules.ASRWindow = 1
	net.Rules.StakeActivationHeight = 12
	net.Rules.StakeLockBlocks = 2
	net.Rules.MaxTransactionsPerBlock = 3
	net.Rules.MaxRecipientsPerTransaction = 2
	net.Rules.MaxBlockSize = block.MinOrdinaryBlockSize + transaction.StakeDepositSize
	var now atomic.Uint64
	open := func() *Service {
		cfg := bootstrapConfig(t)
		cfg.ReconstructionTimeout = 5 * time.Second
		s := must(OpenWithDiscovery(context.Background(), cfg, net, must(g.MarshalBinary()), now.Load, nil, nil, false))
		t.Cleanup(func() {
			if err := s.Close(); err != nil {
				t.Error(err)
			}
		})
		if s.Ledger.ReconstructionTimeout() != 5*time.Second {
			t.Fatal("wrong local priority deadline")
		}
		return s
	}
	a, b := open(), open()
	build := func(stakes []*transaction.StakeDeposit) []byte {
		job := must(a.Ledger.Build(key.PublicKey(), pay, stakes))
		p := job.Challenge()
		var nonce mining.Nonce
		for i := uint64(0); i < 1024; i++ {
			binary.BigEndian.PutUint64(nonce[8:], i)
			hash := crypto.SHA3Sum512(append(p[:], nonce[:]...))
			if bytes.Compare(hash[:], p[len(p)-block.TargetSize:]) < 0 {
				raw, result := a.Ledger.CompleteFresh(job, nonce, key)
				if result.Status != validation.PendingActivation {
					t.Fatal(result)
				}
				return raw
			}
		}
		t.Fatal("no fixture nonce found")
		return nil
	}
	for i := 1; i <= 11; i++ {
		raw := build(nil)
		if i == 11 {
			wire := must(compact.Encode(raw))
			if _, err := compact.DecodeWithRules(wire, block.DefaultRules()); err == nil {
				t.Fatal("default compact decoder accepted missing stake")
			}
			c := must(compact.DecodeWithRules(wire, net.Rules))
			if !bytes.Equal(must(c.AssembleWithRules(net.ChainID, net.Rules)), raw) {
				t.Fatal("compact round trip changed the frame")
			}
		}
		now.Add(2)
		if err := a.Ledger.Process(); err != nil {
			t.Fatal(err)
		}
	}
	connect(t, b, a, false)
	waitFor(t, "custom historical sync", func() bool {
		return b.Ledger.View().Height() == 11 && b.Ledger.View().Tip() == a.Ledger.View().Tip()
	})
	waitFor(t, "block gossip", func() bool { return len(a.topics.Block.ListPeers()) > 0 })
	ctx := transaction.Context{ChainID: net.ChainID, PreviousBlockHash: a.Ledger.View().Tip(), PublicKey: key.PublicKey()}
	stake := must(transaction.NewStakeDeposit(key.PublicKey(), must(monetary.ParseGLB("5")), must(monetary.ParseGLB("0.00001"))))
	if err := ctx.Sign(stake, key); err != nil {
		t.Fatal(err)
	}
	raw := build([]*transaction.StakeDeposit{stake})
	id := p2p.Hash(raw[:block.HashSize])
	if err := a.BroadcastBlock(id); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "custom pending block", func() bool {
		data, err := b.Ledger.Frame(id)
		return err == nil && bytes.Equal(data, raw)
	})
	if b.Ledger.View().Height() != 11 {
		t.Fatal("early block activation")
	}
	now.Add(2)
	waitFor(t, "matching custom tips", func() bool {
		return a.Ledger.View().Tip() == id && b.Ledger.View().Tip() == id
	})
	if b.Ledger.View().Account(pay).LockedBalance != stake.Amount {
		t.Fatal("missing locked stake")
	}
}
