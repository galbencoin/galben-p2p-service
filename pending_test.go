// Effect of waiting blocks on mining and relay.

package service

import (
	"bytes"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"galben.org/node/internal/block"
	"galben.org/node/internal/genesis"
	"galben.org/node/internal/identity"
	"galben.org/node/internal/ledger"
	"galben.org/node/internal/p2p"
	"galben.org/node/internal/p2p/compact"
	"galben.org/node/internal/protocol"
	"galben.org/node/internal/validation"
)

func trio(t *testing.T, g *block.Block, now *atomic.Uint64) []*Service {
	t.Helper()
	nodes := []*Service{node(t, g, now), node(t, g, now), node(t, g, now)}
	connect(t, nodes[0], nodes[1], false)
	connect(t, nodes[1], nodes[2], false)
	return nodes
}

func all(nodes []*Service, f func(*Service) bool) func() bool {
	return func() bool {
		for _, s := range nodes {
			if !f(s) {
				return false
			}
		}
		return true
	}
}

// Valid blocks at low heights cost very little. They must be archived without
// pausing the producers of the active chain.
func TestLowerPendingBlockKeepsMining(t *testing.T) {
	const height, rounds = 6, 3
	k := must(identity.GenerateKey())
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, k))
	var now atomic.Uint64
	nodes := trio(t, g, &now)
	extend(t, nodes[0], k, &now, height)
	tip := nodes[0].Ledger.View().Tip()
	ready := func(s *Service) bool {
		return s.Ledger.View().Tip() == tip && s.State() == Synced && s.MiningReady(false)
	}
	waitFor(t, "synchronized network", all(nodes, ready))
	waitFor(t, "gossip", all(nodes, func(s *Service) bool { return len(s.topics.Block.ListPeers()) > 0 }))
	for round := range rounds {
		raw := mine(t, node(t, g, &now), must(identity.GenerateKey()))
		id := p2p.Hash(raw[:block.HashSize])
		if r := nodes[0].Ledger.Submit(raw); r.Status != validation.PendingActivation {
			t.Fatal(r)
		}
		if e := nodes[0].BroadcastBlock(id); e != nil {
			t.Fatal(e)
		}
		waitFor(t, "relayed block", all(nodes, func(s *Service) bool { return s.Ledger.FrameSize(id) != 0 }))
		for range 60 {
			for i, s := range nodes {
				if !ready(s) {
					t.Fatal("lower block paused mining", round, i, s.State(), s.MaintenanceError())
				}
			}
			time.Sleep(25 * time.Millisecond)
		}
		now.Add(block.MinimumBlockInterval)
		waitFor(t, "archived block", all(nodes, func(s *Service) bool {
			// Maintenance removes the body of a deep branch, not its record.
			_, e := s.Ledger.Record(id)
			return e == nil && ready(s)
		}))
	}
	raw := mine(t, nodes[0], k)
	if nodes[0].MiningReady(false) {
		t.Fatal("next block does not pause its producer")
	}
	if e := nodes[0].BroadcastBlock(p2p.Hash(raw[:block.HashSize])); e != nil {
		t.Fatal(e)
	}
	waitFor(t, "pause for the next block", all(nodes, func(s *Service) bool { return !s.MiningReady(false) }))
	now.Add(block.MinimumBlockInterval)
	tip = p2p.Hash(raw[:block.HashSize])
	waitFor(t, "mining on the next block", all(nodes, ready))
}

// A relay whose clock is behind keeps an early block. It must announce the
// block once it enters the clock window, before the activation.
func TestDeferredBlockRelay(t *testing.T) {
	k := must(identity.GenerateKey())
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, k))
	var early, now atomic.Uint64
	early.Store(block.MinimumBlockInterval + protocol.MaxFutureTimestamp)
	source, relay, sink := node(t, g, &early), node(t, g, &now), node(t, g, &now)
	source.host.Guard.Penalize(sink.host.ID(), 100)
	sink.host.Guard.Penalize(source.host.ID(), 100)
	connect(t, source, relay, false)
	connect(t, sink, relay, false)
	waitFor(t, "gossip", func() bool {
		return len(relay.topics.Block.ListPeers()) == 2 && len(source.topics.Block.ListPeers()) == 1 && len(sink.topics.Block.ListPeers()) == 1
	})
	raw := mine(t, source, k)
	id := p2p.Hash(raw[:block.HashSize])
	if e := source.BroadcastBlock(id); e != nil {
		t.Fatal(e)
	}
	waitFor(t, "deferred block", func() bool {
		relay.mu.Lock()
		defer relay.mu.Unlock()
		return !relay.seen[id].IsZero()
	})
	if relay.Ledger.FrameSize(id) != 0 || sink.Ledger.FrameSize(id) != 0 {
		t.Fatal("early block accepted")
	}
	// GossipSub only forwards to its mesh, which forms on a one-second heartbeat.
	time.Sleep(2 * time.Second)
	sub := must(sink.topics.Block.Subscribe())
	defer sub.Cancel()
	now.Store(block.MinimumBlockInterval)
	waitFor(t, "relay before the activation", func() bool { return sink.Ledger.FrameSize(id) != 0 })
	for _, s := range []*Service{relay, sink} {
		if s.Ledger.View().Height() != 0 || !bytes.Equal(must(s.Ledger.Frame(id)), raw) {
			t.Fatal("wrong block or early activation")
		}
		if !faultFree(s, relay) || !faultFree(s, source) || !faultFree(s, sink) {
			t.Fatal("honest peer penalized")
		}
	}
}

func TestInvalidAnnouncementPenalty(t *testing.T) {
	k := must(identity.GenerateKey())
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, k))
	var now, clock atomic.Uint64
	source := node(t, g, &clock)
	b := decode(mine(t, source, k))
	b.Header.ActivityProof[0] ^= 1
	raw := reseal(source, b, k)
	s := node(t, g, &now)
	announcement := must(compact.Encode(raw))
	if s.validate(t.Context(), "sender", p2p.MessageCompactBlock, announcement) {
		t.Fatal("invalid block relayed")
	}
	if !s.host.Guard.Penalize("sender", 0) || s.host.Guard.InterceptPeerDial("sender") != true {
		t.Fatal("wrong penalty for an invalid block")
	}
	// Another encoding of the same block must not repeat the validation.
	short := append([]byte{p2p.CompactModeShort}, announcement[1:p2p.CompactBlockPrefixSize]...)
	short = append(short, make([]byte, 8*len(b.Body))...)
	if _, e := compact.DecodeWithRules(short, block.DefaultRules()); e != nil {
		t.Fatal("fixture", e)
	}
	if s.validate(t.Context(), "other", p2p.MessageCompactBlock, short) || s.host.Guard.Penalize("other", 49) {
		t.Fatal("known invalid block processed again")
	}
	var invalid *ledger.InvalidBlockError
	if r := s.Ledger.Submit(raw); !errors.As(r.Err, &invalid) || !invalid.Committed || invalid.ID != b.Hash {
		t.Fatal("invalid block not identified", r.Err)
	}
	altered := bytes.Clone(raw)
	altered[block.HashSize+block.HeaderSize+2] ^= 1
	if r := s.Ledger.Submit(altered); !errors.As(r.Err, &invalid) || invalid.Committed {
		t.Fatal("altered body attributed to the producer", r.Err)
	}
}
