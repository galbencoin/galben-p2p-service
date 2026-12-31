// Difference between a node that has the current chain and one that downloads it.

package service

import (
	"sync/atomic"
	"testing"
	"time"

	"galben.org/node/internal/block"
	"galben.org/node/internal/genesis"
	"galben.org/node/internal/identity"
	"galben.org/node/internal/p2p"
	"github.com/libp2p/go-libp2p/core/peer"
)

func TestSynchronizedRule(t *testing.T) {
	s, active := claimFixture(t)
	const height = 100
	honest := remote{id: "honest", status: p2p.Status{Tip: active, Height: height}}
	ahead := func(blocks uint64) remote {
		return remote{id: "other", status: p2p.Status{Tip: p2p.Hash{1}, Height: height + blocks}}
	}
	for _, tc := range []struct {
		phase State
		other remote
		held  time.Duration
		want  bool
	}{
		{Synced, honest, 0, true},
		{SyncingHeaders, ahead(2), 0, true},
		{SyncingBlocks, ahead(2), 0, true},
		{SyncingHeaders, ahead(3), 0, false},
		{SyncingBlocks, ahead(3), 0, false},
		// Only the end of the grace period makes a state without a download or a
		// distant announcement irrelevant.
		{PartialCoverage, ahead(1), 0, false},
		{PartialCoverage, ahead(1000), claimGrace - time.Second, false},
		{PartialCoverage, ahead(1000), claimGrace, true},
		{SyncingHeaders, ahead(1000), claimGrace, true},
		{Offline, honest, claimGrace, false},
		{Discovering, honest, 0, false},
		{Stopping, honest, 0, false},
	} {
		s.phase, s.claims.held = tc.phase, tc.held
		s.peers = map[peer.ID]remote{"honest": honest, "other": tc.other}
		if got := s.synchronized(active, height, time.Now()); got != tc.want {
			t.Error(tc.phase, tc.other.status.Height, tc.held, got)
		}
	}
	// Without a peer on the local chain, a distant tip can be the real one.
	s.phase, s.claims.held = PartialCoverage, claimGrace
	delete(s.peers, "honest")
	s.peers["other"] = ahead(1000)
	if s.synchronized(active, height, time.Now()) {
		t.Fatal("claim ignored without another peer")
	}
}

func TestSnapshotSynchronized(t *testing.T) {
	k := must(identity.GenerateKey())
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, k))
	var now atomic.Uint64
	a, b := node(t, g, &now), node(t, g, &now)
	check := func(what string, want bool) {
		t.Helper()
		waitFor(t, what, func() bool { return a.Snapshot().Synchronized == want })
		d := a.Snapshot()
		if complete := d.Estimate.Percent != nil && *d.Estimate.Percent == 100; complete != want || want && (d.Estimate.BlocksPerSecond != nil || d.Estimate.RemainingSeconds != nil) {
			t.Fatal(what, d.State, d.Estimate)
		}
	}
	check("alone", false)
	connect(t, a, b, false)
	waitFor(t, "synchronized state", func() bool { return a.State() == Synced && b.State() == Synced })
	check("connected", true)

	// The next block arrives before its activation time.
	raw := mine(t, b, k)
	tip := p2p.Hash(raw[:block.HashSize])
	waitFor(t, "pending block", func() bool {
		// The gossip needs a moment to know the new peer.
		if err := b.BroadcastBlock(tip); err != nil {
			t.Fatal(err)
		}
		return a.State() == SyncingBlocks
	})
	for range 20 {
		if d := a.Snapshot(); !d.Synchronized || *d.Estimate.Percent != 100 {
			t.Fatal("the pending block looks like a download", d.State, d.Estimate)
		}
		time.Sleep(10 * time.Millisecond)
	}
	now.Store(block.MinimumBlockInterval)
	waitFor(t, "activation", func() bool { return a.Ledger.View().Tip() == tip && a.State() == Synced })
	check("activated", true)

	// A false height only counts until the end of the grace period.
	h, announce := unservedPeer(t, a)
	announce(p2p.Hash{7})
	a.mu.Lock()
	liar := a.peers[h.ID()]
	liar.status.Height += 1000
	a.peers[h.ID()] = liar
	a.mu.Unlock()
	waitFor(t, "failed check", func() bool { return a.State() == PartialCoverage })
	check("false height", false)
	a.mu.Lock()
	a.claims.held, a.claims.reset = claimGrace, time.Now().Add(claimWindow)
	a.mu.Unlock()
	check("end of the grace period", true)
	for _, p := range a.host.Network().Peers() {
		a.host.Network().ClosePeer(p)
	}
	check("disconnected", false)
}
