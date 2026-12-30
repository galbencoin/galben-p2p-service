// Conditions that allow or pause mining.

package service

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"sync/atomic"
	"testing"
	"time"

	"galben.org/node/internal/block"
	"galben.org/node/internal/genesis"
	"galben.org/node/internal/identity"
	"galben.org/node/internal/monetary"
	"galben.org/node/internal/p2p"
	"galben.org/node/internal/p2p/compact"
	"galben.org/node/internal/p2p/discovery"
	"galben.org/node/internal/p2p/transport"
	"galben.org/node/internal/storage/disk"
	"galben.org/node/internal/transaction"
	"galben.org/node/internal/validation"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	lp "github.com/libp2p/go-libp2p/core/protocol"
	ma "github.com/multiformats/go-multiaddr"
)

// claimFixture has an honest peer at the active tip and one that announces an
// unknown tip.
func claimFixture(t *testing.T) (*Service, p2p.Hash) {
	t.Helper()
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, must(identity.GenerateKey())))
	var now atomic.Uint64
	n := node(t, g, &now)
	s := &Service{ctx: n.ctx, Ledger: n.Ledger, net: n.net, phase: PartialCoverage, peers: map[peer.ID]remote{
		"honest": {id: "honest", status: p2p.Status{Tip: g.Hash}},
		"other":  {id: "other", status: p2p.Status{Tip: p2p.Hash{1}}},
	}}
	s.tips = map[p2p.Hash]tipRecord{{1}: {Progress: Progress{State: Announced, Err: ErrNoSource}}}
	s.progress = s.tips[p2p.Hash{1}].Progress
	return s, g.Hash
}

func TestUnprovenTipGrace(t *testing.T) {
	s, active := claimFixture(t)
	now := time.Now()
	tick := func(d time.Duration) {
		for end := now.Add(d); now.Before(end); {
			now = now.Add(time.Second)
			s.countClaims(active, now)
		}
	}
	tick(claimGrace - time.Second)
	if s.MiningReady(false) {
		t.Fatal("mining before the end of the grace period")
	}
	tick(time.Second)
	if !s.MiningReady(false) || s.MaintenanceError() == nil {
		t.Fatal("unproven tip still stops mining or lost its diagnostic", s.MaintenanceError())
	}
	// A new tip or identity must not start another period.
	delete(s.peers, "other")
	s.peers["another"] = remote{id: "another", status: p2p.Status{Tip: p2p.Hash{2}}}
	s.phase = SyncingHeaders
	tick(time.Minute)
	if !s.MiningReady(false) {
		t.Fatal("new claim renewed the grace period")
	}
	// Neither must a claim that lasts longer than the window.
	tick(2 * claimWindow)
	if !s.MiningReady(false) {
		t.Fatal("persistent claim renewed the grace period")
	}
	delete(s.peers, "another")
	tick(time.Second)
	if s.claims.held != 0 {
		t.Fatal("expired window not cleared")
	}
	s.peers["later"] = remote{id: "later", status: p2p.Status{Tip: p2p.Hash{3}}}
	if s.MiningReady(false) {
		t.Fatal("no grace period in the new window")
	}
}

func TestMiningWaitsForEvidence(t *testing.T) {
	s, active := claimFixture(t)
	s.claims.held = claimGrace
	if !s.MiningReady(false) {
		t.Fatal("fixture not ready")
	}
	claim, other := p2p.Hash{1}, s.tips[p2p.Hash{1}]
	for name, change := range map[string]func(){
		"no peer on the local chain": func() { delete(s.peers, "honest") },
		"better validated branch":    func() { s.tips[claim] = tipRecord{Progress: Progress{State: BetterPending, Err: ErrNoSource}} },
		"local comparison failure":   func() { s.tips[claim] = tipRecord{Progress: Progress{State: NotBetter, Err: disk.ErrIndex}} },
		"closed store":               func() { s.tips[claim] = tipRecord{Progress: Progress{State: Announced, Err: disk.ErrClosed}} },
		"local read failure": func() {
			s.tips[claim] = tipRecord{Progress: Progress{State: Announced, Err: fmt.Errorf("read: %w", &fs.PathError{Op: "open", Err: fs.ErrPermission})}}
		},
		"claim extending the chain": func() { s.recordProgress(claim, time.Now()) },
		"subscription failure":      func() { s.subscriptionErr[0] = errors.New("subscription") },
	} {
		change()
		if s.MiningReady(false) {
			t.Fatal("ignored", name)
		}
		s.peers["honest"] = remote{id: "honest", status: p2p.Status{Tip: active}}
		s.tips[claim] = other
		s.recordProgress(claim, time.Now().Add(-claimGrace))
		s.subscriptionErr[0] = nil
		if !s.MiningReady(false) {
			t.Fatal("not restored after", name)
		}
	}
	// A peer on a validated chain that is not better is not ahead.
	s.peers["honest"] = remote{id: "honest", status: p2p.Status{Tip: p2p.Hash{4}}}
	s.tips[p2p.Hash{4}] = tipRecord{Progress: Progress{State: NotBetter}}
	if !s.MiningReady(false) {
		t.Fatal("known shorter chain rejected")
	}
}

// Valid blocks of a lower branch cost little work and are not progress.
func TestProgressRequiresActivation(t *testing.T) {
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, must(identity.GenerateKey())))
	var now, clock atomic.Uint64
	local, source := node(t, g, &now), node(t, g, &clock)
	extend := func(s *Service, c *atomic.Uint64) {
		mine(t, s, must(identity.GenerateKey()))
		c.Add(block.MinimumBlockInterval)
		if err := s.Ledger.Process(); err != nil {
			t.Fatal(err)
		}
	}
	extend(local, &now)
	extend(local, &now)
	for height := 1; height <= 3; height++ {
		extend(source, &clock)
		now.Store(max(now.Load(), clock.Load()))
		status := source.Ledger.NetworkStatus()
		r := remote{id: "source", status: status}
		s := &Service{ctx: local.ctx, Ledger: local.Ledger, cfg: local.cfg, net: local.net, host: local.host, peers: map[peer.ID]remote{"source": r}}
		headers := func(_ context.Context, _ peer.ID, kind byte, payload []byte) ([]byte, func(), error) {
			raw, code, release := source.serve(kind, payload)
			if code != 0 {
				t.Fatal("header response", code)
			}
			return raw, release, nil
		}
		fetch := func(_ context.Context, id p2p.Hash, _ []peer.ID, _ bool) (frame, error) {
			raw, err := source.Ledger.Block(id)
			return frame{raw: raw}, err
		}
		p := Progress{Target: status.Tip, TargetHeight: status.Height}
		if err := s.followWith(s.ctx, r, []remote{r}, &p, headers, fetch); err != nil {
			t.Fatal(err)
		}
		active := local.Ledger.View().Tip() == status.Tip
		if active != (height == 3) || active != (s.claims.tip == status.Tip) || active == s.claims.extended.IsZero() {
			t.Fatal("wrong progress", height, active, s.claims)
		}
	}
}

// unservedPeer announces a tip that it cannot serve.
func unservedPeer(t *testing.T, s *Service) (*transport.Transport, func(p2p.Hash)) {
	t.Helper()
	h := must(transport.New(s.cfg, must(discovery.Identity(t.TempDir()))))
	t.Cleanup(func() { h.Close() })
	var status atomic.Pointer[p2p.Status]
	for _, x := range p2p.Exchanges {
		h.SetStreamHandler(lp.ID(x.Protocol), func(st network.Stream) {
			defer st.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			stream := h.Wrap(ctx, st)
			_, done, e := stream.Receive(x.Request, false)
			if e != nil {
				st.Reset()
				return
			}
			done()
			if x.Request == p2p.MessageStatus {
				p2p.Write(stream, x.Response, status.Load().Bytes())
			} else {
				p2p.Write(stream, p2p.MessageError, []byte{p2p.ErrorNotFound})
			}
			stream.CloseWrite()
		})
	}
	announce := func(tip p2p.Hash) {
		claim := s.Ledger.NetworkStatus()
		claim.Tip, claim.Work[0] = tip, 1
		claim.Height++
		status.Store(&claim)
		_, done, e := h.Request(context.Background(), s.host.ID(), p2p.MessageStatus, claim.Bytes())
		if e != nil {
			t.Fatal(e)
		}
		done()
		waitFor(t, "announcement", func() bool {
			s.mu.Lock()
			defer s.mu.Unlock()
			return s.peers[h.ID()].status.Tip == tip
		})
	}
	addr := must(ma.NewMultiaddr(fmt.Sprintf("/ip4/127.0.0.1/tcp/%d", s.cfg.Port)))
	if e := h.Connect(t.Context(), peer.AddrInfo{ID: s.host.ID(), Addrs: []ma.Multiaddr{addr}}); e != nil {
		t.Fatal(e)
	}
	return h, announce
}

func TestUnservedTipDoesNotStopMining(t *testing.T) {
	k := must(identity.GenerateKey())
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, k))
	var now atomic.Uint64
	a, b := node(t, g, &now), node(t, g, &now)
	connect(t, a, b, false)
	waitFor(t, "synchronized peers", func() bool { return a.MiningReady(false) && b.MiningReady(false) })
	_, announce := unservedPeer(t, a)
	announce(p2p.Hash{7})
	waitFor(t, "failed check", func() bool { return a.State() == PartialCoverage })
	if a.MiningReady(false) {
		t.Fatal("no grace period")
	}
	a.mu.Lock()
	a.claims.held, a.claims.reset = claimGrace, time.Now().Add(claimWindow)
	a.mu.Unlock()
	for tip := byte(8); tip < 11; tip++ {
		for range 20 {
			if !a.MiningReady(false) {
				t.Fatal("unproven tip stopped mining", a.State(), a.MaintenanceError())
			}
			time.Sleep(20 * time.Millisecond)
		}
		announce(p2p.Hash{tip})
	}
	// The healthy peer still delivers a better chain.
	raw := mine(t, b, k)
	now.Store(block.MinimumBlockInterval)
	tip := p2p.Hash(raw[:block.HashSize])
	waitFor(t, "honest block", func() bool { return a.Ledger.View().Tip() == tip })
	waitFor(t, "mining on the new tip", func() bool { return a.MiningReady(false) })
}

func TestRelayFailureDoesNotStopMining(t *testing.T) {
	k := must(identity.GenerateKey())
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, k))
	var now atomic.Uint64
	n := node(t, g, &now)
	s := &Service{ctx: n.ctx, Ledger: n.Ledger, net: n.net, phase: Synced, peers: map[peer.ID]remote{"source": {}}}
	c := g.Header.Context(block.ChainID{1})
	wd := must(transaction.NewGenesisWithdrawal(0, 20, must(c.Hash(g.Body[0])), transaction.Recipient{RecipientAddress: identity.Address{5}, Amount: must(monetary.ParseGLB("1"))}))
	failed := errors.New("no peers")
	if err := s.broadcast(wd, func([]byte) error { return failed }); !errors.Is(err, failed) {
		t.Fatal(err)
	}
	if !errors.Is(s.MaintenanceError(), failed) || !s.MiningReady(false) {
		t.Fatal("local relay failure hidden or stopped mining", s.MaintenanceError())
	}
	s.saveErr = errors.New("peer book")
	if s.MiningReady(false) {
		t.Fatal("ignored persistence error")
	}
}

func TestLateStatusRegistration(t *testing.T) {
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, must(identity.GenerateKey())))
	var now atomic.Uint64
	a, b, c := node(t, g, &now), node(t, g, &now), node(t, g, &now)
	connect(t, a, b, false)
	connect(t, a, c, false)
	waitFor(t, "accepted peers", func() bool { return a.allowed(b.host.ID()) && a.allowed(c.host.ID()) })
	id, status := b.host.ID(), b.Ledger.NetworkStatus()
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "disconnection", func() bool { return !a.allowed(id) })
	// The status arrived before the disconnection, but its worker runs later.
	a.register(id, status)
	if a.allowed(id) || !a.allowed(c.host.ID()) {
		t.Fatal("late status restored a closed peer or removed another one")
	}
	a.mu.Lock()
	a.peers[id] = remote{id: id, status: status}
	a.mu.Unlock()
	a.forgetClosed()
	if a.allowed(id) || !a.allowed(c.host.ID()) {
		t.Fatal("wrong peer removed")
	}
	other := c.host.ID()
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "no peers", func() bool { return !a.allowed(other) })
	a.register(other, status)
	if a.State() != Offline || a.MiningReady(false) {
		t.Fatal("ready without connections", a.State())
	}
}

func TestMalformedGossipPenalty(t *testing.T) {
	k := must(identity.GenerateKey())
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, k))
	var now, clock atomic.Uint64
	s, source := node(t, g, &now), node(t, g, &clock)
	first := mine(t, source, k)
	clock.Store(block.MinimumBlockInterval)
	if err := source.Ledger.Process(); err != nil {
		t.Fatal(err)
	}
	orphan := must(compact.Encode(mine(t, source, k)))
	announcement := must(compact.Encode(first))
	signature := append([]byte(nil), announcement...)
	signature[p2p.CompactBlockPrefixSize-1] ^= 1
	c := g.Header.Context(block.ChainID{1})
	withdrawal := func(issuance p2p.ID) []byte {
		return must(transaction.Marshal(must(transaction.NewGenesisWithdrawal(0, 20, issuance, transaction.Recipient{RecipientAddress: identity.Address{5}, Amount: must(monetary.ParseGLB("1"))}))))
	}
	known := withdrawal(must(c.Hash(g.Body[0])))
	if !s.validate(t.Context(), "relay", p2p.MessageTx, known) {
		t.Fatal("valid transaction rejected")
	}
	for i, tc := range []struct {
		name  string
		kind  byte
		data  []byte
		fault bool
	}{
		{"undecodable transaction", p2p.MessageTx, make([]byte, transaction.TransferSize), true},
		{"transaction type", p2p.MessageTx, must(transaction.Marshal(g.Body[0])), true},
		{"undecodable announcement", p2p.MessageCompactBlock, announcement[:len(announcement)-1], true},
		{"producer signature", p2p.MessageCompactBlock, signature, true},
		{"duplicate transaction", p2p.MessageTx, known, false},
		{"unknown reserve", p2p.MessageTx, withdrawal(p2p.ID{9}), false},
		{"missing parent", p2p.MessageCompactBlock, orphan, false},
	} {
		id := peer.ID(fmt.Sprint("peer", i))
		if s.validate(t.Context(), id, tc.kind, tc.data) {
			t.Fatal("relayed", tc.name)
		}
		if s.host.Guard.Penalize(id, 20) != tc.fault {
			t.Fatal("wrong penalty", tc.name)
		}
	}
	used, _ := s.host.Memory.Stats()
	release := s.host.Memory.Acquire(int(int64(s.cfg.MemoryMiB)<<20 - used))
	if release == nil {
		t.Fatal("budget not reserved")
	}
	defer release()
	if s.validate(t.Context(), "busy", p2p.MessageTx, make([]byte, transaction.TransferSize)) || s.host.Guard.Penalize("busy", 49) {
		t.Fatal("local memory limit penalized the peer")
	}
	if r := s.Ledger.Submit(first); r.Status != validation.Valid && r.Status != validation.PendingActivation {
		t.Fatal("fixture block rejected", r.Err)
	}
}
