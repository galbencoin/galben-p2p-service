package service

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"galben.org/node/internal/block"
	"galben.org/node/internal/config"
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
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

func must[T any](v T, e error) T {
	if e != nil {
		panic(e)
	}
	return v
}
func node(t *testing.T, g *block.Block, now *atomic.Uint64) *Service {
	t.Helper()
	l := must(net.Listen("tcp4", "127.0.0.1:0"))
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	c := must(config.Load(map[string]string{"GALBEN_DATA_DIR": t.TempDir(), "GALBEN_MIN_FREE_DISK_GIB": "0", "GALBEN_DB_CACHE_MIB": "4", "GALBEN_P2P_PORT": fmt.Sprint(port)}))
	cfg := must(protocol.NewTestNetwork(block.ChainID{1}, g.Hash))
	cfg.Consensus.BaseDifficulty = 2
	c.P2P.MaxPendingHeaders = 3
	s, e := Open(context.Background(), c, cfg, must(g.MarshalBinary()), now.Load)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() {
		if e := s.Close(); e != nil {
			t.Error(e)
		}
	})
	return s
}
func connect(t *testing.T, a, b *Service, quic bool) {
	t.Helper()
	suffix := "/tcp/%d"
	if quic {
		suffix = "/udp/%d/quic-v1"
	}
	addr := must(ma.NewMultiaddr(fmt.Sprintf("/ip4/127.0.0.1"+suffix, b.cfg.Port)))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if e := a.host.Connect(ctx, peer.AddrInfo{ID: b.host.ID(), Addrs: []ma.Multiaddr{addr}}); e != nil {
		t.Fatal(e)
	}
}
func waitFor(t *testing.T, what string, f func() bool) {
	t.Helper()
	until := time.Now().Add(10 * time.Second)
	for !f() {
		if time.Now().After(until) {
			t.Fatalf("timeout: %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
func mine(t *testing.T, s *Service, k *identity.PrivateKey) []byte {
	j := must(s.Ledger.Build(k.PublicKey(), identity.Address{12}, nil))
	p := j.Challenge()
	var n mining.Nonce
	for i := uint64(0); ; i++ {
		binary.BigEndian.PutUint64(n[8:], i)
		h := crypto.SHA3Sum512(append(p[:], n[:]...))
		if bytes.Compare(h[:], p[len(p)-64:]) < 0 {
			break
		}
	}
	raw, r := s.Ledger.Complete(j, n, k)
	if r.Status != validation.PendingActivation {
		t.Fatal(r)
	}
	return raw
}
func TestNetwork(t *testing.T) {
	k := must(identity.GenerateKey())
	chain := block.ChainID{1}
	g := must(genesis.CreateGenesisBlock(chain, 0, k))
	var now atomic.Uint64
	a := node(t, g, &now)
	b := node(t, g, &now)
	raw := mine(t, a, k)
	c := must(compact.Decode(must(compact.Encode(raw))))
	if !bytes.Equal(must(c.Assemble(chain)), raw) {
		t.Fatal("compact mismatch")
	}
	now.Store(300)
	if e := a.Ledger.Process(); e != nil {
		t.Fatal(e)
	}
	ctx := g.Header.Context(chain)
	wd := must(transaction.NewGenesisWithdrawal(300, 20, must(ctx.Hash(g.Body[0])), transaction.Recipient{RecipientAddress: identity.Address{19}, Amount: must(monetary.ParseGLB("10"))}))
	if r := a.Ledger.Add(wd); r.Status != validation.Valid {
		t.Fatal(r)
	}
	connect(t, b, a, true)
	waitFor(t, "status", func() bool { return a.allowed(b.host.ID()) && b.allowed(a.host.ID()) })
	waitFor(t, "chain", func() bool { return b.Ledger.View().Tip() == a.Ledger.View().Tip() })
	waitFor(t, "mempool", func() bool { return len(b.Ledger.PoolPage(nil)) == 1 })
	waitFor(t, "gossip", func() bool { return len(a.topics.Block.ListPeers()) > 0 })
	transfer := must(transaction.NewTransfer(300, 20, k.PublicKey(), transaction.Recipient{RecipientAddress: identity.Address{21}, Amount: must(monetary.ParseGLB("1000"))}, must(monetary.ParseGLB("0.00001"))))
	if err := ctx.Sign(transfer, k); err != nil {
		t.Fatal(err)
	}
	if err := a.BroadcastTransaction(transfer); err != nil {
		t.Fatal(err)
	}
	txID := must(ctx.Hash(transfer))
	waitFor(t, "pending funding relay", func() bool { return b.Ledger.PoolRaw(txID) != nil })
	// The receiver must request this position from a prevalidated pending block.
	missing := must(transaction.NewGenesisWithdrawal(300, 20, must(ctx.Hash(g.Body[1])), transaction.Recipient{RecipientAddress: identity.Address{22}, Amount: must(monetary.ParseGLB("1"))}))
	if r := a.Ledger.Add(missing); r.Status != validation.Valid {
		t.Fatal(r)
	}
	next := mine(t, a, k)
	id := p2p.Hash(next[:64])
	if e := a.BroadcastBlock(id); e != nil {
		t.Fatal(e)
	}
	waitFor(t, "prevalidated frame", func() bool { frame, e := b.Ledger.Frame(id); return e == nil && bytes.Equal(frame, next) })
	if b.Ledger.View().Height() != 1 {
		t.Fatal("early activation")
	}
	now.Store(600)
	waitFor(t, "activation", func() bool { return b.Ledger.View().Tip() == id })
}
func TestDifferentGenesis(t *testing.T) {
	var now atomic.Uint64
	makeNode := func() *Service {
		return node(t, must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, must(identity.GenerateKey()))), &now)
	}
	a, b := makeNode(), makeNode()
	connect(t, a, b, false)
	waitFor(t, "incompatible TCP peer disconnected", func() bool { return len(a.host.Network().Peers()) == 0 })
	if a.allowed(b.host.ID()) || b.allowed(a.host.ID()) {
		t.Fatal("wrong genesis accepted")
	}
}

func TestDeepNetworkFork(t *testing.T) {
	k := must(identity.GenerateKey())
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, k))
	var x, y atomic.Uint64
	a, b := node(t, g, &x), node(t, g, &y)
	extend := func(s *Service, key *identity.PrivateKey, clock *atomic.Uint64, n int) {
		for range n {
			mine(t, s, key)
			clock.Add(300)
			if e := s.Ledger.Process(); e != nil {
				t.Fatal(e)
			}
		}
	}
	extend(a, k, &x, 8)
	extend(b, must(identity.GenerateKey()), &y, 6)
	y.Store(x.Load())
	tip := a.Ledger.View().Tip()
	connect(t, b, a, false)
	waitFor(t, "deep fork", func() bool { return b.Ledger.View().Tip() == tip })
	if must(b.Ledger.ActiveHash(0)) != g.Hash {
		t.Fatal("genesis changed")
	}
}

func TestExplicitRelayRetry(t *testing.T) {
	k := must(identity.GenerateKey())
	chain := block.ChainID{1}
	g := must(genesis.CreateGenesisBlock(chain, 0, k))
	var now atomic.Uint64
	s := node(t, g, &now)
	ctx := g.Header.Context(chain)
	wd := must(transaction.NewGenesisWithdrawal(0, 20, must(ctx.Hash(g.Body[0])), transaction.Recipient{RecipientAddress: identity.Address{5}, Amount: must(monetary.ParseGLB("1"))}))
	failed := errors.New("publisher offline")
	calls := 0
	publish := func(raw []byte) error {
		calls++
		if calls == 1 {
			return failed
		}
		return nil
	}
	if !errors.Is(s.broadcast(wd, publish), failed) {
		t.Fatal("hidden failure")
	}
	if ok, err := s.admit(must(transaction.Marshal(wd)), nil); ok || err != nil {
		t.Fatal("remote duplicate")
	}
	if err := s.broadcast(wd, publish); err != nil || calls != 2 {
		t.Fatal(err, calls)
	}
}

func TestConcurrentPartialPages(t *testing.T) {
	raw := must(transaction.Marshal(must(transaction.NewGenesisWithdrawal(0, 20, p2p.ID{1}, transaction.Recipient{RecipientAddress: identity.Address{3}, Amount: must(monetary.ParseGLB("1"))}))))
	const count = 4 * p2p.MaxRequestedTransactions
	parts := make([][]byte, count)
	c := &compact.Candidate{Parts: make([][]byte, count)}
	for i := range parts {
		parts[i] = raw
		c.Missing = append(c.Missing, compact.Entry{Index: uint32(i), ID: p2p.ShortID(raw)})
	}
	var outstanding, requests atomic.Int32
	request := func(ctx context.Context, id peer.ID, k byte, b []byte) ([]byte, func(), error) {
		requests.Add(1)
		if n := binary.BigEndian.Uint32(b[64:]); n == p2p.MaxRequestedTransactions {
			b = b[:68+12*int(n/2)]
			binary.BigEndian.PutUint32(b[64:], n/2)
		}
		page, err := compact.Respond(b, parts)
		if err != nil {
			return nil, nil, err
		}
		outstanding.Add(1)
		return page, func() { clear(page); outstanding.Add(-1) }, nil
	}
	peers := []peer.ID{"test"}
	if !fillPages(context.Background(), c, c.Missing, peers, request, func(peer.ID, int) { t.Error("unexpected fault") }) || outstanding.Load() != 0 || requests.Load() != 8 {
		t.Fatal(requests.Load(), outstanding.Load())
	}
	for _, part := range c.Parts {
		if !bytes.Equal(part, raw) {
			t.Fatal("retained released page")
		}
	}
	clear(c.Parts)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if fillPages(ctx, c, c.Missing, peers, request, func(peer.ID, int) { t.Error("unexpected fault") }) || outstanding.Load() != 0 {
		t.Fatal("cancel")
	}
	if fillPages(context.Background(), c, []compact.Entry{c.Missing[0], c.Missing[0]}, peers, request, func(peer.ID, int) { t.Error("unexpected fault") }) {
		t.Fatal("duplicate positions")
	}
}

func TestPendingDoesNotSuppressStatus(t *testing.T) {
	key := must(identity.GenerateKey())
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, key))
	var now, other atomic.Uint64
	a, b := node(t, g, &now), node(t, g, &now)
	source := node(t, g, &other)
	mine(t, source, key)
	other.Store(300)
	if err := source.Ledger.Process(); err != nil {
		t.Fatal(err)
	}
	child := mine(t, source, key)
	if r := a.Ledger.Submit(child); r.Status != validation.MissingContext {
		t.Fatal(r)
	}
	connect(t, b, a, false)
	waitFor(t, "connected", func() bool { return a.allowed(b.host.ID()) && b.allowed(a.host.ID()) })
	waitFor(t, "missing parent", func() bool { return a.MaintenanceError() != nil })
	raw := mine(t, a, must(identity.GenerateKey()))
	now.Store(300)
	waitFor(t, "status while parent missing", func() bool { return b.Ledger.View().Tip() == p2p.Hash(raw[:64]) })
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if used, duplicate := a.host.Memory.Stats(); used != 0 || duplicate != 0 {
		t.Fatal(used, duplicate)
	}
}

func TestTipRetry(t *testing.T) {
	now := time.Now()
	id := p2p.Hash{1}
	base := p2p.Hash{2}
	r := remote{id: "source", status: p2p.Status{Tip: id}, changed: now}
	record := tipRecord{Progress: Progress{Target: id}, base: base, checked: now, expires: now.Add(tipLifetime)}
	for _, delay := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second} {
		record.failed(now, ErrNoSource)
		now = now.Add(delay)
		if !record.reusable(now.Add(-time.Nanosecond), base, []remote{r}) || record.reusable(now, base, []remote{r}) {
			t.Fatal("retry boundary", delay)
		}
	}
	other := remote{id: "other", status: r.status, changed: now.Add(-time.Millisecond)}
	if record.reusable(now.Add(-time.Millisecond), base, []remote{r, other}) {
		t.Fatal("new source did not wake retry")
	}
	record.Err, record.NextRetry = nil, time.Time{}
	if !record.reusable(now, base, nil) || record.reusable(record.expires, base, nil) || record.reusable(now, id, nil) {
		t.Fatal("comparison cache lifetime or base")
	}
}

func TestPartialCoverage(t *testing.T) {
	key := must(identity.GenerateKey())
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, key))
	var local, remoteClock atomic.Uint64
	a, b := node(t, g, &local), node(t, g, &remoteClock)
	extend := func(n *Service, clock *atomic.Uint64, k *identity.PrivateKey) []byte {
		raw := mine(t, n, k)
		clock.Add(300)
		if err := n.Ledger.Process(); err != nil {
			t.Fatal(err)
		}
		return raw
	}
	extend(a, &local, key)
	extend(a, &local, key)
	base := a.Ledger.NetworkStatus()
	other := must(identity.GenerateKey())
	one := extend(b, &remoteClock, other)
	claim := b.Ledger.NetworkStatus()
	claim.Work[0] = 255

	// Drive a separate worker without the periodic loop. The third peer
	// advertises a real branch but has no connection to serve its data.
	s := &Service{ctx: a.ctx, Ledger: a.Ledger, host: a.host, cfg: a.cfg, net: a.net, peers: map[peer.ID]remote{}}
	s.cfg.MempoolSync = false
	defer s.wg.Wait()
	for _, id := range []peer.ID{"local-a", "local-b"} {
		s.peers[id] = remote{id: id, status: base}
	}
	id := b.host.ID()
	s.peers[id] = remote{id: id, status: claim, changed: time.Now()}
	s.synchronize()
	p := s.Progress()
	if s.State() != PartialCoverage || p.State != Announced || p.Target != claim.Tip || p.Dependency != claim.Tip || p.Err == nil || p.NextRetry.IsZero() || p.LocalHeight != 2 {
		t.Fatal(s.State(), p)
	}
	if len(p.Sources) != 1 || p.Sources[0] != id || a.Ledger.View().Tip() != base.Tip {
		t.Fatal("unexpected source or active tip")
	}
	p.Sources[0] = "changed"
	if s.TipProgress()[claim.Tip].Sources[0] != id {
		t.Fatal("mutable diagnostics")
	}
	s.synchronize()
	if !s.Progress().NextRetry.Equal(p.NextRetry) {
		t.Fatal("retry before deadline")
	}

	for i := 1; i <= 3; i++ {
		raw := one
		if i > 1 {
			raw = extend(b, &remoteClock, other)
		}
		local.Store(max(local.Load(), remoteClock.Load()))
		if err := a.Ledger.Adopt([][]byte{raw}); err != nil {
			t.Fatal(err)
		}
		status := b.Ledger.NetworkStatus()
		s.peers[id] = remote{id: id, status: status, changed: time.Now()}
		s.synchronize()
		if i < 3 {
			d := s.TipProgress()[status.Tip]
			if s.State() != Synced || d.State != NotBetter || d.ValidatedHeight != uint64(i) || d.Err != nil || a.Ledger.View().Tip() != base.Tip {
				t.Fatal(i, d)
			}
		} else if a.Ledger.View().Tip() != status.Tip || s.State() != Synced {
			t.Fatal("validated winner not selected")
		}
	}
	mine(t, a, key)
	s.synchronize()
	if s.State() != SyncingBlocks {
		t.Fatal("local activation lost")
	}
	clear(s.peers)
	s.synchronize()
	if s.State() != Offline || len(s.TipProgress()) != 0 || s.Progress().Err != nil {
		t.Fatal("stale offline state")
	}
}
