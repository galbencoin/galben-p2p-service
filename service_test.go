// Main behavior of the service: synchronization, relay, history and shutdown.

package service

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"galben.org/node/internal/block"
	"galben.org/node/internal/config"
	"galben.org/node/internal/crypto"
	"galben.org/node/internal/genesis"
	"galben.org/node/internal/identity"
	"galben.org/node/internal/ledger"
	"galben.org/node/internal/mining"
	"galben.org/node/internal/monetary"
	"galben.org/node/internal/p2p"
	"galben.org/node/internal/p2p/compact"
	"galben.org/node/internal/p2p/gossip"
	"galben.org/node/internal/p2p/transport"
	"galben.org/node/internal/protocol"
	"galben.org/node/internal/storage/disk"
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

// testSettings returns small storage settings for a directory and a port.
func testSettings(dir string, port int) config.Settings {
	s, _ := config.Defaults()
	s.DataDir, s.MinFreeDiskGiB, s.DBCacheMiB, s.P2P.Port = dir, 0, 4, port
	return s
}

// State returns the current synchronization state.
func (s *Service) State() State { s.mu.Lock(); defer s.mu.Unlock(); return s.phase }

// Progress returns the synchronization target that is being processed.
func (s *Service) Progress() Progress {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.progress.copy()
}

// TipProgress returns diagnostics for distinct remote alternatives.
func (s *Service) TipProgress() map[p2p.Hash]Progress {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[p2p.Hash]Progress, len(s.tips))
	for id, t := range s.tips {
		out[id] = t.Progress.copy()
	}
	return out
}

// adopt evaluates consecutive frames as one branch.
func adopt(l *ledger.Ledger, frames [][]byte) error {
	c := l.Branch()
	defer c.Close()
	return c.Adopt(frames)
}

// freePort returns a port that is available for both TCP and QUIC.
func freePort(t testing.TB) int {
	t.Helper()
	for range 20 {
		l := must(net.Listen("tcp4", "0.0.0.0:0"))
		port := l.Addr().(*net.TCPAddr).Port
		u, e := net.ListenPacket("udp4", fmt.Sprintf("0.0.0.0:%d", port))
		l.Close()
		if e == nil {
			u.Close()
			return port
		}
	}
	t.Fatal("no free TCP/UDP port")
	return 0
}
func node(t testing.TB, g *block.Block, now *atomic.Uint64) *Service {
	t.Helper()
	return nodeWithLogger(t, g, now, nil)
}
func nodeWithLogger(t testing.TB, g *block.Block, now *atomic.Uint64, logger *slog.Logger) *Service {
	t.Helper()
	c := must(testSettings(t.TempDir(), freePort(t)).Resolve())
	cfg := protocol.NetworkConfig{Mode: protocol.CompiledNetworkMode, ChainID: block.ChainID{1}, GenesisBlockHash: g.Hash, Consensus: protocol.Consensus{BaseDifficulty: 1000, DifficultyGrowthInterval: 105120}}
	cfg.Consensus.BaseDifficulty = 2
	c.P2P.MaxPendingHeaders = 3
	s, e := OpenWithDiscovery(context.Background(), c, cfg, must(g.MarshalBinary()), now.Load, logger, nil, false)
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
	waitUpTo(t, 10*time.Second, what, f)
}
func waitUpTo(t *testing.T, limit time.Duration, what string, f func() bool) {
	t.Helper()
	until := time.Now().Add(limit)
	for !f() {
		if time.Now().After(until) {
			t.Fatalf("timeout: %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
func mine(t testing.TB, s *Service, k *identity.PrivateKey) []byte {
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
	raw, r := s.Ledger.CompleteFresh(j, n, k)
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
	c := must(compact.DecodeWithRules(must(compact.Encode(raw)), block.DefaultRules()))
	if !bytes.Equal(must(c.AssembleWithRules(chain, block.DefaultRules())), raw) {
		t.Fatal("compact mismatch")
	}
	now.Store(block.MinimumBlockInterval)
	if e := a.Ledger.Process(); e != nil {
		t.Fatal(e)
	}
	ctx := g.Header.Context(chain)
	wd := must(transaction.NewGenesisWithdrawal(block.MinimumBlockInterval, 20, must(ctx.Hash(g.Body[0])), transaction.Recipient{RecipientAddress: identity.Address{19}, Amount: must(monetary.ParseGLB("0.1"))}))
	if r := a.Ledger.Add(wd); r.Status != validation.Valid {
		t.Fatal(r)
	}
	connect(t, b, a, true)
	waitFor(t, "status", func() bool { return a.allowed(b.host.ID()) && b.allowed(a.host.ID()) })
	waitFor(t, "chain", func() bool { return b.Ledger.View().Tip() == a.Ledger.View().Tip() })
	waitFor(t, "mempool", func() bool { return len(b.Ledger.PoolPage(nil)) == 1 })
	waitFor(t, "gossip", func() bool { return len(a.topics.Block.ListPeers()) > 0 })
	transfer := must(transaction.NewTransfer(block.MinimumBlockInterval, 20, k.PublicKey(), transaction.Recipient{RecipientAddress: identity.Address{21}, Amount: must(monetary.ParseGLB("1000"))}, must(monetary.ParseGLB("0.00001"))))
	if err := ctx.Sign(transfer, k); err != nil {
		t.Fatal(err)
	}
	if err := a.BroadcastTransaction(transfer); err != nil {
		t.Fatal(err)
	}
	txID := must(ctx.Hash(transfer))
	waitFor(t, "pending funding relay", func() bool { return b.Ledger.PoolRaw(txID) != nil })
	// The receiver must request this position from a prevalidated pending block.
	missing := must(transaction.NewGenesisWithdrawal(block.MinimumBlockInterval, 20, must(ctx.Hash(g.Body[1])), transaction.Recipient{RecipientAddress: identity.Address{22}, Amount: must(monetary.ParseGLB("1"))}))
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
	now.Store(2 * block.MinimumBlockInterval)
	waitFor(t, "activation", func() bool { return b.Ledger.View().Tip() == id })
}

// relayFixture connects source and sink only through relay. The source holds
// a pending block whose four withdrawals are also in the pool of the relay
// when known is true.
func relayFixture(t *testing.T, known bool) (source, relay, sink *Service, raw []byte) {
	t.Helper()
	k := must(identity.GenerateKey())
	chain := block.ChainID{1}
	g := must(genesis.CreateGenesisBlock(chain, 0, k))
	now := new(atomic.Uint64)
	source, relay, sink = node(t, g, now), node(t, g, now), node(t, g, now)
	first := mine(t, source, k)
	for _, s := range []*Service{relay, sink} {
		if r := s.Ledger.Submit(first); r.Status != validation.PendingActivation {
			t.Fatal(r)
		}
	}
	now.Store(block.MinimumBlockInterval)
	for _, s := range []*Service{source, relay, sink} {
		if e := s.Ledger.Process(); e != nil {
			t.Fatal(e)
		}
	}
	source.host.Guard.Penalize(sink.host.ID(), 100)
	sink.host.Guard.Penalize(source.host.ID(), 100)
	connect(t, source, relay, false)
	connect(t, sink, relay, false)
	waitFor(t, "status", func() bool {
		return relay.allowed(source.host.ID()) && relay.allowed(sink.host.ID()) && source.allowed(relay.host.ID()) && sink.allowed(relay.host.ID())
	})
	waitFor(t, "gossip", func() bool {
		return len(relay.topics.Block.ListPeers()) == 2 && len(source.topics.Block.ListPeers()) == 1 && len(sink.topics.Block.ListPeers()) == 1
	})
	ctx := g.Header.Context(chain)
	for i := range 4 {
		wd := must(transaction.NewGenesisWithdrawal(block.MinimumBlockInterval, 20, must(ctx.Hash(g.Body[0])), transaction.Recipient{RecipientAddress: identity.Address{byte(30 + i)}, Amount: must(monetary.ParseGLB("0.1"))}))
		if r := source.Ledger.Add(wd); r.Status != validation.Valid {
			t.Fatal(r)
		}
		if known {
			if r := relay.Ledger.Add(wd); r.Status != validation.Valid {
				t.Fatal(r)
			}
		}
	}
	raw = mine(t, source, k)
	if c := must(compact.DecodeWithRules(must(compact.Encode(raw)), block.DefaultRules())); len(c.Missing) != 4 {
		t.Fatal("withdrawals not included", len(c.Missing))
	}
	return
}

// faultFree detects any previous points because 50 in total disconnect a peer.
func faultFree(s, peer *Service) bool { return !s.host.Guard.Penalize(peer.host.ID(), 49) }

func TestAlteredAnnouncement(t *testing.T) {
	const payment = p2p.CompactBlockPrefixSize + 4 + 4 + transaction.PrefixSize
	for _, tc := range []struct {
		name   string
		offset int
		copies int
	}{{"short ID", -1, 1}, {"concurrent short IDs", -1, 4}, {"embedded payment", payment, 1}} {
		t.Run(tc.name, func(t *testing.T) {
			source, relay, sink, raw := relayFixture(t, true)
			// GossipSub only forwards to its mesh, which forms on a one-second
			// heartbeat after the peers join the topic.
			time.Sleep(2 * time.Second)
			id := p2p.Hash(raw[:block.HashSize])
			canonical := must(compact.Encode(raw))
			sub := must(sink.topics.Block.Subscribe())
			defer sub.Cancel()
			for i := range tc.copies {
				altered := bytes.Clone(canonical)
				altered[(tc.offset+len(altered))%len(altered)] ^= byte(i + 1)
				if e := gossip.Publish(source.ctx, source.topics.Block, altered); e != nil {
					t.Fatal(e)
				}
			}
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			m, e := sub.Next(ctx)
			if e != nil {
				t.Fatal("propagation stopped", e)
			}
			if m.ReceivedFrom != relay.host.ID() || !bytes.Equal(m.Data, canonical) {
				t.Fatal("altered announcement relayed")
			}
			for _, s := range []*Service{relay, sink} {
				if frame, e := s.Ledger.Frame(id); e != nil || !bytes.Equal(frame, raw) {
					t.Fatal("block not accepted", e)
				}
			}
			if !faultFree(source, relay) || !faultFree(relay, source) || !faultFree(relay, sink) || !faultFree(sink, relay) {
				t.Fatal("honest peer penalized")
			}
			for _, s := range []*Service{source, relay, sink} {
				if e := s.Close(); e != nil {
					t.Fatal(e)
				}
				if used, duplicate := s.host.Memory.Stats(); used != 0 || duplicate != 0 {
					t.Fatal(used, duplicate)
				}
			}
		})
	}
}

func TestRelayDecision(t *testing.T) {
	// The relay lacks more than half of the transactions and downloads the block.
	for _, altered := range []bool{false, true} {
		source, relay, _, raw := relayFixture(t, false)
		b := must(compact.Encode(raw))
		if altered {
			b[len(b)-1] ^= 1
		}
		if relay.validate(t.Context(), source.host.ID(), p2p.MessageCompactBlock, b) == altered {
			t.Fatal("wrong relay decision, altered:", altered)
		}
		if frame, e := relay.Ledger.Frame(p2p.Hash(raw[:block.HashSize])); e != nil || !bytes.Equal(frame, raw) {
			t.Fatal("block not accepted", e)
		}
	}
}

func TestMismatchedShortID(t *testing.T) {
	source, relay, _, raw := relayFixture(t, false)
	hash := p2p.Hash(raw[:block.HashSize])
	list := must(compact.DecodeWithRules(must(compact.Encode(raw)), block.DefaultRules())).Missing
	request := func(list ...compact.Entry) error {
		_, done, e := relay.host.Request(t.Context(), source.host.ID(), p2p.MessageGetBlockTxs, compact.Request(hash, list))
		if done != nil {
			done()
		}
		return e
	}
	wrong := list[0]
	wrong.ID[0] ^= 1
	for range 3 {
		if e := request(wrong); !errors.Is(e, transport.RemoteError(p2p.ErrorNotFound)) {
			t.Fatal("mismatch", e)
		}
	}
	if e := request(list...); e != nil {
		t.Fatal("valid request", e)
	}
	// Leave room for two malformed requests before the disconnection at 50.
	id := relay.host.ID()
	if source.host.Guard.Penalize(id, 30) {
		t.Fatal("mismatch penalized")
	}
	if e := request(list[1], list[0]); !errors.Is(e, transport.RemoteError(p2p.ErrorInvalidRequest)) {
		t.Fatal("malformed request", e)
	}
	if source.host.Guard.Penalize(id, 0) {
		t.Fatal("early disconnection")
	}
	// The second closes the connection, possibly before the reply is read.
	if e := request(list[1], list[0]); e == nil {
		t.Fatal("malformed request accepted")
	}
	waitFor(t, "malformed request penalty", func() bool { return source.host.Guard.Penalize(id, 0) })
}

func TestDifferentGenesis(t *testing.T) {
	var now atomic.Uint64
	makeNode := func() *Service {
		return node(t, must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, must(identity.GenerateKey()))), &now)
	}
	a, b := makeNode(), makeNode()
	connect(t, a, b, false)
	// Discovery can reconnect until the status budget is empty. The handshake
	// timeout then closes the last connection after ten seconds.
	waitUpTo(t, 20*time.Second, "incompatible TCP peer disconnected", func() bool { return len(a.host.Network().Peers()) == 0 })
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
			clock.Add(block.MinimumBlockInterval)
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
	id := must(ctx.Hash(wd))
	raw := must(transaction.Marshal(wd))
	if err := s.broadcast(wd, publish); !errors.Is(err, failed) || !errors.Is(err, ErrRelayDeferred) {
		t.Fatal("hidden failure", err)
	}
	if !errors.Is(s.MaintenanceError(), failed) || !bytes.Equal(s.Ledger.PoolRaw(id), raw) {
		t.Fatal("lost relay failure or local transaction")
	}
	if ok, err := s.admit(must(transaction.Marshal(wd)), nil); ok || err != nil {
		t.Fatal("remote duplicate")
	}
	if err := s.broadcast(wd, publish); err != nil || calls != 2 {
		t.Fatal(err, calls)
	}
	if ids := s.Ledger.PoolPage(nil); len(ids) != 1 || ids[0] != id || errors.Is(s.MaintenanceError(), failed) {
		t.Fatal("retry changed admission or retained the error")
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

// Only the first source has the block. Every page must reach it.
func TestPagesReachFirstSource(t *testing.T) {
	raw := must(transaction.Marshal(must(transaction.NewGenesisWithdrawal(0, 20, p2p.ID{1}, transaction.Recipient{RecipientAddress: identity.Address{3}, Amount: must(monetary.ParseGLB("1"))}))))
	ids := []peer.ID{"origin", "a", "b", "c", "d"}
	for n := 1; n <= len(ids); n++ {
		for pages := 1; pages <= 9; pages++ {
			parts := make([][]byte, pages*p2p.MaxRequestedTransactions)
			c := &compact.Candidate{Parts: make([][]byte, len(parts))}
			for i := range parts {
				parts[i] = raw
				c.Missing = append(c.Missing, compact.Entry{Index: uint32(i), ID: p2p.ShortID(raw)})
			}
			var active atomic.Int32
			request := func(_ context.Context, id peer.ID, _ byte, b []byte) ([]byte, func(), error) {
				defer active.Add(-1)
				if active.Add(1) > 8 {
					t.Error("too many concurrent pages")
				}
				if id != ids[0] {
					return nil, nil, transport.RemoteError(p2p.ErrorNotFound)
				}
				page, err := compact.Respond(b, parts)
				return page, func() {}, err
			}
			if !fillPages(t.Context(), c, c.Missing, ids[:n], request, func(peer.ID, int) { t.Error("unexpected fault") }) {
				t.Fatal("missing pages", n, pages)
			}
		}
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
	now.Store(block.MinimumBlockInterval)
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
		clock.Add(block.MinimumBlockInterval)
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
	var logs bytes.Buffer
	s := &Service{syncLogger: slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})), ctx: a.ctx, Ledger: a.Ledger, host: a.host, cfg: a.cfg, net: a.net, peers: map[peer.ID]remote{}}
	s.cfg.MempoolSync = false
	defer s.wg.Wait()
	for _, id := range []peer.ID{"local-a", "local-b"} {
		s.peers[id] = remote{id: id, status: base}
	}
	id := b.host.ID()
	s.peers[id] = remote{id: id, status: claim, changed: time.Now()}
	s.synchronize()
	p := s.Progress()
	if !strings.Contains(logs.String(), "Synchronization retry scheduled") {
		t.Fatal(logs.String())
	}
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
		if err := adopt(a.Ledger, [][]byte{raw}); err != nil {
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

func TestHistoryFifthSource(t *testing.T) {
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, must(identity.GenerateKey())))
	raw := must(g.MarshalBinary())
	s := &Service{host: &transport.Transport{Memory: transport.NewBudget(8 << 20)}, ctx: context.Background(), downloads: make(chan struct{}, 1), peers: make(map[peer.ID]remote)}
	s.net = protocol.NetworkConfig{Mode: protocol.CompiledNetworkMode, ChainID: block.ChainID{1}, GenesisBlockHash: g.Hash, Consensus: protocol.Consensus{BaseDifficulty: 1000, DifficultyGrowthInterval: 105120}}
	s.cfg.MaxRequestRetries = 3
	ids := []peer.ID{"a", "b", "c", "d", "e"}
	for i, id := range ids {
		s.peers[id] = remote{id: id, latency: time.Duration(i)}
	}
	var tried []peer.ID
	held := 0
	request := func(ctx context.Context, src peer.ID, kind byte, payload []byte) ([]byte, func(), error) {
		if kind != p2p.MessageGetBlock || !bytes.Equal(payload, g.Hash[:]) || len(s.downloads) != 1 {
			t.Fatal("wrong request or missing download slot")
		}
		tried = append(tried, src)
		if src != ids[4] {
			return nil, nil, transport.RemoteError(p2p.ErrorNotFound)
		}
		held++
		return raw, func() { held-- }, nil
	}
	_, _, err := s.fetchHistory(g.Hash, 0, true, request)
	var failed *fetchError
	if !errors.Is(err, ErrBodyUnavailable) || !errors.As(err, &failed) || len(failed.sources) != 4 || len(tried) != 4 {
		t.Fatal("wrong first round", tried, err)
	}
	for i, src := range tried {
		if src != ids[i] || failed.sources[i] != src {
			t.Fatal("repeated or skipped source", tried)
		}
	}
	if other := s.historyRound(p2p.Hash{99}, 0, false); other[0] != ids[0] {
		t.Fatal("unrelated dependency advanced")
	}
	got, release, err := s.fetchHistory(g.Hash, 0, true, request)
	if err != nil || !bytes.Equal(got, raw) || len(tried) != 5 || tried[4] != ids[4] || held != 1 {
		t.Fatal("fifth source not reached", tried, err)
	}
	release()
	if _, ok := s.history[g.Hash]; ok || held != 0 || len(s.downloads) != 0 {
		t.Fatal("resolved dependency retained resources")
	}
}

func TestHistoryCoverage(t *testing.T) {
	list := []remote{
		{id: "isolated", status: p2p.Status{Earliest: 11, Height: 20}},
		{id: "short", status: p2p.Status{Height: 9}},
		{id: "lower", status: p2p.Status{Earliest: 10, Height: 20}},
		{id: "upper", status: p2p.Status{Height: 10}},
	}
	got := historySources(list, 10, true, historyTurn{})
	if len(got) != 4 || got[0] != "lower" || got[1] != "upper" || got[2] != "isolated" || got[3] != "short" {
		t.Fatal("coverage boundaries or isolated bodies lost", got)
	}
	if historySources(list, 10, true, historyTurn{last: "upper"})[0] != "isolated" {
		t.Fatal("coverage starved an isolated source")
	}
	if historySources(list, 0, false, historyTurn{})[0] != "isolated" {
		t.Fatal("unknown height treated as genesis")
	}
	now := time.Now()
	list[2].changed = now.Add(time.Second)
	if historySources(list, 10, true, historyTurn{last: "upper", at: now})[0] != "lower" {
		t.Fatal("new coverage did not wake the preferred source")
	}
	tip := tipRecord{checked: now, expires: now.Add(tipLifetime)}
	tip.Target, tip.TargetHeight = p2p.Hash{1}, 10
	tip.failed(now, ledger.ErrHistoryPending)
	list[0].changed = now.Add(time.Millisecond)
	if tip.reusable(list[0].changed, tip.base, list[:1]) {
		t.Fatal("new isolated source ignored during history backoff")
	}
}

func TestHistoryCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := &Service{ctx: ctx, downloads: make(chan struct{}, 1), peers: map[peer.ID]remote{"source": {id: "source"}}}
	id := p2p.Hash{1}
	started := make(chan struct{})
	done := make(chan error, 1)
	var held atomic.Int32
	go func() {
		_, _, err := s.fetchHistory(id, 1, true, func(ctx context.Context, src peer.ID, k byte, b []byte) ([]byte, func(), error) {
			held.Add(1)
			close(started)
			<-ctx.Done()
			return nil, func() { held.Add(-1) }, ctx.Err()
		})
		done <- err
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("download did not start")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) || len(s.downloads) != 0 || held.Load() != 0 || len(s.history) != 0 {
			t.Fatal("cancelled download leaked resources", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancellation blocked")
	}
}

func TestSyncEvents(t *testing.T) {
	for _, scenario := range []string{"at completion", "burst", "after completion"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				s := &Service{ctx: ctx, cancel: cancel, wake: make(chan struct{}, 1)}
				defer s.Close()
				finish := make(chan struct{})
				ticks := make(chan time.Time)
				var rounds, active atomic.Int32
				synchronize := func() {
					if active.Add(1) != 1 {
						t.Error("overlapping synchronization rounds")
					}
					defer active.Add(-1)
					if rounds.Add(1) == 1 {
						select {
						case <-finish:
						case <-ctx.Done():
						}
					}
				}
				processed := 0
				s.run(func() {
					s.syncEvents(ticks, synchronize, func(i int) {
						if i != processed {
							t.Error("synchronization changed the periodic counter")
						}
						processed++
					})
				})
				s.signal()
				synctest.Wait()
				if rounds.Load() != 1 || active.Load() != 1 {
					t.Fatal("first round did not reach the barrier")
				}
				ticks <- time.Now()
				synctest.Wait()
				if processed != 1 {
					t.Fatal("worker blocked periodic processing")
				}
				switch scenario {
				case "at completion":
					s.signal()
					close(finish)
				case "burst":
					for range 32 {
						s.signal()
						synctest.Wait()
					}
					if rounds.Load() != 1 {
						t.Fatal("burst started another round before completion")
					}
					s.signal()
					close(finish)
				case "after completion":
					close(finish)
					synctest.Wait()
					s.signal()
				}
				// No further tick is supplied to wake the second round.
				synctest.Wait()
				if rounds.Load() != 2 || active.Load() != 0 {
					t.Fatal("lost or repeated synchronization", rounds.Load())
				}
				ticks <- time.Now()
				synctest.Wait()
				if processed != 2 || rounds.Load() != 2 {
					t.Fatal("unexpected periodic work or stale repeat")
				}
			})
		})
	}
}

func TestSyncEventsRejectedStartAndClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		s := &Service{ctx: ctx, cancel: cancel, wake: make(chan struct{}, 1)}
		defer s.Close()
		var rounds atomic.Int32
		s.run(func() {
			s.syncEvents(nil, func() {
				rounds.Add(1)
				<-ctx.Done()
			}, nil)
		})
		// Force run to reject the first request without stopping the loop.
		s.mu.Lock()
		s.closed = true
		s.mu.Unlock()
		s.signal()
		synctest.Wait()
		if rounds.Load() != 0 {
			t.Fatal("rejected worker started")
		}
		s.mu.Lock()
		s.closed = false
		s.mu.Unlock()
		s.signal()
		synctest.Wait()
		if rounds.Load() != 1 {
			t.Fatal("rejection left synchronization busy")
		}
		s.signal()
		synctest.Wait()
		if err := s.Close(); err != nil || rounds.Load() != 1 {
			t.Fatal("shutdown started pending work", err, rounds.Load())
		}
	})
}

func TestPoolSyncSingleFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		s := &Service{ctx: ctx, cancel: cancel, wake: make(chan struct{}, 1)}
		defer s.Close()
		s.cfg.MempoolSync = true
		s.cfg.MempoolSyncPeers = 1
		s.cfg.MempoolSyncIntervalSeconds = 5
		list := []remote{{id: "first"}, {id: "unused"}}
		query, stop := context.WithCancel(ctx)
		defer stop()
		var calls, active atomic.Int32
		from := func(id peer.ID) {
			if active.Add(1) != 1 {
				t.Error("overlapping pool queries")
			}
			defer active.Add(-1)
			switch calls.Add(1) {
			case 1:
				if id != "first" {
					t.Error("wrong first peer")
				}
				<-query.Done()
			case 2:
				if id != "fresh" {
					t.Error("stale peer list")
				}
			default:
				t.Error("unexpected extra query")
			}
		}
		s.startPoolSync(list, from)
		synctest.Wait()
		if active.Load() != 1 {
			t.Fatal("query did not start")
		}
		// A blocked request must not hold the peer lock.
		s.State()
		s.startPoolSync(list, from)
		if s.poolAgain {
			t.Fatal("request before the interval queued another round")
		}
		time.Sleep(6 * time.Second)
		for range 32 {
			go s.startPoolSync(list, from)
		}
		synctest.Wait()
		if calls.Load() != 1 || !s.poolRunning || !s.poolAgain || len(s.wake) != 0 {
			t.Fatal("overdue requests did not coalesce")
		}
		stop()
		synctest.Wait()
		if active.Load() != 0 || s.poolRunning || s.poolAgain || len(s.wake) != 1 {
			t.Fatal("query cancellation retained the reservation or lost the wakeup")
		}
		<-s.wake
		s.startPoolSync([]remote{{id: "fresh"}}, from)
		synctest.Wait()
		s.startPoolSync(list, from)
		synctest.Wait()
		if calls.Load() != 2 || active.Load() != 0 || s.poolRunning || len(s.wake) != 0 {
			t.Fatal("incorrect interval after restart")
		}
	})
}

func TestPoolSyncExitPaths(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		s := &Service{ctx: ctx, cancel: cancel, wake: make(chan struct{}, 1)}
		defer s.Close()
		s.cfg.MempoolSyncPeers = 2
		s.cfg.MempoolSyncIntervalSeconds = 1
		list := []remote{{id: "first"}, {id: "second"}}
		unexpected := func(peer.ID) { t.Error("unexpected query") }
		s.startPoolSync(list, unexpected)
		s.cfg.MempoolSync = true
		s.startPoolSync(nil, unexpected)
		s.closed = true
		s.startPoolSync(list, unexpected)
		s.closed = false
		synctest.Wait()
		if s.poolRunning || s.poolAgain || !s.lastPool.IsZero() {
			t.Fatal("skipped work consumed the interval")
		}
		var calls atomic.Int32
		s.startPoolSync(list, func(id peer.ID) {
			calls.Add(1)
			<-ctx.Done()
		})
		synctest.Wait()
		time.Sleep(time.Second)
		s.startPoolSync(list, unexpected)
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if calls.Load() != 1 || s.poolRunning || s.poolAgain || len(s.wake) != 0 {
			t.Fatal("shutdown retained the reservation or scheduled more work")
		}
	})
}

func TestServiceCloseStopsLedgerAdmission(t *testing.T) {
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, must(identity.GenerateKey())))
	var now atomic.Uint64
	s := node(t, g, &now)
	cancelled, resume := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resume) })
	defer unblock()
	if !s.run(func() {
		<-s.ctx.Done()
		close(cancelled)
		<-resume
	}) {
		t.Fatal("worker rejected")
	}
	closed := make(chan error, 2)
	for range 2 {
		go func() { closed <- s.Close() }()
	}
	select {
	case <-cancelled:
	case <-time.After(5 * time.Second):
		t.Fatal("service did not cancel network work")
	}
	if _, err := s.Ledger.Block(g.Hash); !errors.Is(err, disk.ErrClosed) {
		t.Fatal("ledger accepted a read while stopping", err)
	}
	select {
	case err := <-closed:
		t.Fatal("closed before network worker returned", err)
	default:
	}
	unblock()
	for range 2 {
		select {
		case err := <-closed:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("service shutdown blocked")
		}
	}
}

func TestLedgerCloseCancelsServiceDownloads(t *testing.T) {
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, must(identity.GenerateKey())))
	var now atomic.Uint64
	s := node(t, g, &now)
	if err := s.Ledger.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-s.ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("ledger shutdown did not cancel the service context")
	}
}

func TestSubscriptionMaintenanceError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := &Service{ctx: ctx, Ledger: &ledger.Ledger{}}
	tx := errors.New("transaction subscription stopped")
	block := errors.New("block subscription stopped")
	retry := errors.New("transaction retry failed")
	s.reportSubscription(p2p.MessageTx, tx)
	s.reportSubscription(p2p.MessageCompactBlock, block)
	s.reportSubscription(p2p.MessageTx, retry)
	if err := s.MaintenanceError(); errors.Is(err, tx) || !errors.Is(err, retry) || !errors.Is(err, block) {
		t.Fatal("expected latest error for each topic", err)
	}
	s.reportSubscription(p2p.MessageTx, nil)
	if err := s.MaintenanceError(); errors.Is(err, retry) || !errors.Is(err, block) {
		t.Fatal("recovery must clear only the transaction error", err)
	}
	s.reportSubscription(p2p.MessageCompactBlock, nil)
	cancel()
	s.reportSubscription(p2p.MessageTx, context.Canceled)
	if err := s.MaintenanceError(); err != nil {
		t.Fatal(err)
	}
}

func TestDownloadedFrameAdoption(t *testing.T) {
	key := must(identity.GenerateKey())
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, key))
	var now atomic.Uint64
	producer, target := node(t, g, &now), node(t, g, &now)
	raw := mine(t, producer, key)
	id := p2p.Hash(raw[:block.HashSize])
	cursor := target.Ledger.Branch()
	releases := 0
	download := func() frame {
		reply := bytes.Clone(raw)
		f := must(target.downloadFrom(target.ctx, id, []peer.ID{"source"}, func(context.Context, peer.ID, byte, []byte) ([]byte, func(), error) {
			return reply, func() { releases++ }, nil
		}))
		if f.decoded == nil || f.decoded.Hash() != id {
			t.Fatal("missing decoded download")
		}
		// Adoption must not decode the transport buffer a second time.
		clear(reply)
		return f
	}
	f := download()
	if err := f.consume(target.ctx, cursor, nil); !errors.Is(err, ledger.ErrDeferred) || releases != 1 || target.Ledger.View().Tip() != g.Hash {
		t.Fatal("early activation or missing release", err, releases)
	}
	ctx, cancel := context.WithCancel(target.ctx)
	cancel()
	f = download()
	if err := f.consume(ctx, cursor, nil); !errors.Is(err, context.Canceled) || releases != 2 {
		t.Fatal("canceled download retained permit", err)
	}
	f = download()
	if err := f.consume(target.ctx, cursor, disk.ErrClosed); !errors.Is(err, disk.ErrClosed) || releases != 3 {
		t.Fatal("skipped download retained permit", err)
	}
	now.Store(block.MinimumBlockInterval)
	if err := producer.Ledger.Process(); err != nil {
		t.Fatal(err)
	}
	f = download()
	if err := f.consume(target.ctx, cursor, nil); err != nil || releases != 4 || f.release != nil || f.decoded != nil {
		t.Fatal("adoption or permit release failed", err)
	}
	if !bytes.Equal(must(target.Ledger.Block(id)), raw) || !bytes.Equal(target.Ledger.View().Metadata(), producer.Ledger.View().Metadata()) {
		t.Fatal("stored bytes or state differ from local activation")
	}
	if err := target.Ledger.View().Audit(); err != nil {
		t.Fatal(err)
	}
}

// Compare the CPU passes before the synchronous write on identical input.
// Database latency is deliberately excluded from both cases.
func BenchmarkHistoricalPasses(b *testing.B) {
	key := must(identity.GenerateKey())
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, key))
	var now atomic.Uint64
	source := node(b, g, &now)
	parent := source.Ledger.View()
	raw := mine(b, source, key)
	id := p2p.Hash(raw[:block.HashSize])
	v := must(validation.New(validation.DefaultLimits()))
	for _, path := range []string{"reference", "decoded"} {
		b.Run(path, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(raw)))
			var decodes, serializations, validations int
			for b.Loop() {
				var r validation.Result
				if path == "reference" {
					var received, adopted block.Block
					if err := received.UnmarshalBinary(raw); err != nil || received.Hash != id || received.CheckHash() != nil {
						b.Fatal("download failed", err)
					}
					decodes++
					if err := adopted.UnmarshalBinary(raw); err != nil {
						b.Fatal(err)
					}
					decodes++
					r = v.ValidateBlock(parent, &adopted, block.MinimumBlockInterval)
					validations++
					if _, err := adopted.MarshalBinary(); err != nil {
						b.Fatal(err)
					}
					serializations++
				} else {
					decoded := must(disk.DecodeFrame(raw))
					decodes++
					if decoded.Hash() != id || decoded.CheckHash() != nil {
						b.Fatal("download failed")
					}
					r = decoded.Validate(v, parent, 300)
					validations++
				}
				if r.Status != validation.Valid || r.View().Tip() != id {
					b.Fatal(r)
				}
			}
			b.ReportMetric(float64(decodes)/float64(b.N), "decodes/block")
			b.ReportMetric(float64(serializations)/float64(b.N), "serializations/block")
			b.ReportMetric(float64(validations)/float64(b.N), "validations/block")
		})
	}
}

func TestResumeAcrossSources(t *testing.T) {
	key := must(identity.GenerateKey())
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, key))
	var x, y atomic.Uint64
	source, local := node(t, g, &x), node(t, g, &y)
	other := must(identity.GenerateKey())
	extend := func(n *Service, clock *atomic.Uint64, signer *identity.PrivateKey, count int) {
		for range count {
			mine(t, n, signer)
			clock.Add(block.MinimumBlockInterval)
			if err := n.Ledger.Process(); err != nil {
				t.Fatal(err)
			}
		}
	}
	extend(source, &x, key, 9)
	extend(local, &y, other, 7)
	y.Store(x.Load())
	s := &Service{ctx: local.ctx, Ledger: local.Ledger, cfg: local.cfg, net: local.net, host: local.host}
	s.cfg.MaxConcurrentBlockDownloads = 1
	status := source.Ledger.NetworkStatus()
	stop := must(source.Ledger.ActiveHash(7))
	anchor := must(source.Ledger.ActiveHash(6))
	requests := make(map[p2p.Hash]int)
	var locators []p2p.Hash
	headers := func(ctx context.Context, src peer.ID, kind byte, payload []byte) ([]byte, func(), error) {
		loc := must(p2p.ParseLocator(payload, s.net.GenesisBlockHash))
		locators = append(locators, loc.Hashes[0])
		raw, code, release := source.serve(kind, payload)
		if code != 0 {
			t.Fatal("header response", code)
		}
		return raw, release, nil
	}
	fetch := func(ctx context.Context, id p2p.Hash, ids []peer.ID, recent bool) (frame, error) {
		requests[id]++
		if id == stop && ids[0] != "third" {
			return frame{}, ErrNoSource
		}
		raw, err := source.Ledger.Block(id)
		return frame{raw: raw}, err
	}
	var p Progress
	run := func(id peer.ID) error {
		r := remote{id: id, status: status}
		s.peers = map[peer.ID]remote{id: r}
		locators = nil
		p = Progress{Target: status.Tip, TargetHeight: status.Height}
		return s.followWith(s.ctx, r, []remote{r}, &p, headers, fetch)
	}
	if err := run("first"); !errors.Is(err, ErrNoSource) || len(locators) < 3 || p.ValidatedHeight != 6 || p.LinkedHeight != 9 {
		t.Fatal("wrong interruption checkpoint", err, p, len(locators))
	}
	if err := run("second"); !errors.Is(err, ErrNoSource) || len(locators) != 1 || locators[0] != anchor {
		t.Fatal("second source repeated the prefix", err, locators)
	}
	extend(local, &y, other, 1)
	if err := run("third"); err != nil || len(locators) == 0 || locators[0] == anchor {
		t.Fatal("changed base did not restart the locator", err)
	}
	for h := uint64(1); h <= status.Height; h++ {
		id := must(source.Ledger.ActiveHash(h))
		want := 1
		if id == stop {
			want = 3
		}
		if requests[id] != want {
			t.Fatal("unexpected body requests", h, requests[id], want)
		}
	}
	if len(s.branches) != 0 || s.Ledger.View().Tip() != status.Tip || p.ValidatedHeight != status.Height {
		t.Fatal("incomplete adoption or retained cursor", p)
	}
}

func TestPausedBranchBounds(t *testing.T) {
	s := &Service{}
	now := time.Now()
	for i := 1; i <= maxPausedBranches+1; i++ {
		s.pauseBranch(p2p.Hash{byte(i)}, branchProgress{until: now.Add(time.Duration(i) * time.Minute)})
	}
	if _, ok := s.branches[p2p.Hash{1}]; ok || len(s.branches) != maxPausedBranches {
		t.Fatal("oldest cursor not evicted")
	}
	s.retryDue(now.Add(tipLifetime))
	if len(s.branches) != 0 {
		t.Fatal("idle cursors retained")
	}
}

// sideBranch extends a node past the alternative depth limit. It returns
// the frames of a longer competing branch on the same genesis.
func sideBranch(t *testing.T, g *block.Block, s *Service, now *atomic.Uint64) [][]byte {
	t.Helper()
	var clock atomic.Uint64
	source := node(t, g, &clock)
	key, other := must(identity.GenerateKey()), must(identity.GenerateKey())
	var frames [][]byte
	for i := range config.MaxAlternativeBranchDepth + 3 {
		frames = append(frames, mine(t, source, other))
		clock.Add(block.MinimumBlockInterval)
		if err := source.Ledger.Process(); err != nil {
			t.Fatal(err)
		}
		if i < config.MaxAlternativeBranchDepth+2 {
			mine(t, s, key)
		}
		now.Add(block.MinimumBlockInterval)
		if err := s.Ledger.Process(); err != nil {
			t.Fatal(err)
		}
	}
	return frames
}

func pruned(s *Service, raw []byte) bool {
	_, err := s.Ledger.Block(p2p.Hash(raw[:block.HashSize]))
	return errors.Is(err, disk.ErrMissing)
}

func TestPausedBranchHistory(t *testing.T) {
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, must(identity.GenerateKey())))
	var now atomic.Uint64
	s := node(t, g, &now)
	frames := sideBranch(t, g, s, &now)
	pause := func() branchProgress {
		cursor := s.Ledger.Branch()
		if err := cursor.Adopt(frames[:1]); err != nil {
			t.Fatal(err)
		}
		return branchProgress{cursor: cursor, until: time.Now().Add(time.Minute)}
	}
	tip := p2p.Hash{1}
	s.pauseBranch(tip, pause())
	// The background worker runs at least once per second.
	time.Sleep(1500 * time.Millisecond)
	if pruned(s, frames[0]) {
		t.Fatal("paused branch lost its history")
	}
	s.takeBranch(tip).cursor.Close()
	for name, release := range map[string]func(){
		"expired": func() { s.retryDue(time.Now().Add(tipLifetime)) },
		"evicted": func() {
			for i := range maxPausedBranches {
				s.pauseBranch(p2p.Hash{byte(i + 2)}, branchProgress{until: time.Now().Add(time.Hour)})
			}
		},
		"stale": func() {
			saved := s.takeBranch(tip)
			saved.until = time.Now()
			s.pauseBranch(tip, saved)
		},
	} {
		s.pauseBranch(tip, pause())
		release()
		waitFor(t, name, func() bool { return pruned(s, frames[0]) })
		s.retryDue(time.Now().Add(tipLifetime * 10))
	}
}

func TestFinishedBranchRelease(t *testing.T) {
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, must(identity.GenerateKey())))
	var now, clock atomic.Uint64
	local, source := node(t, g, &now), node(t, g, &clock)
	sideBranch(t, g, local, &now)
	first := mine(t, source, must(identity.GenerateKey()))
	clock.Add(block.MinimumBlockInterval)
	if err := source.Ledger.Process(); err != nil {
		t.Fatal(err)
	}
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
	if err := s.followWith(s.ctx, r, []remote{r}, &p, headers, fetch); err != nil || p.ValidatedHeight != 1 || pruned(s, first) {
		t.Fatal("branch not adopted", err, p)
	}
	waitFor(t, "finished branch release", func() bool { return pruned(s, first) })
}

func TestSlowSyncKeepsArchive(t *testing.T) {
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, must(identity.GenerateKey())))
	var now atomic.Uint64
	s := node(t, g, &now)
	frames := sideBranch(t, g, s, &now)
	cursor := s.Ledger.Branch()
	defer cursor.Close()
	for _, raw := range frames {
		f := frame{raw: raw}
		if err := f.consume(s.ctx, cursor, nil); err != nil {
			t.Fatal(err)
		}
		time.Sleep(400 * time.Millisecond)
	}
	if status := s.Ledger.NetworkStatus(); status.Tip != p2p.Hash(frames[len(frames)-1][:block.HashSize]) || status.Earliest != 0 {
		t.Fatal("incomplete archive after synchronization", status.Height, status.Earliest)
	}
	for _, raw := range frames {
		if pruned(s, raw) {
			t.Fatal("missing active body")
		}
	}
}

func TestMiningWithMissingHistory(t *testing.T) {
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, must(identity.GenerateKey())))
	var now atomic.Uint64
	local := node(t, g, &now)
	frames := sideBranch(t, g, local, &now)
	if r := local.Ledger.Submit(frames[0]); r.Status != validation.Valid {
		t.Fatal(r)
	}
	waitFor(t, "pruned alternative", func() bool { return pruned(local, frames[0]) })
	if r := local.Ledger.Submit(frames[1]); r.Status != validation.MissingContext {
		t.Fatal(r)
	}
	err := local.Ledger.Process()
	if !errors.Is(err, ledger.ErrHistoryPending) || local.Ledger.HasPendingActivation() {
		t.Fatal("missing history not reported", err)
	}
	s := &Service{ctx: local.ctx, Ledger: local.Ledger, net: local.net, phase: Synced, peers: map[peer.ID]remote{"source": {}}, processErr: err}
	if !errors.Is(s.MaintenanceError(), ledger.ErrHistoryPending) || !s.MiningReady(false) {
		t.Fatal("unverified frame stopped mining", s.MaintenanceError())
	}
	for _, failure := range []error{disk.ErrIndex, errors.Join(err, disk.ErrIndex), ledger.ErrHistoryPending} {
		s.processErr = failure
		if s.MiningReady(false) {
			t.Fatal("ignored maintenance error", failure)
		}
	}
}

func TestInterruptedPoolRelay(t *testing.T) {
	k := must(identity.GenerateKey())
	chain := block.ChainID{1}
	g := must(genesis.CreateGenesisBlock(chain, 0, k))
	var now atomic.Uint64
	s := node(t, g, &now)
	txContext := g.Header.Context(chain)
	wd := must(transaction.NewGenesisWithdrawal(0, 20, must(txContext.Hash(g.Body[0])), transaction.Recipient{RecipientAddress: identity.Address{5}, Amount: must(monetary.ParseGLB("1"))}))
	raw := must(transaction.Marshal(wd))
	id := must(txContext.Hash(wd))
	ctx, cancel := context.WithCancel(s.ctx)
	defer cancel()
	calls := 0
	publish := func(data []byte) error {
		calls++
		if !bytes.Equal(data, raw) || !bytes.Equal(s.Ledger.PoolRaw(id), raw) {
			t.Fatal("publication preceded admission")
		}
		if calls == 1 {
			cancel()
			return ctx.Err()
		}
		return nil
	}
	err := s.relayTransaction(ctx, raw, &id, publish)
	if !errors.Is(err, ErrRelayDeferred) || !errors.Is(err, context.Canceled) {
		t.Fatal("missing interruption cause", err)
	}
	if err = s.MaintenanceError(); err != nil {
		t.Fatal("remote relay failure retained", err)
	}
	if err = s.relayTransaction(ctx, raw, &id, publish); !errors.Is(err, context.Canceled) || calls != 1 {
		t.Fatal("canceled request retried", err)
	}
	if err = s.relayTransaction(s.ctx, raw, &id, publish); err != nil || calls != 1 {
		t.Fatal("remote duplicate relayed", err)
	}
	if err = s.broadcast(wd, publish); err != nil || calls != 2 {
		t.Fatal("explicit retry failed", err)
	}
	if ids := s.Ledger.PoolPage(nil); len(ids) != 1 || ids[0] != id || !bytes.Equal(s.Ledger.PoolRaw(id), raw) {
		t.Fatal("local admission changed")
	}
}
