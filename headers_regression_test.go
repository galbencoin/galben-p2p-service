// Invalid headers and blocks, and the peer that is penalized.

package service

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"galben.org/node/internal/block"
	"galben.org/node/internal/genesis"
	"galben.org/node/internal/identity"
	"galben.org/node/internal/p2p"
	"galben.org/node/internal/p2p/compact"
	"galben.org/node/internal/p2p/discovery"
	"galben.org/node/internal/p2p/transport"
	"galben.org/node/internal/storage/disk"
	"galben.org/node/internal/validation"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	lp "github.com/libp2p/go-libp2p/core/protocol"
	ma "github.com/multiformats/go-multiaddr"
)

func extend(t *testing.T, s *Service, k *identity.PrivateKey, now *atomic.Uint64, n int) (frames [][]byte) {
	t.Helper()
	for range n {
		frames = append(frames, mine(t, s, k))
		now.Add(block.MinimumBlockInterval)
		if e := s.Ledger.Process(); e != nil {
			t.Fatal(e)
		}
	}
	return frames
}

func decode(raw []byte) *block.Block {
	b := new(block.Block)
	if e := b.UnmarshalBinary(raw); e != nil {
		panic(e)
	}
	return b
}

// reseal searches for a nonce with preliminary proof of work and signs again.
func reseal(s *Service, b *block.Block, k *identity.PrivateKey) []byte {
	for i := uint64(0); ; i++ {
		binary.BigEndian.PutUint64(b.Header.Nonce[8:], i)
		b.Hash = must(b.Header.Hash())
		if b.CheckPreliminaryPoW(s.net.Consensus) == nil {
			break
		}
	}
	if e := b.Sign(s.net.ChainID, k); e != nil {
		panic(e)
	}
	return must(b.MarshalBinary())
}

func headerPage(list ...block.Header) []byte {
	b := p2p.BE.AppendUint16(nil, uint16(len(list)))
	for _, h := range list {
		b = append(b, must(h.MarshalBinary())...)
	}
	return b
}

// follower synchronizes the ledger of n with one scripted peer.
func follower(n *Service, id peer.ID, status p2p.Status) (*Service, remote) {
	r := remote{id: id, status: status}
	return &Service{ctx: n.ctx, Ledger: n.Ledger, cfg: n.cfg, net: n.net, host: n.host, peers: map[peer.ID]remote{id: r}}, r
}

func faulted(s *Service, id peer.ID, points int) bool {
	return s.host.Guard.Penalize(id, 50-points) && !s.host.Guard.Penalize(id+"control", 50-points)
}

func TestHeadersWithoutWork(t *testing.T) {
	k := must(identity.GenerateKey())
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, k))
	var now, clock atomic.Uint64
	local, source := node(t, g, &now), node(t, g, &clock)
	valid := decode(extend(t, source, k, &clock, 1)[0])
	forge := func(parent p2p.Hash, height uint64) block.Header {
		h := valid.Header
		h.Height, h.PreviousBlockHash, h.PowTarget = height, parent, [block.TargetSize]byte{}
		return h
	}
	first := forge(g.Hash, 1)
	for name, page := range map[string][]block.Header{
		"every header": {first, forge(must(first.Hash()), 2)},
		"last header":  {valid.Header, forge(valid.Hash, 2)},
	} {
		tip := page[len(page)-1]
		s, r := follower(local, peer.ID(name), p2p.Status{Tip: must(tip.Hash()), Height: tip.Height})
		headers := func(context.Context, peer.ID, byte, []byte) ([]byte, func(), error) {
			return headerPage(page...), func() {}, nil
		}
		bodies := 0
		fetch := func(context.Context, p2p.Hash, []peer.ID, bool) (frame, error) {
			bodies++
			return frame{}, ErrNoSource
		}
		var p Progress
		if e := s.followWith(s.ctx, r, []remote{r}, &p, headers, fetch); !errors.Is(e, p2p.ErrInvalid) || bodies != 0 {
			t.Error(name, "requested bodies:", bodies, e)
		}
		if !faulted(s, r.id, 30) {
			t.Error(name, "not penalized")
		}
	}
}

func TestInvalidBlockBlame(t *testing.T) {
	k := must(identity.GenerateKey())
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, k))
	var clock atomic.Uint64
	source := node(t, g, &clock)
	raw := extend(t, source, k, &clock, 1)[0]
	invalid := decode(raw)
	invalid.Header.ActivityProof[0] ^= 1
	signature := bytes.Clone(raw)
	signature[len(signature)-1] ^= 1
	payment := bytes.Clone(raw)
	payment[block.HashSize+block.HeaderSize+2] ^= 1
	for _, tc := range []struct {
		name          string
		header, body  []byte
		late, stopped bool
		chain, sender int
	}{
		{name: "consensus rule", header: reseal(source, invalid, k), chain: 50},
		{name: "producer signature", header: raw, body: signature, sender: 50},
		{name: "altered payment", header: raw, body: payment, sender: 50},
		{name: "clock", header: raw, late: true},
		{name: "storage", header: raw, stopped: true},
		{name: "valid", header: raw},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var now atomic.Uint64
			if !tc.late {
				now.Store(clock.Load())
			}
			if tc.body == nil {
				tc.body = tc.header
			}
			b := decode(tc.header)
			s, r := follower(node(t, g, &now), "chain", p2p.Status{Tip: b.Hash, Height: 1})
			headers := func(context.Context, peer.ID, byte, []byte) ([]byte, func(), error) {
				return headerPage(b.Header), func() {}, nil
			}
			fetch := func(ctx context.Context, id p2p.Hash, _ []peer.ID, _ bool) (frame, error) {
				return s.downloadFrom(ctx, id, []peer.ID{"sender"}, func(context.Context, peer.ID, byte, []byte) ([]byte, func(), error) {
					if tc.stopped {
						s.Ledger.BeginClose()
					}
					return tc.body, func() {}, nil
				})
			}
			var p Progress
			if e := s.followWith(s.ctx, r, []remote{r}, &p, headers, fetch); (e == nil) != (tc.name == "valid") {
				t.Fatal("unexpected result", e)
			}
			for id, points := range map[peer.ID]int{"chain": tc.chain, "sender": tc.sender} {
				if s.host.Guard.Penalize(id, 0) != (points == 50) || points == 0 && s.host.Guard.Penalize(id, 49) {
					t.Error("wrong penalty", string(id), points)
				}
			}
		})
	}
}

func TestActiveChainSkipped(t *testing.T) {
	k := must(identity.GenerateKey())
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, k))
	var now, clock atomic.Uint64
	local, source := node(t, g, &now), node(t, g, &clock)
	const fork, height = 4, 9
	shared := extend(t, source, k, &clock, fork)
	now.Store(clock.Load())
	if e := adopt(local.Ledger, shared); e != nil {
		t.Fatal(e)
	}
	extend(t, local, must(identity.GenerateKey()), &now, height-fork)
	extend(t, source, k, &clock, height-fork+1)
	run := func(origin *Service, status p2p.Status) (Progress, uint64, int, int, error) {
		s, r := follower(local, "source", status)
		s.cfg.MaxConcurrentBlockDownloads = 1
		var p Progress
		var validated uint64
		pages, bodies := 0, 0
		headers := func(_ context.Context, _ peer.ID, kind byte, payload []byte) ([]byte, func(), error) {
			loc := must(p2p.ParseLocator(payload, s.net.GenesisBlockHash))
			if pages == 0 {
				// The remote chooses the oldest anchor.
				loc.Hashes = loc.Hashes[len(loc.Hashes)-1:]
			}
			loc.Stop = p2p.Hash{}
			pages++
			raw, code, release := origin.serve(kind, loc.Bytes())
			if code != 0 {
				t.Fatal("header response", code)
			}
			return raw, release, nil
		}
		fetch := func(_ context.Context, id p2p.Hash, _ []peer.ID, _ bool) (frame, error) {
			if bodies == 0 {
				validated = p.ValidatedHeight
			}
			bodies++
			raw, e := origin.Ledger.Block(id)
			return frame{raw: raw}, e
		}
		e := s.followWith(s.ctx, r, []remote{r}, &p, headers, fetch)
		return p, validated, pages, bodies, e
	}
	claim := local.Ledger.NetworkStatus()
	claim.Tip, claim.Height = p2p.Hash{1}, height+1
	p, _, pages, bodies, e := run(local, claim)
	if !errors.Is(e, ErrNoSource) || p.ValidatedHeight != 0 || p.LinkedHeight != height || pages != height/3+1 || bodies != 0 {
		t.Error("active chain validated again", p, pages, bodies, e)
	}
	now.Store(clock.Load())
	status := source.Ledger.NetworkStatus()
	p, validated, _, bodies, e := run(source, status)
	if e != nil || validated != 0 || bodies != height-fork+1 || p.ValidatedHeight != status.Height || local.Ledger.View().Tip() != status.Tip {
		t.Error("wrong adoption after the common prefix", p, validated, bodies, e)
	}
}

func TestStaleHeaderTarget(t *testing.T) {
	k := must(identity.GenerateKey())
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, k))
	var now atomic.Uint64
	a, b := node(t, g, &now), node(t, g, &now)
	frames := extend(t, a, k, &now, 3)
	connect(t, b, a, false)
	waitFor(t, "chain", func() bool { return b.allowed(a.host.ID()) && b.Ledger.View().Tip() == a.Ledger.View().Tip() })
	loc := p2p.Locator{Max: 3, Stop: p2p.Hash(frames[0][:block.HashSize])}
	loc.Hashes = []p2p.Hash{a.Ledger.View().Tip(), g.Hash}
	for range 6 {
		raw, done, e := b.host.Request(t.Context(), a.host.ID(), p2p.MessageGetHeaders, loc.Bytes())
		if e != nil {
			t.Fatal("stale target rejected", e)
		}
		if !bytes.Equal(raw, []byte{0, 0}) {
			t.Error("unexpected headers", len(raw))
		}
		done()
	}
	if !faultFree(a, b) {
		t.Fatal("stale target penalized")
	}
}

// scriptedPeer announces a fixed status and serves one page of headers and
// complete blocks only. It counts the blocks served.
func scriptedPeer(t *testing.T, s *Service, status p2p.Status, page []byte, bodies map[p2p.Hash][]byte) (*transport.Transport, *atomic.Int32) {
	t.Helper()
	h := must(transport.New(s.cfg, must(discovery.Identity(t.TempDir()))))
	t.Cleanup(func() { h.Close() })
	served := new(atomic.Int32)
	for _, x := range p2p.Exchanges {
		h.SetStreamHandler(lp.ID(x.Protocol), func(st network.Stream) {
			defer st.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			stream := h.Wrap(ctx, st)
			b, done, e := stream.Receive(x.Request, false)
			if e != nil {
				st.Reset()
				return
			}
			defer done()
			var raw []byte
			switch x.Request {
			case p2p.MessageStatus:
				raw = status.Bytes()
			case p2p.MessageGetHeaders:
				raw = page
			case p2p.MessageGetBlock:
				if raw = bodies[p2p.Hash(b)]; raw != nil {
					served.Add(1)
				}
			}
			if raw != nil {
				p2p.Write(stream, x.Response, raw)
			} else {
				p2p.Write(stream, p2p.MessageError, []byte{p2p.ErrorNotFound})
			}
			stream.CloseWrite()
		})
	}
	addr := must(ma.NewMultiaddr(fmt.Sprintf("/ip4/127.0.0.1/tcp/%d", s.cfg.Port)))
	if e := h.Connect(t.Context(), peer.AddrInfo{ID: s.host.ID(), Addrs: []ma.Multiaddr{addr}}); e != nil {
		t.Fatal(e)
	}
	_, done, e := h.Request(t.Context(), s.host.ID(), p2p.MessageStatus, status.Bytes())
	if e != nil {
		t.Fatal(e)
	}
	done()
	return h, served
}

func TestInvalidChainDisconnects(t *testing.T) {
	k := must(identity.GenerateKey())
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, k))
	var clock atomic.Uint64
	source := node(t, g, &clock)
	raw := extend(t, source, k, &clock, 1)[0]
	forged, invalid := decode(raw), decode(raw)
	forged.Header.PowTarget = [block.TargetSize]byte{}
	if e := forged.Sign(source.net.ChainID, k); e != nil {
		t.Fatal(e)
	}
	invalid.Header.ActivityProof[0] ^= 1
	reseal(source, invalid, k)
	for name, tc := range map[string]struct {
		b      *block.Block
		bodies int32
	}{"no proof of work": {forged, 0}, "consensus rule": {invalid, 1}} {
		t.Run(name, func(t *testing.T) {
			now := new(atomic.Uint64)
			now.Store(clock.Load())
			s := node(t, g, now)
			status := source.Ledger.NetworkStatus()
			status.Tip = tc.b.Hash
			h, served := scriptedPeer(t, s, status, headerPage(tc.b.Header), map[p2p.Hash][]byte{tc.b.Hash: must(tc.b.MarshalBinary())})
			waitFor(t, "disconnection", func() bool { return len(s.host.Network().ConnsToPeer(h.ID())) == 0 })
			if served.Load() != tc.bodies || s.Ledger.View().Tip() != g.Hash {
				t.Fatal("bodies served:", served.Load())
			}
		})
	}
}

func TestInvalidAncestors(t *testing.T) {
	k := must(identity.GenerateKey())
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, k))
	var clock atomic.Uint64
	source := node(t, g, &clock)
	frames := extend(t, source, k, &clock, 3)
	for _, tc := range []struct {
		name   string
		alter  func(int, *block.Block)
		bodies int32
		points int
	}{
		{"no proof of work", func(i int, b *block.Block) {
			b.Header.PowTarget = [block.TargetSize]byte{}
			if e := b.Sign(source.net.ChainID, k); e != nil {
				t.Fatal(e)
			}
		}, 1, 30},
		{"consensus rule", func(i int, b *block.Block) {
			b.Header.ActivityProof[0] ^= 1
			reseal(source, b, k)
		}, 2, 50},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := new(atomic.Uint64)
			now.Store(clock.Load())
			s := node(t, g, now)
			parent := g.Hash
			bodies := make(map[p2p.Hash][]byte)
			for i, raw := range frames[:2] {
				b := decode(raw)
				b.Header.PreviousBlockHash = parent
				tc.alter(i, b)
				parent = b.Hash
				bodies[parent] = must(b.MarshalBinary())
			}
			child := decode(frames[2])
			child.Header.PreviousBlockHash = parent
			announcement := must(compact.Encode(reseal(s, child, k)))
			h, served := scriptedPeer(t, s, s.Ledger.NetworkStatus(), nil, bodies)
			waitFor(t, "status", func() bool { return s.allowed(h.ID()) })
			if s.validate(t.Context(), h.ID(), p2p.MessageCompactBlock, announcement) {
				t.Fatal("invalid branch relayed")
			}
			if served.Load() != tc.bodies {
				t.Error("bodies served:", served.Load())
			}
			if !faulted(s, h.ID(), tc.points) {
				t.Error("announcer not penalized")
			}
		})
	}
}

func TestHeaderReadFailure(t *testing.T) {
	k := must(identity.GenerateKey())
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, k))
	var now atomic.Uint64
	s := node(t, g, &now)
	frames := extend(t, s, k, &now, 3)
	id := func(i int) p2p.Hash { return p2p.Hash(frames[i][:block.HashSize]) }
	side := decode(frames[2])
	side.Header.Nonce[0] ^= 1
	lateral, unknown := must(side.Header.Hash()), p2p.Hash{9}
	failed := errors.New("read failure")
	run := func(failing, stop p2p.Hash, anchors ...p2p.Hash) (out []byte, code byte, last p2p.Hash) {
		out, code = s.headers(p2p.Locator{Hashes: anchors, Stop: stop, Max: 3}, func(id p2p.Hash) (disk.Record, error) {
			last = id
			switch id {
			case failing:
				return disk.Record{}, failed
			case lateral:
				return disk.Record{Header: side.Header}, nil
			}
			return s.Ledger.Record(id)
		})
		return
	}
	want := headerPage(decode(frames[1]).Header, decode(frames[2]).Header)
	for name, anchors := range map[string][]p2p.Hash{"missing": {unknown, id(0), g.Hash}, "side branch": {lateral, id(0), g.Hash}} {
		if out, code, _ := run(p2p.Hash{1}, id(2), anchors...); code != 0 || !bytes.Equal(out, want) {
			t.Fatal("did not reach the active anchor:", name, code)
		}
	}
	if out, code, _ := run(p2p.Hash{1}, unknown, id(0), g.Hash); code != p2p.ErrorNotFound || out != nil {
		t.Fatal("unknown stop", code)
	}
	if out, code, last := run(id(1), id(2), id(1), id(0), g.Hash); code != p2p.ErrorTemporarilyUnavailable || out != nil || last != id(1) {
		t.Fatal("failed anchor", code)
	}
	if out, code, last := run(id(2), id(2), id(0), g.Hash); code != p2p.ErrorTemporarilyUnavailable || out != nil || last != id(2) {
		t.Fatal("failed stop", code)
	}
	if out, code, _ := run(p2p.Hash{1}, id(2), id(0), g.Hash); code != 0 || !bytes.Equal(out, want) {
		t.Fatal("failure kept after recovery", code)
	}
	if r := s.Ledger.Submit(frames[0]); r.Status != validation.Duplicate {
		t.Fatal(r)
	}
}
