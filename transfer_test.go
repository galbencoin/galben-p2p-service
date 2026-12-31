// Memory budget, concurrency and choice of download sources.

package service

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"galben.org/node/internal/block"
	"galben.org/node/internal/config"
	"galben.org/node/internal/genesis"
	"galben.org/node/internal/identity"
	"galben.org/node/internal/p2p"
	"galben.org/node/internal/p2p/peers"
	"galben.org/node/internal/p2p/transport"
	"galben.org/node/internal/protocol"
	"galben.org/node/internal/storage/disk"
	"github.com/libp2p/go-libp2p/core/peer"
	"golang.org/x/time/rate"
)

func TestDownloadBudget(t *testing.T) {
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, must(identity.GenerateKey())))
	raw := must(g.MarshalBinary())
	cost := len(raw) + config.BlockDecodeBytes(len(raw), len(g.Body))
	t.Logf("minimum %d MiB, wire %d bytes, full charge %d bytes", config.MinTransferMiB, len(raw), cost)
	for _, capacity := range []int{cost - 1, cost} {
		budget := transport.NewBudget(int64(capacity))
		s := &Service{host: &transport.Transport{Memory: budget, Guard: peers.New(config.P2P{})}, downloads: make(chan struct{}, 1)}
		s.net = protocol.NetworkConfig{Mode: protocol.CompiledNetworkMode, ChainID: block.ChainID{1}, GenesisBlockHash: g.Hash}
		reply := bytes.Clone(raw)
		f, err := s.downloadFrom(t.Context(), g.Hash, []peer.ID{"source"}, func(context.Context, peer.ID, byte, []byte) ([]byte, func(), error) {
			return reply, budget.Acquire(len(reply)), nil
		})
		if capacity < cost {
			if !errors.Is(err, p2p.ErrBusy) || f.release != nil {
				t.Fatal(err)
			}
		} else {
			if err != nil {
				t.Fatal(err)
			}
			clear(reply)
			if used, _ := budget.Stats(); used != int64(cost) || f.decoded.CheckHash() != nil {
				t.Fatal(used)
			}
			if err := f.consume(t.Context(), nil, disk.ErrClosed); !errors.Is(err, disk.ErrClosed) {
				t.Fatal(err)
			}
		}
		if used, dup := budget.Stats(); used != 0 || dup != 0 || len(s.downloads) != 0 {
			t.Fatal(used, dup)
		}
	}
}

func BenchmarkDownloadedFrame(b *testing.B) {
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, must(identity.GenerateKey())))
	raw := must(g.MarshalBinary())
	b.ReportAllocs()
	b.SetBytes(int64(len(raw)))
	for b.Loop() {
		if _, err := disk.DecodeFrame(raw); err != nil {
			b.Fatal(err)
		}
	}
}

func TestPageConcurrency(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, m := range []int{1, 2, 4, 0} {
			var o outboundLimits
			slots := make(chan struct{}, pageConcurrency(m))
			var limit *rate.Limiter
			if m > 0 {
				limit = rate.NewLimiter(rate.Limit(m*config.MiB), 65536)
			}
			done := make(chan error, 8)
			for range 8 {
				go func() {
					_, release, err := o.reserve(t.Context(), []peer.ID{"source"}, p2p.MessageGetBlockTxs, slots)
					if err != nil {
						done <- err
						return
					}
					defer release()
					ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
					defer cancel()
					if limit != nil {
						for range p2p.MaxBlockTxsPayloadSize / 65536 {
							if err := limit.WaitN(ctx, 65536); err != nil {
								done <- err
								return
							}
						}
					}
					done <- nil
				}()
			}
			for range 8 {
				if err := <-done; err != nil {
					t.Fatal(m, err)
				}
			}
		}
	})
}

func TestStatusLatestTip(t *testing.T) {
	key := must(identity.GenerateKey())
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, key))
	var now atomic.Uint64
	a, b := node(t, g, &now), node(t, g, &now)
	connect(t, a, b, false)
	id := b.host.ID()
	waitFor(t, "handshake", func() bool { return a.allowed(id) && b.allowed(a.host.ID()) })
	for range 15 {
		a.queueStatus(id, true, false, a.status)
	}
	a.outbound.mu.Lock()
	queued := a.outbound.budgets[id].pending
	a.outbound.mu.Unlock()
	if !queued {
		t.Fatal("missing deferred update")
	}
	raw := mine(t, a, key)
	now.Store(block.MinimumBlockInterval)
	if err := a.Ledger.Process(); err != nil {
		t.Fatal(err)
	}
	until := time.Now().Add(15 * time.Second)
	for time.Now().Before(until) {
		b.mu.Lock()
		tip := b.peers[a.host.ID()].status.Tip
		b.mu.Unlock()
		if tip == p2p.Hash(raw[:block.HashSize]) {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("peer did not receive the latest tip")
}

func TestBlockSourcePreference(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var o outboundLimits
		ids := []peer.ID{"a", "b", "c"}
		o.slowBlock("a")
		if got := o.blockSources(ids, 1); !slices.Equal(got, []peer.ID{"c", "b", "a"}) {
			t.Fatal(got)
		}
		if got := o.blockSources(ids[:1], 0); len(got) != 1 || got[0] != "a" {
			t.Fatal(got)
		}
		time.Sleep(3 * time.Minute)
		o.sweep()
		if got := o.blockSources(ids, 0); got[2] != "a" {
			t.Fatal(got)
		}
		time.Sleep(7 * time.Minute)
		if got := o.blockSources(ids, 0); !slices.Equal(got, ids) {
			t.Fatal(got)
		}
	})
}
