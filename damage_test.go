// Repair of damaged bodies with copies from other peers.

package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/libp2p/go-libp2p/core/peer"

	"galben.org/node/internal/block"
	"galben.org/node/internal/config"
	"galben.org/node/internal/genesis"
	"galben.org/node/internal/identity"
	"galben.org/node/internal/ledger"
	"galben.org/node/internal/p2p"
	"galben.org/node/internal/protocol"
	"galben.org/node/internal/storage/blockfile"
	"galben.org/node/internal/storage/disk"
)

// nodeAt matches node, with a data directory that the test can reach.
func nodeAt(t *testing.T, dir string, g *block.Block, now *atomic.Uint64) *Service {
	t.Helper()
	port := freePort(t)
	c := must(config.Load(map[string]string{"GALBEN_DATA_DIR": dir, "GALBEN_MIN_FREE_DISK_GIB": "0", "GALBEN_DB_CACHE_MIB": "4", "GALBEN_P2P_PORT": fmt.Sprint(port)}))
	cfg := protocol.NetworkConfig{Mode: protocol.CompiledNetworkMode, ChainID: block.ChainID{1}, GenesisBlockHash: g.Hash, Consensus: protocol.Consensus{BaseDifficulty: 2, DifficultyGrowthInterval: 105120}}
	s := must(OpenWithDiscovery(context.Background(), c, cfg, must(g.MarshalBinary()), now.Load, nil, nil, false))
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s
}

func damageBody(t *testing.T, s *Service, dir string, raw []byte) p2p.Hash {
	t.Helper()
	id := p2p.Hash(raw[:block.HashSize])
	r := must(s.Ledger.Record(id)).Body
	paths := must(filepath.Glob(filepath.Join(dir, "*", "blocks", fmt.Sprintf("blk%06d.dat", r.File))))
	if len(paths) != 1 {
		t.Fatal("segment not found", paths)
	}
	file := must(os.OpenFile(paths[0], os.O_RDWR, 0))
	defer file.Close()
	var b [1]byte
	offset := int64(r.Offset + blockfile.HeaderSize + r.Length/2)
	must(file.ReadAt(b[:], offset))
	b[0] ^= 1
	must(file.WriteAt(b[:], offset))
	return id
}

func TestDamagedBodyRepairedByPeer(t *testing.T) {
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, must(identity.GenerateKey())))
	var now atomic.Uint64
	dir := t.TempDir()
	local, remoteNode := nodeAt(t, dir, g, &now), node(t, g, &now)
	key := must(identity.GenerateKey())
	var frames [][]byte
	for range 3 {
		frames = append(frames, mine(t, local, key))
		now.Add(block.MinimumBlockInterval)
		if err := local.Ledger.Process(); err != nil {
			t.Fatal(err)
		}
	}
	if err := adopt(remoteNode.Ledger, frames); err != nil {
		t.Fatal(err)
	}
	id := damageBody(t, local, dir, frames[0])
	if _, err := local.Ledger.Block(id); !errors.Is(err, disk.ErrDamaged) {
		t.Fatal("damage not detected", err)
	}
	waitFor(t, "damage report", func() bool { return errors.Is(local.Ledger.MaintenanceError(), disk.ErrDamaged) })
	// Old damaged history has no effect on the active state.
	s := &Service{ctx: local.ctx, Ledger: local.Ledger, net: local.net, phase: Synced, peers: map[peer.ID]remote{"source": {}}}
	if err := s.MaintenanceError(); !errors.Is(err, ledger.ErrHistoryPending) || !s.MiningReady(false) {
		t.Fatal("damaged history stopped mining", err)
	}
	connect(t, local, remoteNode, false)
	waitFor(t, "repair", func() bool {
		raw, err := local.Ledger.Block(id)
		return err == nil && bytes.Equal(raw, frames[0])
	})
	waitFor(t, "clean report", func() bool { return local.Ledger.MaintenanceError() == nil })
}

func TestDownloadReplacesDamagedBody(t *testing.T) {
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, must(identity.GenerateKey())))
	var now, clock atomic.Uint64
	dir := t.TempDir()
	local, source := nodeAt(t, dir, g, &now), node(t, g, &clock)
	key, other := must(identity.GenerateKey()), must(identity.GenerateKey())
	var frames [][]byte
	for i := range 3 {
		frames = append(frames, mine(t, source, other))
		clock.Add(block.MinimumBlockInterval)
		if err := source.Ledger.Process(); err != nil {
			t.Fatal(err)
		}
		if i < 2 {
			mine(t, local, key)
		}
		now.Add(block.MinimumBlockInterval)
		if err := local.Ledger.Process(); err != nil {
			t.Fatal(err)
		}
	}
	if err := adopt(local.Ledger, frames[:1]); err != nil {
		t.Fatal(err)
	}
	damaged := damageBody(t, local, dir, frames[0])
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
	requests := make(map[p2p.Hash]int)
	fetch := func(_ context.Context, id p2p.Hash, _ []peer.ID, _ bool) (frame, error) {
		requests[id]++
		raw, err := source.Ledger.Block(id)
		return frame{raw: raw}, err
	}
	p := Progress{Target: status.Tip, TargetHeight: status.Height}
	if err := s.followWith(s.ctx, r, []remote{r}, &p, headers, fetch); err != nil || local.Ledger.View().Tip() != status.Tip {
		t.Fatal("damaged body stopped the download", err)
	}
	if raw, err := local.Ledger.Block(damaged); err != nil || !bytes.Equal(raw, frames[0]) || requests[damaged] != 1 {
		t.Fatal("downloaded copy not stored", err, requests[damaged])
	}
}
