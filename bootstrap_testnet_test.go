//go:build testnet

package service

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"galben.org/node/internal/block"
	"galben.org/node/internal/config"
	"galben.org/node/internal/genesis"
	"galben.org/node/internal/identity"
	"galben.org/node/internal/p2p/discovery"
	"galben.org/node/internal/protocol"
	"github.com/libp2p/go-libp2p/core/peer"
)

func bootstrapConfig(t *testing.T) config.Config {
	t.Helper()
	l := must(net.Listen("tcp4", "127.0.0.1:0"))
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	return must(config.Load(map[string]string{
		"GALBEN_DATA_DIR": t.TempDir(), "GALBEN_MIN_FREE_DISK_GIB": "0",
		"GALBEN_DB_CACHE_MIB": "4", "GALBEN_P2P_PORT": fmt.Sprint(port),
		"GALBEN_P2P_LOCAL_ONLY": "true", "GALBEN_P2P_LISTEN_ADDRESS": "127.0.0.1",
	}))
}

func openSeedService(t *testing.T, c config.Config, g *block.Block, logger *slog.Logger, seeds []string) *Service {
	t.Helper()
	netConfig := protocol.NetworkConfig{Mode: protocol.TestNetwork, ChainID: block.ChainID{1}, GenesisBlockHash: g.Hash, Consensus: protocol.Consensus{BaseDifficulty: 2, DifficultyGrowthInterval: 105120}}
	s, err := OpenWithBootstrap(context.Background(), c, netConfig, must(g.MarshalBinary()), nil, logger, seeds)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s
}

func TestExplicitBootstrapConnection(t *testing.T) {
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, must(identity.GenerateKey())))
	for _, quic := range []bool{false, true} {
		name := "tcp"
		if quic {
			name = "quic-with-retry"
		}
		t.Run(name, func(t *testing.T) {
			ac, bc := bootstrapConfig(t), bootstrapConfig(t)
			for bc.P2P.Port == ac.P2P.Port {
				bc = bootstrapConfig(t)
			}
			var a *Service
			var endpoint, id string
			if !quic {
				a = openSeedService(t, ac, g, nil, nil)
				d := a.Snapshot()
				id = d.PeerID
				for _, addr := range d.ListenAddresses {
					if strings.Contains(addr, "/tcp/") {
						endpoint = addr
					}
				}
			} else {
				// The seed identity exists but A is temporarily offline.
				key := must(discovery.Identity(ac.Directory(protocol.TestNetwork)))
				id = must(peer.IDFromPrivateKey(key)).String()
				endpoint = fmt.Sprintf("/ip4/127.0.0.1/udp/%d/quic-v1", ac.P2P.Port)
			}
			if endpoint == "" {
				t.Fatal("seed endpoint missing")
			}
			seed := endpoint + "/p2p/" + id
			var logs logBuffer
			logger := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
			b := openSeedService(t, bc, g, logger, []string{seed, seed})
			if quic {
				deadline := time.Now().Add(20 * time.Second)
				for !strings.Contains(logs.String(), "retry scheduled") || !strings.Contains(logs.String(), id) {
					if time.Now().After(deadline) {
						t.Fatal("unavailable seed retry missing", logs.String())
					}
					time.Sleep(20 * time.Millisecond)
				}
				a = openSeedService(t, ac, g, nil, nil)
				if a.Snapshot().PeerID != id {
					t.Fatal("seed identity changed")
				}
			}
			// No manual Connect: B's discovery loop must establish the session.
			deadline := time.Now().Add(40 * time.Second)
			for {
				d := b.Snapshot()
				for _, p := range d.Peers {
					if p.ID == id && p.Compatible && p.Outbound > 0 && a.allowed(b.host.ID()) {
						goto connected
					}
				}
				if time.Now().After(deadline) {
					t.Fatal("bootstrap timed out", d, logs.String())
				}
				time.Sleep(20 * time.Millisecond)
			}
		connected:
			var correct bool
			for _, c := range b.host.Network().ConnsToPeer(a.host.ID()) {
				if c.RemoteMultiaddr().String() == endpoint {
					correct = true
				}
			}
			if !correct || b.book.DHT != nil || a.book.DHT != nil {
				t.Fatal("unexpected transport or DHT", b.Snapshot())
			}
			if err := b.Close(); err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(filepath.Join(bc.Directory(protocol.TestNetwork), "peers.json"))
			if err != nil {
				t.Fatal(err)
			}
			var saved []struct {
				Info    peer.AddrInfo
				Success time.Time
			}
			if err := json.Unmarshal(data, &saved); err != nil {
				t.Fatal(err)
			}
			if len(saved) != 1 || saved[0].Info.ID.String() != id || saved[0].Success.IsZero() {
				t.Fatal(saved)
			}
			found := false
			for _, addr := range saved[0].Info.Addrs {
				found = found || addr.String() == endpoint
			}
			if !found {
				t.Fatal("seed address was not remembered", saved)
			}
		})
	}
}
