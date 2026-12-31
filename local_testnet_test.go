//go:build testnet

// Listeners and connections in local-only mode.

package service

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"galben.org/node/internal/block"
	"galben.org/node/internal/config"
	"galben.org/node/internal/genesis"
	"galben.org/node/internal/identity"
	"galben.org/node/internal/p2p/peers"
	"galben.org/node/internal/protocol"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

func localService(t *testing.T, g *block.Block, ip string) *Service {
	t.Helper()
	port := freePort(t)
	c := must(config.Load(map[string]string{"GALBEN_DATA_DIR": t.TempDir(), "GALBEN_MIN_FREE_DISK_GIB": "0", "GALBEN_DB_CACHE_MIB": "4", "GALBEN_P2P_PORT": fmt.Sprint(port), "GALBEN_P2P_LOCAL_ONLY": "true", "GALBEN_P2P_LISTEN_ADDRESS": ip}))
	netConfig := protocol.NetworkConfig{Mode: protocol.TestNetwork, ChainID: block.ChainID{1}, GenesisBlockHash: g.Hash, Consensus: protocol.Consensus{BaseDifficulty: 2, DifficultyGrowthInterval: 105120}}
	s, err := OpenWithDiscovery(context.Background(), c, netConfig, must(g.MarshalBinary()), nil, nil, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	if s.book.DHT != nil {
		t.Fatal("DHT enabled in local-only mode")
	}
	return s
}

func TestLocalListenersAndConnections(t *testing.T) {
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, must(identity.GenerateKey())))
	for _, ip := range []string{"127.0.0.1", "::1", ""} {
		t.Run(ip, func(t *testing.T) {
			if ip == "::1" {
				l, err := net.Listen("tcp6", "[::1]:0")
				if err != nil {
					t.Skip("IPv6 unavailable", err)
				}
				l.Close()
				u, err := net.ListenPacket("udp6", "[::1]:0")
				if err != nil {
					t.Skip("IPv6 UDP unavailable", err)
				}
				u.Close()
			}
			a, b := localService(t, g, ip), localService(t, g, ip)
			for _, s := range []*Service{a, b} {
				addrs := s.host.Network().ListenAddresses()
				if len(addrs) < 2 || ip != "" && len(addrs) != 2 {
					t.Fatal(addrs)
				}
				seen := map[string]bool{}
				for _, addr := range addrs {
					seen[addr.String()] = true
					if !peers.LoopbackAddress(addr) {
						t.Fatal(addr)
					}
				}
				for _, family := range []string{"/ip4/127.0.0.1", "/ip6/::1"} {
					if ip != "" && family != "/ip4/"+ip && family != "/ip6/"+ip {
						continue
					}
					tcp := seen[family+fmt.Sprintf("/tcp/%d", s.cfg.Port)]
					quic := seen[family+fmt.Sprintf("/udp/%d/quic-v1", s.cfg.Port)]
					if (ip != "" || family == "/ip4/127.0.0.1") && (!tcp || !quic) {
						t.Fatal("missing listener", family, addrs)
					}
				}
				waitFor(t, "advertised loopback", func() bool {
					addrs := s.host.Addrs()
					if len(addrs) == 0 {
						return false
					}
					for _, addr := range addrs {
						if !peers.LoopbackAddress(addr) {
							t.Fatal(addr)
						}
					}
					return true
				})
			}
			targetIP := ip
			if targetIP == "" {
				targetIP = "127.0.0.1"
			}
			for _, suffix := range []string{"/tcp/%d", "/udp/%d/quic-v1"} {
				prefix := "/ip4/"
				if targetIP == "::1" {
					prefix = "/ip6/"
				}
				addr := must(ma.NewMultiaddr(prefix + targetIP + fmt.Sprintf(suffix, b.cfg.Port)))
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				err := a.host.Connect(ctx, peer.AddrInfo{ID: b.host.ID(), Addrs: []ma.Multiaddr{addr}})
				cancel()
				if err != nil {
					t.Fatal(addr, err)
				}
				waitFor(t, "compatible connected peers", func() bool { return a.allowed(b.host.ID()) && b.allowed(a.host.ID()) })
				found := false
				for _, c := range a.host.Network().ConnsToPeer(b.host.ID()) {
					if c.RemoteMultiaddr().Equal(addr) {
						found = true
					}
				}
				if !found {
					t.Fatal("wrong transport", addr, a.host.Network().ConnsToPeer(b.host.ID()))
				}
				if err = a.host.Network().ClosePeer(b.host.ID()); err != nil {
					t.Fatal(err)
				}
				waitFor(t, "disconnected peers", func() bool { return !a.allowed(b.host.ID()) && !b.allowed(a.host.ID()) })
				a.host.Peerstore().ClearAddrs(b.host.ID())
			}
		})
	}
}
