//go:build testnet

// Discovery of peers through the DHT.

package service

import (
	"fmt"
	"testing"
	"time"

	"galben.org/node/internal/block"
	"galben.org/node/internal/genesis"
	"galben.org/node/internal/identity"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

func TestDHTDiscovery(t *testing.T) {
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, must(identity.GenerateKey())))
	open := func(seeds ...string) *Service {
		c := bootstrapConfig(t)
		c.P2P.LocalOnly = false
		c.P2P.MaxPeersPerIP = 8
		c.P2P.MaxOutboundPeersPerIPv4Subnet = 8
		return openSeedService(t, c, g, nil, seeds)
	}
	seed := open()
	endpoint := fmt.Sprintf("/ip4/127.0.0.1/tcp/%d/p2p/%s", seed.cfg.Port, seed.host.ID())
	a, b := open(endpoint), open(endpoint)
	deadline := time.Now().Add(30 * time.Second)
	for !a.allowed(b.host.ID()) || !b.allowed(a.host.ID()) || a.book.DHT.RoutingTable().Size() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("DHT discovery timed out", seed.Snapshot(), a.Snapshot(), b.Snapshot())
		}
		time.Sleep(50 * time.Millisecond)
	}
	var outbound, inbound network.Conn
	for _, conn := range a.host.Network().ConnsToPeer(seed.host.ID()) {
		if conn.Stat().Direction == network.DirOutbound {
			outbound = conn
		}
	}
	for _, conn := range seed.host.Network().ConnsToPeer(a.host.ID()) {
		if conn.Stat().Direction == network.DirInbound {
			inbound = conn
		}
	}
	if outbound == nil || inbound == nil {
		t.Fatal("missing bootstrap connection")
	}
	for range 100 {
		info := peer.AddrInfo{ID: seed.host.ID()}
		for i := range 12 {
			info.Addrs = append(info.Addrs, ma.StringCast(fmt.Sprintf("/ip4/127.0.0.1/tcp/%d", i+1)))
		}
		prioritizeOutbound(&info, []network.Conn{inbound})
		if len(info.Addrs) != 12 {
			t.Fatal("inbound address added")
		}
		info.Addrs = append(info.Addrs, outbound.RemoteMultiaddr())
		prioritizeOutbound(&info, []network.Conn{outbound})
		if len(info.Addrs) != 13 || !info.Addrs[0].Equal(outbound.RemoteMultiaddr()) {
			t.Fatal("outbound address lost or duplicated")
		}
	}
}
