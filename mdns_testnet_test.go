//go:build testnet

package service

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"strings"
	"testing"
	"time"

	"galben.org/node/internal/block"
	"galben.org/node/internal/config"
	"galben.org/node/internal/genesis"
	"galben.org/node/internal/identity"
	"galben.org/node/internal/protocol"
)

// Use a real multicast-capable LAN interface when the platform provides one.
// In a sandbox with only loopback or blocked interface enumeration, the
// local-only restriction cannot be waived just to run this test.
func mdnsLAN(t *testing.T) string {
	t.Helper()
	ifaces, err := net.Interfaces()
	if err != nil {
		t.Skip("multicast interface enumeration unavailable:", err)
	}
	for _, iface := range ifaces {
		if iface.Flags&(net.FlagUp|net.FlagMulticast) != net.FlagUp|net.FlagMulticast || iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		addresses, err := iface.Addrs()
		if err != nil {
			t.Skip("multicast interface addresses unavailable:", err)
		}
		for _, addr := range addresses {
			prefix, err := netip.ParsePrefix(addr.String())
			if err == nil && prefix.Addr().Is4() && prefix.Addr().IsGlobalUnicast() {
				return prefix.Addr().String()
			}
		}
	}
	t.Skip("no usable LAN multicast IPv4 interface")
	return ""
}

func TestMDNSNetwork(t *testing.T) {
	ip := mdnsLAN(t)
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, must(identity.GenerateKey())))
	netConfig := protocol.NetworkConfig{Mode: protocol.TestNetwork, ChainID: block.ChainID{1}, GenesisBlockHash: g.Hash, Consensus: protocol.Consensus{BaseDifficulty: 2, DifficultyGrowthInterval: 105120}}
	raw := must(g.MarshalBinary())
	cfg := func() config.Config {
		l := must(net.Listen("tcp4", net.JoinHostPort(ip, "0")))
		port := l.Addr().(*net.TCPAddr).Port
		l.Close()
		return must(config.Load(map[string]string{
			"GALBEN_DATA_DIR": t.TempDir(), "GALBEN_MIN_FREE_DISK_GIB": "0", "GALBEN_DB_CACHE_MIB": "4",
			"GALBEN_P2P_PORT": fmt.Sprint(port), "GALBEN_P2P_LISTEN_ADDRESS": ip,
		}))
	}
	open := func(c config.Config, enabled bool) *Service {
		t.Helper()
		s, err := OpenWithDiscovery(context.Background(), c, netConfig, raw, nil, nil, nil, enabled)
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
	ac, bc := cfg(), cfg()
	for ac.P2P.Port == bc.P2P.Port {
		bc = cfg()
	}
	a := open(ac, false)
	b := open(bc, true)
	if a.mdns != nil || b.mdns == nil {
		t.Fatal("unexpected multicast lifecycle")
	}
	// B is listening and browsing, but disabled A must not announce or browse.
	time.Sleep(7 * time.Second)
	if len(a.host.Network().ConnsToPeer(b.host.ID())) != 0 || len(b.host.Network().ConnsToPeer(a.host.ID())) != 0 {
		t.Fatal("disabled node was discovered")
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	a = open(ac, true)
	deadline := time.Now().Add(35 * time.Second)
	for !a.allowed(b.host.ID()) || !b.allowed(a.host.ID()) {
		if time.Now().After(deadline) {
			t.Fatal("mDNS discovery timed out", a.Snapshot(), b.Snapshot())
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestMDNSUnavailableCleanup(t *testing.T) {
	// An explicit loopback listener is rejected before any data is opened.
	c := bootstrapConfig(t)
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, must(identity.GenerateKey())))
	netConfig := protocol.NetworkConfig{Mode: protocol.TestNetwork, ChainID: block.ChainID{1}, GenesisBlockHash: g.Hash, Consensus: protocol.Consensus{BaseDifficulty: 2, DifficultyGrowthInterval: 105120}}
	raw := must(g.MarshalBinary())
	if s, err := OpenWithDiscovery(context.Background(), c, netConfig, raw, nil, nil, nil, true); err == nil {
		s.Close()
		t.Fatal("isolated multicast started")
	}
	s := openSeedService(t, c, g, nil, nil)
	if s.mdns != nil {
		t.Fatal("mDNS enabled by default")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	// On an OS without interface access an explicit request fails rather
	// than falling back to LAN traffic or silently ignoring the option.
	if _, err := net.Interfaces(); err == nil {
		return
	}
	c = bootstrapConfig(t)
	c.P2P.LocalOnly = false
	c.P2P.ListenAddress = ""
	if s, err := OpenWithDiscovery(context.Background(), c, netConfig, raw, nil, nil, nil, true); err == nil {
		s.Close()
		t.Fatal("mDNS started without interface enumeration")
	} else if !strings.Contains(err.Error(), "P2P mDNS requires a usable multicast interface") {
		t.Fatal("unexpected startup failure", err)
	}
	reopened, err := OpenWithDiscovery(context.Background(), c, netConfig, raw, nil, nil, nil, false)
	if err != nil {
		t.Fatal("failed discovery did not release service resources", err)
	}
	if reopened.mdns != nil {
		t.Fatal("disabled mDNS after startup failure")
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}
