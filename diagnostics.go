package service

import (
	"sort"
	"time"

	"galben.org/node/internal/ledger"
	"galben.org/node/internal/p2p"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
)

// ConnectionInfo describes one transport connection.
type ConnectionInfo struct {
	Direction     string
	RemoteAddress string
}

// PeerInfo describes a connected peer. Compatible means that it completed the
// status exchange.
type PeerInfo struct {
	ID                string
	Connections       []ConnectionInfo
	Inbound, Outbound int
	Compatible        bool
	AnnouncedHeight   uint64
	AnnouncedTip      p2p.Hash
	Latency           time.Duration
	LatencyMeasured   bool
}

// Snapshot is a diagnostic view of the service.
type Snapshot struct {
	PeerID           string
	ListenAddresses  []string
	ChainID          [32]byte
	Genesis          p2p.Hash
	Chain            ledger.ChainSnapshot
	State            State
	Progress         Progress
	Peers            []PeerInfo
	MaintenanceError error
}

// Snapshot samples the transport, accepted status table and published chain.
// Independent network and ledger subsystems can change between samples.
func (s *Service) Snapshot() Snapshot {
	d := Snapshot{
		PeerID: s.host.ID().String(), ChainID: s.net.ChainID,
		Genesis:         s.net.GenesisBlockHash,
		ListenAddresses: []string{}, Peers: []PeerInfo{},
	}
	// Do not acquire transport locks while holding the service mutex: its
	// connection notifications also acquire that mutex.
	for _, a := range s.host.Network().ListenAddresses() {
		d.ListenAddresses = append(d.ListenAddresses, a.String())
	}
	sort.Strings(d.ListenAddresses)
	connected := make(map[peer.ID]*PeerInfo)
	for _, c := range s.host.Network().Conns() {
		if c.IsClosed() {
			continue
		}
		id := c.RemotePeer()
		p := connected[id]
		if p == nil {
			p = &PeerInfo{ID: id.String()}
			connected[id] = p
		}
		direction := c.Stat().Direction
		switch direction {
		case network.DirInbound:
			p.Inbound++
		case network.DirOutbound:
			p.Outbound++
		}
		p.Connections = append(p.Connections, ConnectionInfo{Direction: direction.String(), RemoteAddress: c.RemoteMultiaddr().String()})
	}
	s.mu.Lock()
	d.State, d.Progress = s.phase, s.progress.copy()
	accepted := 0
	if !s.closed {
		for id, p := range connected {
			if r, ok := s.peers[id]; ok {
				p.Compatible = true
				p.AnnouncedHeight, p.AnnouncedTip = r.status.Height, r.status.Tip
				p.Latency, p.LatencyMeasured = r.latency, r.latencyMeasured
				accepted++
			}
			d.Peers = append(d.Peers, *p)
		}
	} else {
		d.ListenAddresses = []string{}
	}
	s.mu.Unlock()
	for i := range d.Peers {
		conns := d.Peers[i].Connections
		sort.Slice(conns, func(i, j int) bool {
			if conns[i].Direction != conns[j].Direction {
				return conns[i].Direction < conns[j].Direction
			}
			return conns[i].RemoteAddress < conns[j].RemoteAddress
		})
	}
	sort.Slice(d.Peers, func(i, j int) bool { return d.Peers[i].ID < d.Peers[j].ID })
	d.Chain = s.Ledger.ChainSnapshot()
	if accepted == 0 {
		// A disconnect may be sampled before its notification updates phase.
		// Do not report a synchronized session without an accepted peer.
		if d.State != Stopping && d.State != Discovering {
			d.State = Offline
		}
		d.Progress = Progress{LocalHeight: d.Chain.Height, ValidatedHeight: d.Chain.Height}
	}
	d.MaintenanceError = s.MaintenanceError()
	return d
}
