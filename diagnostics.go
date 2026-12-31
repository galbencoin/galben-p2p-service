package service

import (
	"math"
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

// tipMargin is the distance to the announced height of a node that has the whole
// chain and only waits for the next blocks.
const tipMargin = 2

// synchronized reports whether the node has the current chain, as far as its
// peers know. The state alone cannot tell, because the synchronizing ones also
// cover a new block that waits for its activation time. An unproven tip does not
// count after its time in MiningReady. The caller holds mu, and must have checked
// that an accepted peer is connected.
func (s *Service) synchronized(active p2p.Hash, height uint64, now time.Time) bool {
	switch s.phase {
	case Synced:
		return true
	case SyncingHeaders, SyncingBlocks:
		ahead := false
		for _, r := range s.peers {
			ahead = ahead || r.status.Height > height+tipMargin
		}
		if !ahead {
			return true
		}
	}
	return s.ignoresClaims(active, now)
}

// SyncEstimate summarizes the synchronization for a person. The missing values
// are unknown. Percent is 100 only while the node is synchronized.
type SyncEstimate struct {
	Percent, BlocksPerSecond *float64
	RemainingSeconds         *uint64
}

// estimate calculates the summary of a state and its progress. The target is
// the highest announced one, which no local check supports yet. A synchronized
// node has nothing left to measure. The caller holds mu.
func (s *Service) estimate(state State, synchronized bool, p Progress, now time.Time) SyncEstimate {
	var e SyncEstimate
	if synchronized {
		complete := 100.0
		e.Percent = &complete
		return e
	}
	if state != SyncingHeaders && state != SyncingBlocks {
		return e
	}
	height, target := p.height(), p.TargetHeight
	if target == 0 {
		for _, r := range s.peers {
			target = max(target, r.status.Height)
		}
	}
	if target != 0 {
		partial := min(percent(height, target), 99.99)
		e.Percent = &partial
	}
	if speed, ok := s.meter.speed(now); ok {
		rounded := math.Round(speed*100) / 100
		e.BlocksPerSecond = &rounded
		if left, ok := remaining(height, target, speed); ok {
			seconds := uint64(left / time.Second)
			e.RemainingSeconds = &seconds
		}
	}
	return e
}

// Snapshot is a diagnostic view of the service.
type Snapshot struct {
	PeerID           string
	ListenAddresses  []string
	ChainID          [32]byte
	Genesis          p2p.Hash
	Chain            ledger.ChainSnapshot
	State            State
	Synchronized     bool
	Progress         Progress
	Estimate         SyncEstimate
	PruneGiB         uint64
	Earliest         uint64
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
		PruneGiB: s.pruneGiB, Earliest: s.Ledger.Earliest(),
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
	view := s.Ledger.View()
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
	if accepted != 0 {
		now := time.Now()
		d.Synchronized = s.synchronized(view.Tip(), view.Height(), now)
		d.Estimate = s.estimate(d.State, d.Synchronized, d.Progress, now)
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
