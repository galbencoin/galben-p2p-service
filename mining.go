package service

import "galben.org/node/internal/protocol"

// MiningReady requires a healthy, synchronized node with an accepted peer.
// Only an explicit isolated testnet genesis bootstrap may mine without peers.
func (s *Service) MiningReady(allowOffline bool) bool {
	s.mu.Lock()
	phase, peers := s.phase, len(s.peers)
	stopped := s.closed || s.ctx.Err() != nil
	s.mu.Unlock()
	if stopped || s.Ledger.HasPendingActivation() || s.MaintenanceError() != nil {
		return false
	}
	if phase == Synced && peers != 0 {
		return true
	}
	return allowOffline && s.net.Mode == protocol.TestNetwork && s.cfg.LocalOnly &&
		(phase == Offline || phase == Discovering) && peers == 0 && len(s.host.Network().Conns()) == 0 &&
		s.Ledger.View().Height() == 0
}
