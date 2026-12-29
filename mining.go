package service

import (
	"errors"

	"galben.org/node/internal/ledger"
	"galben.org/node/internal/protocol"
)

// waitingHistory reports whether every failure in err is an unavailable
// historical body. A better branch also counts as a pending activation.
func waitingHistory(err error) bool {
	switch e := err.(type) {
	case *ledger.DependencyError:
		return errors.Is(e, ledger.ErrHistoryPending)
	case interface{ Unwrap() []error }:
		for _, cause := range e.Unwrap() {
			if !waitingHistory(cause) {
				return false
			}
		}
		return true
	case interface{ Unwrap() error }:
		return waitingHistory(e.Unwrap())
	}
	return false
}

// MiningReady requires a healthy, synchronized node with an accepted peer.
// Only an explicit isolated testnet genesis bootstrap may mine without peers.
func (s *Service) MiningReady(allowOffline bool) bool {
	s.mu.Lock()
	phase, peers := s.phase, len(s.peers)
	stopped := s.closed || s.ctx.Err() != nil
	s.mu.Unlock()
	if stopped || s.Ledger.HasPendingActivation() {
		return false
	}
	// An unverified frame without its history is no reason to stop mining.
	if err := s.MaintenanceError(); err != nil && !waitingHistory(err) {
		return false
	}
	if phase == Synced && peers != 0 {
		return true
	}
	return allowOffline && s.net.Mode == protocol.TestNetwork && s.cfg.LocalOnly &&
		(phase == Offline || phase == Discovering) && peers == 0 && len(s.host.Network().Conns()) == 0 &&
		s.Ledger.View().Height() == 0
}
