package service

import (
	"log/slog"

	"github.com/libp2p/go-libp2p/core/peer"
)

const levelTrace = slog.LevelDebug - 4

// The caller holds mu. Only published phase changes are logged.
func (s *Service) setPhaseLocked(st State) {
	s.logPhase(s.phase, st)
	s.phase = st
}

func (s *Service) logPhase(previous, current State) {
	if previous != current && s.syncLogger != nil {
		s.syncLogger.Info("State changed", "previous", string(previous), "state", string(current))
	}
}

func (s *Service) disconnect(id peer.ID, reason string) {
	if s.logger != nil {
		s.logger.Debug("Peer disconnected", "peer_id", id.String(), "reason", reason)
	}
}
