package service

import (
	"log/slog"

	"github.com/libp2p/go-libp2p/core/peer"
)

// levelTrace is below debug, for messages that appear very often.
const levelTrace = slog.LevelDebug - 4

// The caller holds mu. Only published phase changes are logged.
func (s *Service) setPhaseLocked(st State) {
	s.logPhase(s.phase, st)
	s.phase = st
}

// logPhase records a change of state.
func (s *Service) logPhase(previous, current State) {
	if previous != current && s.syncLogger != nil {
		s.syncLogger.Info("State changed", "previous", string(previous), "state", string(current))
	}
}

// disconnect records why a peer is removed. It does not close the connection.
func (s *Service) disconnect(id peer.ID, reason string) {
	if s.logger != nil {
		s.logger.Debug("Peer disconnected", "peer_id", id.String(), "reason", reason)
	}
}
