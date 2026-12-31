package service

import (
	"errors"
	"io/fs"
	"time"

	"galben.org/node/internal/ledger"
	"galben.org/node/internal/p2p"
	"galben.org/node/internal/protocol"
	"galben.org/node/internal/storage/disk"
)

// Unproven tips can pause mining for claimGrace in each claimWindow. This
// covers the four default attempts to download a stalled block.
const (
	claimGrace  = 2 * time.Minute
	claimWindow = time.Hour
)

// The limit covers the whole node. A peer can announce another tip or return
// with a new identity, and valid blocks of a low branch cost very little work.
// Only blocks that extend the active chain count as progress.
type claimBudget struct {
	held     time.Duration
	reset    time.Time
	tip      p2p.Hash
	extended time.Time
}

// recordProgress notes that following a remote tip advanced the active chain.
func (s *Service) recordProgress(tip p2p.Hash, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.claims.tip, s.claims.extended = tip, now
}

// compareClaims classifies the announced tips. agreed means that a peer
// announces a chain validated here, and unproven that another announces an
// unknown one. blocked covers a better branch, a local failure or a remote
// tip that is still extending the active chain. The caller holds mu.
func (s *Service) compareClaims(active p2p.Hash, now time.Time) (agreed, unproven, blocked bool) {
	for _, r := range s.peers {
		id := r.status.Tip
		t, checked := s.tips[id]
		switch {
		case id == active || checked && t.State == NotBetter && t.Err == nil:
			agreed = true
		case checked && (t.State != Announced || localFailure(t.Err)) || id == s.claims.tip && now.Sub(s.claims.extended) < claimGrace:
			blocked = true
		default:
			unproven = true
		}
	}
	return agreed, unproven, blocked
}

// ignoresClaims reports whether only unproven tips keep the node from being
// synchronized, and they have used up their time. The caller holds mu.
func (s *Service) ignoresClaims(active p2p.Hash, now time.Time) bool {
	if s.phase == Synced || s.claims.held < claimGrace {
		return false
	}
	agreed, unproven, blocked := s.compareClaims(active, now)
	return agreed && unproven && !blocked
}

// countClaims runs once per second. A claim that never ends does not renew
// the budget at the end of the window.
func (s *Service) countClaims(active p2p.Hash, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, unproven, blocked := s.compareClaims(active, now)
	if !unproven {
		if !now.Before(s.claims.reset) {
			s.claims.held = 0
		}
		return
	}
	if blocked {
		return
	}
	if s.claims.held == 0 {
		s.claims.reset = now.Add(claimWindow)
	}
	s.claims.held += time.Second
	if s.claims.held == claimGrace {
		s.syncLog().Info("[p2p-service] Unproven tip announcements no longer pause mining", "until", s.claims.reset.UTC())
	}
}

// Storage errors say nothing about the remote tip.
func localFailure(err error) bool {
	var file *fs.PathError
	return errors.Is(err, disk.ErrClosed) || errors.Is(err, disk.ErrUncertain) || errors.As(err, &file)
}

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
// Unproven remote tips stop counting after claimGrace, provided that another
// peer still announces a chain validated here.
// Only an explicit isolated testnet genesis bootstrap may mine without peers.
func (s *Service) MiningReady(allowOffline bool) bool {
	active := s.Ledger.View().Tip()
	s.mu.Lock()
	phase, peers, syncErr := s.phase, len(s.peers), s.progress.Err
	stopped := s.closed || s.ctx.Err() != nil
	ignored := s.ignoresClaims(active, time.Now())
	s.mu.Unlock()
	if stopped || s.Ledger.HasPendingActivation() {
		return false
	}
	// An unverified frame without its history is no reason to stop mining.
	err := s.healthError()
	if !ignored {
		err = errors.Join(err, syncErr)
	}
	if err != nil && !waitingHistory(err) {
		return false
	}
	if ignored || phase == Synced && peers != 0 {
		return true
	}
	return allowOffline && s.net.Mode == protocol.TestNetwork && s.cfg.LocalOnly &&
		(phase == Offline || phase == Discovering) && peers == 0 && len(s.host.Network().Conns()) == 0 &&
		s.Ledger.View().Height() == 0
}
