package service

import (
	"encoding/hex"
	"errors"
	"io/fs"
	"log/slog"
	"math"
	"time"

	"galben.org/node/internal/ledger"
	"galben.org/node/internal/p2p"
	"galben.org/node/internal/p2p/transport"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
)

// levelTrace is below debug, for messages that appear very often.
const levelTrace = slog.LevelDebug - 4

// discard receives the messages of a service without a logger.
var discard = slog.New(slog.DiscardHandler)

// log returns the logger of the service. It is never nil.
func (s *Service) log() *slog.Logger {
	if s.logger == nil {
		return discard
	}
	return s.logger
}

// syncLog returns the logger of the synchronization. It is never nil.
func (s *Service) syncLog() *slog.Logger {
	if s.syncLogger == nil {
		return discard
	}
	return s.syncLogger
}

// hashValue formats a hash only if its message is written.
type hashValue p2p.Hash

// LogValue returns the hash in hexadecimal.
func (h hashValue) LogValue() slog.Value { return slog.StringValue(hex.EncodeToString(h[:])) }

// percent rounds down to two decimals, so that only a finished operation shows
// 100.
func percent(done, total uint64) float64 {
	if done >= total {
		return 100
	}
	return math.Floor(float64(done)/float64(total)*10000) / 100
}

// cause returns a stable category of an error that is safe to log.
func cause(err error) string {
	var file *fs.PathError
	switch {
	case errors.Is(err, ErrNoSource):
		return "no_source"
	case errors.Is(err, ErrBodyUnavailable):
		return "body_unavailable"
	case errors.As(err, &file):
		return "local_file"
	}
	if name := ledger.Cause(err); name != "other" {
		return name
	}
	return transport.Cause(err)
}

// logRelay records the publication of a transaction. The log must not link this
// node with its own transactions, so it only identifies those of the peers.
func (s *Service) logRelay(id p2p.ID, local bool, err error) {
	args := []any{"local", local, "cause", cause(err)}
	if !local {
		args = append(args, "tx_id", hex.EncodeToString(id[:]))
	}
	if err != nil {
		s.log().Debug("[p2p-service] Transaction relay deferred", args...)
	} else {
		s.log().Debug("[p2p-service] Transaction published", args...)
	}
}

// codeName returns the stable name of an error code sent to a peer.
func codeName(c byte) string {
	switch c {
	case p2p.ErrorInvalidRequest:
		return "invalid_request"
	case p2p.ErrorNotFound:
		return "not_found"
	case p2p.ErrorLimitExceeded:
		return "limit_exceeded"
	case p2p.ErrorIncompatibleNetwork:
		return "incompatible_network"
	case p2p.ErrorUnsupportedMessage:
		return "unsupported_message"
	case p2p.ErrorTemporarilyUnavailable:
		return "temporarily_unavailable"
	}
	return "unknown"
}

// The caller holds mu. Only published phase changes are logged.
func (s *Service) setPhaseLocked(st State) {
	s.logPhase(s.phase, st)
	s.phase = st
}

// logPhase records a change of state.
func (s *Service) logPhase(previous, current State) {
	if previous != current && s.syncLogger != nil {
		s.syncLogger.Info("[p2p-service] State changed", "previous", string(previous), "state", string(current))
	}
	if current != SyncingHeaders && current != SyncingBlocks {
		s.finishSync(current)
	}
}

// disconnect records why a peer is removed. It does not close the connection.
func (s *Service) disconnect(id peer.ID, reason string) {
	if s.logger != nil {
		s.logger.Debug("[p2p-service] Peer disconnected", "peer_id", id.String(), "reason", reason)
	}
}

// syncInterval separates two messages about the synchronization progress. The
// end of a synchronization is always reported from syncBlocks on.
const (
	syncInterval = 10 * time.Second
	syncBlocks   = 10
)

// syncMeter measures the synchronization across rounds, because a peer can
// announce another tip before its branch is complete. The service protects it
// with mu.
type syncMeter struct {
	start, last time.Time
	from, to    uint64
}

// measureSync reports the progress of the current target if the interval has
// passed. Heights come from local validation, but the target is a peer claim.
// The caller holds mu.
func (s *Service) measureSync(p Progress, now time.Time) {
	height := p.ValidatedHeight
	if height == 0 {
		height = p.LocalHeight
	}
	m := &s.meter
	// A branch that starts below the active tip begins another measurement.
	if m.start.IsZero() || height < m.from {
		*m = syncMeter{start: now, last: now, from: height}
	}
	m.to = max(m.to, height)
	// Following new blocks one by one leaves nothing to report.
	if now.Sub(m.last) < syncInterval || p.TargetHeight <= height {
		return
	}
	m.last = now
	elapsed, blocks := now.Sub(m.start), height-m.from
	speed := float64(blocks) / elapsed.Seconds()
	args := []any{"validated_height", height, "linked_height", max(p.LinkedHeight, height), "target_height", p.TargetHeight, "percent", percent(height, p.TargetHeight),
		"blocks", blocks, "blocks_per_second", math.Round(speed*100) / 100, "elapsed", elapsed.Round(time.Second)}
	if blocks != 0 {
		// The product of a huge claim and a low speed must not overflow.
		if left := float64(p.TargetHeight-height) / speed; left < float64(math.MaxInt64/time.Second) {
			args = append(args, "remaining", time.Duration(left)*time.Second)
		}
	}
	s.syncLog().Info("[p2p-service] Synchronization progress", args...)
}

// finishSync ends the measurement. A short synchronization is only a debug
// message, since it happens with ordinary announcements. The caller holds mu.
func (s *Service) finishSync(current State) {
	m := s.meter
	s.meter = syncMeter{}
	if current != Synced || m.to <= m.from {
		return
	}
	elapsed, blocks := time.Since(m.start), m.to-m.from
	level := slog.LevelDebug
	if elapsed >= syncInterval || blocks >= syncBlocks {
		level = slog.LevelInfo
	}
	s.syncLog().Log(s.ctx, level, "[p2p-service] Synchronization completed", "height", m.to, "blocks", blocks, "duration", elapsed.Round(time.Millisecond),
		"blocks_per_second", math.Round(float64(blocks)/elapsed.Seconds()*100)/100)
}

// logSummary records the general state of the node. The loop calls it once per
// minute.
func (s *Service) logSummary() {
	var inbound, outbound int
	for _, c := range s.host.Network().Conns() {
		if c.Stat().Direction == network.DirOutbound {
			outbound++
		} else {
			inbound++
		}
	}
	chain := s.Ledger.ChainSnapshot()
	used, _ := s.host.Memory.Stats()
	s.mu.Lock()
	phase, accepted, target := s.phase, len(s.peers), max(chain.Height, s.progress.TargetHeight)
	s.mu.Unlock()
	args := []any{"state", string(phase), "height", chain.Height}
	if accepted != 0 {
		// Without peers there is no target to compare with.
		args = append(args, "target_height", target, "percent", percent(chain.Height, target))
	}
	s.log().Info("[p2p-service] Node status", append(args, "accepted_peers", accepted, "inbound", inbound, "outbound", outbound, "max_outbound", s.cfg.MaxOutbound,
		"mempool_transactions", chain.Mempool.Transactions, "mempool_bytes", chain.Mempool.UsedBytes, "p2p_memory_bytes", used, "p2p_memory_limit_mib", s.cfg.MemoryMiB)...)
}
