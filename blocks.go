package service

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"galben.org/node/internal/block"
	"galben.org/node/internal/config"
	"galben.org/node/internal/identity"
	"galben.org/node/internal/ledger"
	"galben.org/node/internal/p2p"
	"galben.org/node/internal/p2p/compact"
	"galben.org/node/internal/p2p/gossip"
	"galben.org/node/internal/p2p/transport"
	"galben.org/node/internal/protocol"
	"galben.org/node/internal/storage/disk"
	"galben.org/node/internal/transaction"
	"galben.org/node/internal/validation"
	"github.com/libp2p/go-libp2p/core/peer"
)

// Errors about the availability of a block.
var ErrNoSource = errors.New("no connected block source")
var ErrBodyUnavailable = errors.New("requested body unavailable at peer")

// frame is a downloaded block and the memory permit that covers it.
type frame struct {
	raw     []byte
	decoded *disk.Frame
	source  peer.ID
	release func()
}

// blame penalizes the peer behind an invalid block. A body that does not match
// its header says nothing about the peer that supplied the chain, and a local
// body has no source.
func (s *Service) blame(chain, source peer.ID, err error) {
	var invalid *ledger.InvalidBlockError
	if !errors.As(err, &invalid) {
		return
	}
	if !invalid.Committed {
		chain = source
	}
	s.log().Warn("[p2p-service] Invalid block received", "peer_id", chain.String(), "block_id", hashValue(invalid.ID), "cause", cause(invalid.Err))
	if chain != "" {
		s.host.Fault(chain, 50)
	}
}

// sources returns the peers to ask for a block, starting with first.
func (s *Service) sources(first peer.ID) []peer.ID {
	var ids []peer.ID
	if first != "" {
		ids = append(ids, first)
	}
	for _, r := range s.ranked() {
		if r.id != first {
			ids = append(ids, r.id)
		}
	}
	return s.outbound.blockSources(ids, 0)
}

// historyTurn remembers which source was asked last for a missing body.
type historyTurn struct {
	last peer.ID
	at   time.Time
}

// clearHistory forgets the rotation of a body that has already been obtained.
func (s *Service) clearHistory(id p2p.Hash) {
	s.mu.Lock()
	delete(s.history, id)
	s.mu.Unlock()
}

// Earliest describes a contiguous suffix. Peers outside it can still
// supply isolated bodies, so keep them in the same rotation.
func historySources(list []remote, height uint64, known bool, turn historyTurn) []peer.ID {
	var fresh, preferred, fallback []peer.ID
	for _, r := range list {
		if !known || r.status.Earliest <= height && height <= r.status.Height {
			if !turn.at.IsZero() && r.changed.After(turn.at) && r.id != turn.last {
				fresh = append(fresh, r.id)
			} else {
				preferred = append(preferred, r.id)
			}
		} else {
			fallback = append(fallback, r.id)
		}
	}
	ids := append(preferred, fallback...)
	for i, id := range ids {
		if id == turn.last {
			ids = append(ids[i+1:], ids[:i+1]...)
			break
		}
	}
	return append(fresh, ids...)
}

// Reserve the round before releasing the lock so concurrent requests for
// the same dependency also advance. Abandoned dependencies expire.
func (s *Service) historyRound(id p2p.Hash, height uint64, known bool) []peer.ID {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.ctx.Err() != nil || len(s.peers) == 0 {
		return nil
	}
	now := time.Now()
	list := s.rankedLocked(true)
	if s.history == nil {
		s.history = make(map[p2p.Hash]historyTurn)
	}
	turn := s.history[id]
	if now.Sub(turn.at) >= tipLifetime {
		turn = historyTurn{}
	}
	ids := historySources(list, height, known, turn)
	ids = ids[:min(len(ids), s.cfg.MaxRequestRetries+1)]
	// Limit the table. Remove the expired entries first, and then the oldest
	// one.
	const maxHistoryTurns = 4096
	if _, exists := s.history[id]; !exists && len(s.history) >= maxHistoryTurns {
		var oldest p2p.Hash
		var first time.Time
		for hash, t := range s.history {
			if now.Sub(t.at) >= tipLifetime {
				delete(s.history, hash)
			} else if first.IsZero() || t.at.Before(first) {
				oldest, first = hash, t.at
			}
		}
		if len(s.history) >= maxHistoryTurns {
			delete(s.history, oldest)
		}
	}
	s.history[id] = historyTurn{ids[len(ids)-1], now}
	return ids
}

// blockRequester sends one request to a peer. Tests replace it.
type blockRequester func(context.Context, peer.ID, byte, []byte) ([]byte, func(), error)

// The ledger holds the permit until validation or reinsertion finishes.
func (s *Service) fetch(id p2p.Hash, height uint64, known bool) ([]byte, func(), error) {
	return s.fetchHistory(id, height, known, s.blockRequest)
}

// fetchHistory tries each source of the round once.
func (s *Service) fetchHistory(id p2p.Hash, height uint64, known bool, request blockRequester) ([]byte, func(), error) {
	// Preserve round rotation before applying the temporary source preference.
	ids := s.outbound.blockSources(s.historyRound(id, height, known), 0)
	var failure error
	for i := range ids {
		f, err := s.downloadFrom(s.ctx, id, ids[i:], request)
		if err == nil {
			s.clearHistory(id)
			s.syncLog().Debug("[p2p-service] Missing block body downloaded", "height", height, "block_id", hashValue(id), "peer_id", f.source.String(), "attempts", i+1)
			return f.raw, f.release, nil
		}
		// The lack of local memory is not the fault of the source.
		if errors.Is(err, p2p.ErrBusy) {
			return nil, nil, &fetchError{err, ids[:i+1]}
		}
		if s.ctx.Err() != nil {
			s.clearHistory(id)
			return nil, nil, &fetchError{s.ctx.Err(), ids[:i+1]}
		}
		if errors.Is(err, transport.RemoteError(p2p.ErrorNotFound)) {
			err = errors.Join(ErrBodyUnavailable, err)
		}
		failure = errors.Join(failure, err)
	}
	if len(ids) == 0 {
		failure = ErrNoSource
		if s.ctx.Err() != nil {
			s.clearHistory(id)
			failure = s.ctx.Err()
		}
	}
	s.syncLog().Debug("[p2p-service] Missing block body unavailable", "height", height, "block_id", hashValue(id), "attempts", len(ids), "cause", cause(failure))
	return nil, nil, &fetchError{failure, ids}
}

// fetchError adds the peers that were asked to an error.
type fetchError struct {
	error
	sources []peer.ID
}

// Unwrap gives access to the original error.
func (e *fetchError) Unwrap() error { return e.error }

// sourceKey is the context key of a sourceLog.
type sourceKey struct{}

// sourceLog collects the peers used by a synchronization.
type sourceLog struct {
	mu   sync.Mutex
	seen map[peer.ID]bool
	ids  []peer.ID
}

// add registers a peer once.
func (l *sourceLog) add(id peer.ID) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.seen[id] {
		l.seen[id] = true
		l.ids = append(l.ids, id)
	}
}

// blockRequest sends a request after waiting for the limits of its type.
func (s *Service) blockRequest(ctx context.Context, id peer.ID, k byte, b []byte) ([]byte, func(), error) {
	switch k {
	case p2p.MessageGetHeaders:
		if err := s.outbound.waitHeaders(ctx, id); err != nil {
			return nil, nil, err
		}
	case p2p.MessageGetBlockTxs, p2p.MessageGetCompactBlock:
		var global chan struct{}
		if k == p2p.MessageGetBlockTxs {
			global = s.pageDownloads
		}
		_, release, err := s.outbound.reserve(ctx, []peer.ID{id}, k, global)
		if err != nil {
			return nil, nil, err
		}
		defer release()
	}
	if log, ok := ctx.Value(sourceKey{}).(*sourceLog); ok {
		log.add(id)
	}
	return s.host.Request(ctx, id, k, b)
}

// full downloads a complete block, with a limited number of retries.
func (s *Service) full(ctx context.Context, id p2p.Hash, ids []peer.ID) (frame, error) {
	if ctx.Err() != nil {
		return frame{}, ctx.Err()
	}
	if len(ids) == 0 {
		return frame{}, ErrNoSource
	}
	ids = slices.Clone(ids)
	var last error
	for i := 0; i <= s.cfg.MaxRequestRetries && ctx.Err() == nil; i++ {
		f, err := s.downloadFrom(ctx, id, ids[i%len(ids):], s.blockRequest)
		if err == nil {
			return f, nil
		}
		if errors.Is(err, p2p.ErrBusy) {
			return frame{}, err
		}
		last = err
	}
	if ctx.Err() != nil {
		return frame{}, ctx.Err()
	}
	return frame{}, last
}

// downloadFrom downloads a block from the first available source and decodes
// it. The returned frame holds the memory permit.
func (s *Service) downloadFrom(ctx context.Context, id p2p.Hash, ids []peer.ID, request blockRequester) (frame, error) {
	src, release, err := s.outbound.reserve(ctx, ids, p2p.MessageGetBlock, s.downloads)
	if err != nil {
		return frame{}, err
	}
	// Move the selected source into the attempted prefix of this private
	// round so an alternate is not retried before the skipped source.
	if src != ids[0] {
		i := slices.Index(ids, src)
		ids[0], ids[i] = ids[i], ids[0]
	}
	defer release()
	raw, free, err := request(ctx, src, p2p.MessageGetBlock, id[:])
	if errors.Is(err, transport.ErrBlockProgress) && ctx.Err() == nil {
		s.outbound.slowBlock(src)
		s.log().Debug("[p2p-service] Slow block source; other sources preferred", "peer_id", src.String(), "block_id", hashValue(id))
	}
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	if err != nil {
		if free != nil {
			free()
		}
		return frame{}, err
	}
	rules := block.RulesFor(s.net)
	var header block.Header
	// Check the header before reserving memory for the decoded block.
	if len(raw) < block.FixedSize || len(raw) > block.MaxBlockSize || header.UnmarshalBinary(raw[block.HashSize:block.HashSize+block.HeaderSize]) != nil || !header.ValidCount(rules) {
		free()
		s.host.Fault(src, 50)
		return frame{}, p2p.ErrInvalid
	}
	extra := s.host.Memory.Acquire(config.BlockDecodeBytes(len(raw), int(header.TransactionCount)))
	if extra == nil {
		free()
		return frame{}, p2p.ErrBusy
	}
	releaseFrame := func() {
		extra()
		free()
	}
	decoded, err := disk.DecodeFrameWithRules(raw, rules)
	if ctx.Err() != nil {
		releaseFrame()
		return frame{}, ctx.Err()
	}
	if err == nil && decoded.Hash() == id && decoded.CheckHash() == nil && (decoded.Header().Height == 0) == (id == s.net.GenesisBlockHash) {
		return frame{raw: raw, decoded: decoded, source: src, release: releaseFrame}, nil
	}
	releaseFrame()
	s.host.Fault(src, 50)
	return frame{}, p2p.ErrInvalid
}

// precheck checks the proof of work and the signature of an announced header.
func (s *Service) precheck(b *block.Block) bool {
	h := &b.Header
	return (h.Height != 1 || h.PreviousBlockHash == s.net.GenesisBlockHash) && b.CheckPreliminaryPoW(s.net.Consensus) == nil && identity.Verify(h.PublicKey, append(s.net.ChainID[:], b.Hash[:]...), identity.BlockContext, b.Signature) == nil
}

// fill requests the missing transactions of a compact block.
func (s *Service) fill(ctx context.Context, c *compact.Candidate, list []compact.Entry, ids []peer.ID) bool {
	return fillPages(ctx, c, list, ids, s.blockRequest, s.host.Fault)
}

// Four MiB per page in five seconds with 20% headroom. Share the
// limit across concurrent reconstructions and start the RPC after admission.
// pageConcurrency returns how many transaction pages can be requested at the
// same time with the configured download rate.
func pageConcurrency(mib int) int {
	if mib == 0 {
		return 8
	}
	return min(8, mib)
}

// fillPages requests the missing transactions in pages, with up to three
// attempts per page. It returns true if no part is missing at the end.
func fillPages(ctx context.Context, c *compact.Candidate, list []compact.Entry, ids []peer.ID, request func(context.Context, peer.ID, byte, []byte) ([]byte, func(), error), fault func(peer.ID, int)) bool {
	if len(ids) == 0 {
		return false
	}
	for i, entry := range list {
		if int(entry.Index) >= len(c.Parts) || i > 0 && list[i-1].Index >= entry.Index {
			return false
		}
	}
	ids = ids[:min(4, len(ids))]
	var wg sync.WaitGroup
	slots := make(chan struct{}, 8)
	page := 0
	for len(list) > 0 {
		batch := list[:min(len(list), p2p.MaxRequestedTransactions)]
		list = list[len(batch):]
		start := page
		page++
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			wg.Wait()
			return false
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-slots }()
			asked := false
			for i := 0; i < 3 && len(batch) > 0 && ctx.Err() == nil; i++ {
				next := (start + i) % len(ids)
				// Only the first source is known to have the block.
				if i == 2 && !asked {
					next = 0
				}
				asked = asked || next == 0
				id := ids[next]
				raw, free, e := request(ctx, id, p2p.MessageGetBlockTxs, compact.Request(c.Block.Hash, batch))
				if e != nil {
					continue
				}
				data, e := compact.ParseResponse(raw, c.Block.Hash, batch)
				if e != nil {
					free()
					fault(id, 30)
					continue
				}
				var left []compact.Entry
				for _, entry := range batch {
					if b, ok := data[entry.Index]; ok {
						c.Parts[entry.Index] = bytes.Clone(b)
					} else {
						left = append(left, entry)
					}
				}
				free()
				batch = left
			}
		}()
	}
	wg.Wait()
	for _, e := range c.Missing {
		if int(e.Index) >= len(c.Parts) || c.Parts[e.Index] == nil {
			return false
		}
	}
	return true
}

// reconstruct completes a compact block with the mempool and the peers.
func (s *Service) reconstruct(ctx context.Context, c *compact.Candidate, ids []peer.ID) (frame, error) {
	select {
	case s.reconstructions <- struct{}{}:
	case <-ctx.Done():
		return frame{}, ctx.Err()
	}
	defer func() { <-s.reconstructions }()
	// Reserve both the retained transaction bytes and the assembled frame.
	const maxEntry = transaction.BatchTransferBaseSize + transaction.MaxRecipientsPerTransaction*transaction.RecipientSize
	cost := 2 * min(block.MaxBlockSize, len(c.Parts)*(maxEntry+4)+block.FixedSize)
	if release := s.host.Memory.AcquireAssembly(cost); release != nil {
		var missing []compact.Entry
		keys := make([]p2p.Short, len(c.Missing))
		for i, e := range c.Missing {
			keys[i] = e.ID
		}
		// First, look for the transactions in the local pool.
		matches := s.Ledger.MatchBatch(keys)
		for i, e := range c.Missing {
			c.Parts[e.Index] = matches[i]
			if c.Parts[e.Index] == nil {
				missing = append(missing, e)
			}
		}
		// If more than half are missing, a full download is better.
		if len(missing)*2 <= len(c.Parts) && s.fill(ctx, c, missing, ids) {
			raw, e := c.AssembleWithRules(s.net.ChainID, block.RulesFor(s.net))
			// A short ID may match the wrong transaction. Discard the local
			// matches and request them all.
			if e != nil && len(missing) < len(c.Missing) {
				for _, entry := range c.Missing {
					c.Parts[entry.Index] = nil
				}
				if s.fill(ctx, c, c.Missing, ids) {
					raw, e = c.AssembleWithRules(s.net.ChainID, block.RulesFor(s.net))
				}
			}
			if e == nil {
				local, total := len(c.Missing)-len(missing), len(c.Missing)
				s.log().Debug("[p2p-service] Compact block reconstructed", "height", c.Block.Header.Height, "block_id", hashValue(c.Block.Hash), "transactions", len(c.Parts),
					"from_mempool", local, "from_peers", len(missing), "mempool_percent", percent(uint64(local), uint64(total)), "bytes", len(raw))
				return frame{raw: raw, release: release}, nil
			}
		}
		c.Parts = nil
		release()
	}
	s.log().Debug("[p2p-service] Compact block not reconstructed; complete download needed", "height", c.Block.Header.Height, "block_id", hashValue(c.Block.Hash))
	return frame{}, p2p.ErrBusy
}

// recent obtains a block near the tip, trying its compact form first.
func (s *Service) recent(ctx context.Context, id p2p.Hash, ids []peer.ID) (frame, error) {
	if len(ids) > 0 && id != s.net.GenesisBlockHash {
		b, free, e := s.blockRequest(ctx, ids[0], p2p.MessageGetCompactBlock, id[:])
		if e == nil {
			c, e := compact.DecodeWithRules(b, block.RulesFor(s.net))
			if e == nil && c.Block.Hash == id && s.precheck(&c.Block) {
				f, err := s.reconstruct(ctx, c, ids)
				c.Parts = nil
				free()
				if err == nil {
					return f, nil
				}
				return s.full(ctx, id, ids)
			}
			free()
			s.host.Fault(ids[0], 30)
		}
	}
	return s.full(ctx, id, ids)
}

// validate decides whether to forward a gossip message. It also processes the
// content: it admits transactions and submits blocks to the ledger.
func (s *Service) validate(ctx context.Context, src peer.ID, k byte, b []byte) bool {
	release := s.host.Memory.Acquire(len(b))
	if release == nil {
		return false
	}
	defer release()
	if k == p2p.MessageTx {
		// The gossip validator accepts only a relay decision.
		ok, err := s.admit(b, nil)
		s.log().Debug("[p2p-service] Transaction received", "peer_id", src.String(), "bytes", len(b), "relayed", err == nil && ok, "cause", cause(err))
		if errors.Is(err, p2p.ErrInvalid) {
			s.host.Fault(src, 30)
		}
		return err == nil && ok
	}
	ctx, cancel := context.WithTimeout(ctx, s.Ledger.ReconstructionTimeout())
	defer cancel()
	// Take the arrival position before the slow checks.
	a := s.Ledger.Arrival()
	c, e := compact.DecodeWithRules(b, block.RulesFor(s.net))
	if e != nil || !s.precheck(&c.Block) {
		// Every relay repeats these checks, which do not depend on local state.
		s.log().Debug("[p2p-service] Malformed block announcement", "peer_id", src.String(), "bytes", len(b))
		s.host.Fault(src, 30)
		return false
	}
	id, h := c.Block.Hash, c.Block.Header
	s.log().Debug("[p2p-service] Block announcement received", "peer_id", src.String(), "height", h.Height, "block_id", hashValue(id), "transactions", h.TransactionCount)
	// ignore records why the announcement is not relayed.
	ignore := func(reason string) bool {
		s.log().Debug("[p2p-service] Block announcement not relayed", "height", h.Height, "block_id", hashValue(id), "reason", reason)
		return false
	}
	// Skip a block that was already processed.
	s.mu.Lock()
	if time.Since(s.seen[id]) < 30*time.Minute {
		s.mu.Unlock()
		return ignore("already_processed")
	}
	s.mu.Unlock()
	if rec, e := s.Ledger.Record(id); e == nil && rec.Body.Length != 0 {
		s.signal()
		return ignore("already_stored")
	}
	parent, e := s.Ledger.Record(h.PreviousBlockHash)
	// The parent is unknown, so try to download the missing ancestors.
	if e != nil {
		if !s.recoverParents(ctx, src, h) {
			s.signal()
			return ignore("missing_parents")
		}
		parent, e = s.Ledger.Record(h.PreviousBlockHash)
	}
	if e != nil || parent.Header.Height != h.Height-1 {
		return ignore("unexpected_parent")
	}
	timing, e := protocol.BlockInterval(block.RulesFor(s.net).MinimumBlockInterval).CheckBlock(h.Timestamp, h.ActivationTimestamp, parent.Header.ActivationTimestamp, s.Ledger.Now())
	if e != nil {
		return ignore("invalid_time")
	}
	// Keep the arrival order while the body is completed.
	if timing != protocol.PendingValidation {
		if s.Ledger.ReserveArrival(h, id, a) {
			defer s.Ledger.Cancel(h, id)
		}
	}
	sources := s.sources(src)
	f, e := s.reconstruct(ctx, c, sources)
	downloaded := false
	// The compact form was not enough, so download the complete block.
	if e != nil && ctx.Err() == nil {
		c.Parts = nil
		f, e = s.full(ctx, id, sources)
		downloaded = true
	}
	if e != nil {
		s.signal()
		return ignore(cause(e))
	}
	announce := false
	defer func() {
		// Start after f.release so the announcement can reuse its memory.
		if announce {
			s.run(func() { s.announceCanonical(id) })
		}
	}()
	defer f.release()
	if ctx.Err() != nil {
		s.signal()
		return ignore("timeout")
	}
	// The ledger performs the complete validation.
	r := s.Ledger.Submit(f.raw)
	if r.Status != validation.Valid && r.Status != validation.PendingActivation {
		// A deferred block is announced after its promotion. An invalid one
		// never changes. Other encodings must not repeat the validation.
		var invalid *ledger.InvalidBlockError
		if r.Status == validation.PendingValidation || errors.As(r.Err, &invalid) && invalid.Committed {
			s.remember(id)
		}
		s.blame(src, f.source, r.Err)
		return ignore(r.Status.String())
	}
	s.remember(id)
	// The producer signs neither the mode nor the mode data. Reconstruction
	// proves both, but a full download only proves the block. Do not relay an
	// announcement that differs from the accepted block. The source may be
	// another honest relay, so it receives no fault points.
	if downloaded {
		if canonical, e := compact.Encode(f.raw); e != nil || !bytes.Equal(canonical, b) {
			announce = true
			return ignore("different_encoding")
		}
	}
	s.log().Debug("[p2p-service] Block announcement relayed", "height", h.Height, "block_id", hashValue(id), "status", r.Status.String())
	return true
}

// remember skips later announcements of a block that needs no more work.
func (s *Service) remember(id p2p.Hash) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for hash, when := range s.seen {
		if time.Since(when) >= 30*time.Minute {
			delete(s.seen, hash)
		}
	}
	if len(s.seen) < 4096 {
		s.seen[id] = time.Now()
	}
}

// announceCanonical announces a block again with its correct encoding.
func (s *Service) announceCanonical(id p2p.Hash) {
	if err := s.BroadcastBlock(id); err != nil && s.ctx.Err() == nil && s.logger != nil {
		s.logger.Warn("[p2p-service] Canonical block announcement failed", "block_id", hashValue(id), "cause", cause(err))
	}
}

// BroadcastBlock only announces a locally validated frame.
func (s *Service) BroadcastBlock(id p2p.Hash) error {
	cost := s.Ledger.FrameSize(id)
	if cost == 0 {
		return p2p.ErrInvalid
	}
	release := s.host.Memory.Acquire(cost + p2p.MaxGossipPayloadSize)
	if release == nil {
		return p2p.ErrBusy
	}
	defer release()
	raw, e := s.Ledger.Frame(id)
	if e != nil {
		return e
	}
	b, e := compact.Encode(raw)
	if e != nil {
		return e
	}
	e = gossip.Publish(s.ctx, s.topics.Block, b)
	if e == nil {
		s.log().Debug("[p2p-service] Block announced", "block_id", hashValue(id), "bytes", len(b), "block_bytes", len(raw))
	}
	return e
}
