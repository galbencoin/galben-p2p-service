package service

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"time"

	"galben.org/node/internal/block"
	"galben.org/node/internal/identity"
	"galben.org/node/internal/p2p"
	"galben.org/node/internal/p2p/compact"
	"galben.org/node/internal/p2p/gossip"
	"galben.org/node/internal/protocol"
	"galben.org/node/internal/transaction"
	"galben.org/node/internal/validation"
	"github.com/libp2p/go-libp2p/core/peer"
)

var ErrNoSource = errors.New("no connected block source")

type frame struct {
	raw     []byte
	release func()
}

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
	return ids
}

// The ledger holds the permit until validation or reinsertion finishes.
func (s *Service) fetch(id p2p.Hash) ([]byte, func(), error) {
	log := &sourceLog{seen: make(map[peer.ID]bool)}
	f, e := s.full(context.WithValue(s.ctx, sourceKey{}, log), id, s.sources(""))
	if e != nil {
		return nil, nil, &fetchError{e, log.ids}
	}
	return f.raw, f.release, nil
}

type fetchError struct {
	error
	sources []peer.ID
}

func (e *fetchError) Unwrap() error { return e.error }

type sourceKey struct{}

type sourceLog struct {
	mu   sync.Mutex
	seen map[peer.ID]bool
	ids  []peer.ID
}

func (l *sourceLog) add(id peer.ID) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.seen[id] {
		l.seen[id] = true
		l.ids = append(l.ids, id)
	}
}

func (s *Service) blockRequest(ctx context.Context, id peer.ID, k byte, b []byte) ([]byte, func(), error) {
	if log, ok := ctx.Value(sourceKey{}).(*sourceLog); ok {
		log.add(id)
	}
	return s.host.Request(ctx, id, k, b)
}

func (s *Service) full(ctx context.Context, id p2p.Hash, ids []peer.ID) (frame, error) {
	if ctx.Err() != nil {
		return frame{}, ctx.Err()
	}
	if len(ids) == 0 {
		return frame{}, ErrNoSource
	}
	var last error
	for i := 0; i <= s.cfg.MaxRequestRetries && ctx.Err() == nil; i++ {
		src := ids[i%len(ids)]
		select {
		case s.downloads <- struct{}{}:
		case <-ctx.Done():
			return frame{}, ctx.Err()
		}
		raw, free, e := s.blockRequest(ctx, src, p2p.MessageGetBlock, id[:])
		<-s.downloads
		if e != nil {
			last = e
			continue
		}
		var b block.Block
		if b.UnmarshalBinary(raw) == nil && b.Hash == id && b.CheckHash() == nil && (b.Header.Height == 0) == (id == s.net.GenesisBlockHash) {
			return frame{raw, free}, nil
		}
		free()
		last = p2p.ErrInvalid
		s.host.Fault(src, 50)
	}
	if ctx.Err() != nil {
		return frame{}, ctx.Err()
	}
	return frame{}, last
}
func (s *Service) precheck(b *block.Block) bool {
	h := &b.Header
	return (h.Height != 1 || h.PreviousBlockHash == s.net.GenesisBlockHash) && b.CheckPreliminaryPoW(s.net.Consensus) == nil && identity.Verify(h.PublicKey, append(s.net.ChainID[:], b.Hash[:]...), identity.BlockContext, b.Signature) == nil
}
func (s *Service) fill(ctx context.Context, c *compact.Candidate, list []compact.Entry, ids []peer.ID) bool {
	return fillPages(ctx, c, list, ids, s.blockRequest, s.host.Fault)
}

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
			for i := 0; i < 3 && len(batch) > 0 && ctx.Err() == nil; i++ {
				id := ids[(start+i)%len(ids)]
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
		matches := s.Ledger.MatchBatch(keys)
		for i, e := range c.Missing {
			c.Parts[e.Index] = matches[i]
			if c.Parts[e.Index] == nil {
				missing = append(missing, e)
			}
		}
		if len(missing)*2 <= len(c.Parts) && s.fill(ctx, c, missing, ids) {
			raw, e := c.Assemble(s.net.ChainID)
			if e != nil && len(missing) < len(c.Missing) {
				for _, entry := range c.Missing {
					c.Parts[entry.Index] = nil
				}
				if s.fill(ctx, c, c.Missing, ids) {
					raw, e = c.Assemble(s.net.ChainID)
				}
			}
			if e == nil {
				return frame{raw, release}, nil
			}
		}
		c.Parts = nil
		release()
	}
	return frame{}, p2p.ErrBusy
}
func (s *Service) recent(ctx context.Context, id p2p.Hash, ids []peer.ID) (frame, error) {
	if len(ids) > 0 && id != s.net.GenesisBlockHash {
		b, free, e := s.blockRequest(ctx, ids[0], p2p.MessageGetCompactBlock, id[:])
		if e == nil {
			c, e := compact.Decode(b)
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
func (s *Service) validate(ctx context.Context, src peer.ID, k byte, b []byte) bool {
	release := s.host.Memory.Acquire(len(b))
	if release == nil {
		return false
	}
	defer release()
	if k == p2p.MessageTx {
		ok, _ := s.admit(b, nil)
		return ok
	}
	ctx, cancel := context.WithTimeout(ctx, p2p.BlockReconstructionTimeout*time.Second)
	defer cancel()
	a := s.Ledger.Arrival()
	c, e := compact.Decode(b)
	if e != nil || !s.precheck(&c.Block) {
		return false
	}
	id, h := c.Block.Hash, c.Block.Header
	s.mu.Lock()
	if time.Since(s.seen[id]) < 30*time.Minute {
		s.mu.Unlock()
		return false
	}
	s.mu.Unlock()
	if rec, e := s.Ledger.Record(id); e == nil && rec.Body.Length != 0 {
		s.signal()
		return false
	}
	parent, e := s.Ledger.Record(h.PreviousBlockHash)
	if e != nil {
		if !s.recoverParents(ctx, src, h) {
			s.signal()
			return false
		}
		parent, e = s.Ledger.Record(h.PreviousBlockHash)
	}
	if e != nil || parent.Header.Height != h.Height-1 {
		return false
	}
	timing, e := protocol.BlockInterval(block.MinimumBlockInterval).CheckBlock(h.Timestamp, h.ActivationTimestamp, parent.Header.ActivationTimestamp, s.Ledger.Now())
	if e != nil {
		return false
	}
	if timing != protocol.PendingValidation {
		if s.Ledger.ReserveArrival(h, id, a) {
			defer s.Ledger.Cancel(h, id)
		}
	}
	sources := s.sources(src)
	f, e := s.reconstruct(ctx, c, sources)
	if e != nil && ctx.Err() == nil {
		c.Parts = nil
		f, e = s.full(ctx, id, sources)
	}
	if e != nil {
		s.signal()
		return false
	}
	defer f.release()
	if ctx.Err() != nil {
		s.signal()
		return false
	}
	r := s.Ledger.Submit(f.raw)
	if r.Status == validation.Invalid {
		s.Ledger.Cancel(h, id)
	}
	if r.Status != validation.Valid && r.Status != validation.PendingActivation {
		return false
	}
	s.mu.Lock()
	for hash, when := range s.seen {
		if time.Since(when) >= 30*time.Minute {
			delete(s.seen, hash)
		}
	}
	if len(s.seen) < 4096 {
		s.seen[id] = time.Now()
	}
	s.mu.Unlock()
	return true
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
	return gossip.Publish(s.ctx, s.topics.Block, b)
}
