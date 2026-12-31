package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"galben.org/node/internal/identity"
	"galben.org/node/internal/p2p"
	"galben.org/node/internal/p2p/gossip"
	"galben.org/node/internal/transaction"
	"galben.org/node/internal/validation"
	"github.com/libp2p/go-libp2p/core/peer"
	"golang.org/x/time/rate"
)

// ErrRelayDeferred reports a transaction that is in the local pool but has
// not been published. Submitting it again retries the publication.
var ErrRelayDeferred = errors.New("transaction admitted but relay deferred")

func (s *Service) admit(raw []byte, expected *p2p.ID) (bool, error) {
	// Gossip validation only needs the decision. It does not publish here.
	_, ok, err := s.admitForRelay(raw, expected, false)
	return ok, err
}

// admitForRelay adds a transaction to the pool and decides whether to relay
// it. The expected identifier comes from the page of a peer, and local marks
// a submission of this node.
func (s *Service) admitForRelay(raw []byte, expected *p2p.ID, local bool) (p2p.ID, bool, error) {
	var id p2p.ID
	tx, err := transaction.Unmarshal(raw)
	if err != nil || !p2p.Individual(tx.TypeCode()) {
		return id, false, p2p.ErrInvalid
	}
	if expected != nil || local {
		ctx := transaction.Context{ChainID: s.net.ChainID}
		id, err = ctx.Hash(tx)
		if err != nil {
			return id, false, fmt.Errorf("%w: hash transaction: %w", p2p.ErrInvalid, err)
		}
		// The peer sent a transaction other than the requested one.
		if expected != nil && id != *expected {
			return id, false, p2p.ErrInvalid
		}
	}
	var r validation.Result
	var stored []byte
	if local {
		stored = s.Ledger.PoolRaw(id)
	}
	if stored == nil {
		r = s.Ledger.Add(tx)
		if local && r.Status == validation.Duplicate {
			// Another admission won the race between the lookup and Add.
			stored = s.Ledger.PoolRaw(id)
			if stored == nil {
				return id, false, p2p.ErrInvalid
			}
		}
	}
	// The same transaction is already in the pool. Check that it is still
	// valid.
	if stored != nil {
		if !bytes.Equal(stored, raw) {
			return id, false, p2p.ErrInvalid
		}
		r = s.Ledger.CheckTransaction(tx)
	}
	// Limit the relay of transactions that nobody can include yet.
	if r.Status == validation.PendingFunding {
		var a identity.Address
		switch t := tx.(type) {
		case *transaction.Transfer:
			a = identity.DeriveAddress(t.SenderPublicKey)
		case *transaction.BatchTransfer:
			a = identity.DeriveAddress(t.SenderPublicKey)
		default:
			return id, false, nil
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.pending[a] == nil {
			if len(s.pending) >= 4096 {
				for k, v := range s.pending {
					if v.Tokens() >= 4 {
						delete(s.pending, k)
					}
				}
				if len(s.pending) >= 4096 {
					return id, false, nil
				}
			}
			s.pending[a] = rate.NewLimiter(1, 4)
		}
		return id, s.pending[a].Allow() && s.relay.AllowN(time.Now(), len(raw)), nil
	}
	return id, r.Status == validation.Valid, r.Err
}

// BroadcastTransaction admits a transaction and publishes it.
func (s *Service) BroadcastTransaction(tx transaction.Transaction) error {
	return s.broadcast(tx, func(raw []byte) error { return gossip.Publish(s.ctx, s.topics.Tx, raw) })
}

// broadcast is BroadcastTransaction with a replaceable publication.
func (s *Service) broadcast(tx transaction.Transaction, publish func([]byte) error) error {
	raw, e := transaction.Marshal(tx)
	if e != nil {
		return e
	}
	return s.relayTransaction(s.ctx, raw, nil, publish)
}

// A nil expected ID denotes an explicit local submission or retry. A remote
// duplicate must never trigger another publication.
func (s *Service) relayTransaction(ctx context.Context, raw []byte, expected *p2p.ID, publish func([]byte) error) error {
	if err := context.Cause(ctx); err != nil {
		return err
	}
	id, ok, err := s.admitForRelay(raw, expected, expected == nil)
	if err != nil {
		return err
	}
	if !ok {
		if expected == nil {
			return ErrRelayDeferred
		}
		return nil
	}
	err = context.Cause(ctx)
	if err == nil {
		err = publish(raw)
	}
	if err != nil {
		err = fmt.Errorf("%w: publish transaction %x: %w", ErrRelayDeferred, id, err)
	}
	// Keep one failure per service. Unrelated successes must not hide it. A
	// remote transaction is published at most once, so no retry could clear it.
	s.mu.Lock()
	if err == nil && s.relayID == id {
		s.relayID, s.relayErr = p2p.ID{}, nil
	} else if err != nil && expected == nil && !s.closed && s.ctx.Err() == nil {
		s.relayID, s.relayErr = id, err
	}
	s.mu.Unlock()
	s.logRelay(id, expected == nil, err)
	return err
}

// syncPool starts a mempool synchronization if it is time for one.
func (s *Service) syncPool(list []remote) {
	s.startPoolSync(list, s.poolFrom)
}

// Measure the interval between starts. Once due, coalesce requests during
// a long round and let the event loop refresh coverage before the next one.
func (s *Service) startPoolSync(list []remote, from func(peer.ID)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	n := min(len(list), s.cfg.MempoolSyncPeers)
	if !s.cfg.MempoolSync || n <= 0 || now.Sub(s.lastPool) < time.Duration(s.cfg.MempoolSyncIntervalSeconds)*time.Second {
		return
	}
	if s.poolRunning {
		s.poolAgain = true
		return
	}
	s.poolRunning = true
	if !s.runLocked(func() {
		defer s.finishPoolSync()
		for i, r := range list[:n] {
			if s.ctx.Err() != nil {
				return
			}
			from(r.id)
			s.log().Debug("[p2p-service] Mempool synchronization progress", "peers", i+1, "total", n, "percent", percent(uint64(i+1), uint64(n)), "elapsed", time.Since(now).Round(time.Millisecond))
		}
	}) {
		s.poolRunning = false
		return
	}
	s.lastPool = now
}

// finishPoolSync ends a round and schedules another if it was requested
// meanwhile.
func (s *Service) finishPoolSync() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.poolRunning = false
	if s.poolAgain {
		s.poolAgain = false
		if !s.closed && s.ctx.Err() == nil {
			s.signal()
		}
	}
}

// poolFrom goes through the mempool of a peer and requests what is missing.
func (s *Service) poolFrom(id peer.ID) {
	ctx, cancel := context.WithTimeout(s.ctx, time.Duration(s.cfg.MempoolSyncIntervalSeconds)*time.Second)
	defer cancel()
	var cursor []byte
	// Stay below the limits that the peer applies to our requests.
	limit := rate.NewLimiter(90, 8)
	pages := rate.NewLimiter(9, 1)
	start, announced, requested := time.Now(), 0, 0
	defer func() {
		s.log().Debug("[p2p-service] Mempool of a peer read", "peer_id", id.String(), "announced", announced, "requested", requested, "duration", time.Since(start).Round(time.Millisecond))
	}()
	for s.allowed(id) && ctx.Err() == nil {
		if pages.Wait(ctx) != nil {
			return
		}
		b, done, e := s.host.Request(ctx, id, p2p.MessageGetMempool, cursor)
		if e != nil {
			return
		}
		ids, e := p2p.ParsePage(b, cursor)
		done()
		if e != nil {
			s.host.Fault(id, 30)
			return
		}
		announced += len(ids)
		var group sync.WaitGroup
		for _, hash := range ids {
			if s.Ledger.PoolRaw(hash) != nil {
				continue
			}
			if limit.Wait(ctx) != nil {
				break
			}
			select {
			case s.requests <- struct{}{}:
			case <-ctx.Done():
				group.Wait()
				return
			}
			requested++
			group.Add(1)
			go func() {
				defer group.Done()
				defer func() { <-s.requests }()
				raw, free, e := s.host.Request(ctx, id, p2p.MessageGetTx, hash[:])
				if e != nil {
					return
				}
				defer free()
				e = s.relayTransaction(ctx, raw, &hash, func(data []byte) error {
					return gossip.Publish(ctx, s.topics.Tx, data)
				})
				// Publication failures are local and the peer is not at fault.
				if errors.Is(e, p2p.ErrInvalid) && !errors.Is(e, ErrRelayDeferred) {
					s.host.Fault(id, 30)
				}
			}()
		}
		group.Wait()
		// A short page is the last one.
		if len(ids) < p2p.MaxMempoolIDsPerMessage {
			return
		}
		cursor = ids[len(ids)-1][:]
	}
}
