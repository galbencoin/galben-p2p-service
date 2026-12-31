package service

import (
	"context"
	"errors"
	"time"

	"galben.org/node/internal/p2p"
	"galben.org/node/internal/p2p/compact"
	chainsync "galben.org/node/internal/p2p/sync"
	"galben.org/node/internal/p2p/transport"
	"galben.org/node/internal/storage/disk"
	"galben.org/node/internal/transaction"
	"github.com/libp2p/go-libp2p/core/network"
)

// code maps a local error to a protocol error code.
func code(err error) byte {
	switch {
	case errors.Is(err, p2p.ErrBusy):
		return p2p.ErrorTemporarilyUnavailable
	case errors.Is(err, compact.ErrMismatch):
		// The requester may be relaying altered short IDs in good faith.
		return p2p.ErrorNotFound
	case errors.Is(err, p2p.ErrLimit):
		return p2p.ErrorLimitExceeded
	case errors.Is(err, transport.RemoteError(p2p.ErrorUnsupportedMessage)):
		return p2p.ErrorUnsupportedMessage
	}
	return p2p.ErrorInvalidRequest
}

// handle serves one request of a peer and applies its limits and penalties.
func (s *Service) handle(st network.Stream, x p2p.Exchange) {
	defer st.Close()
	id, start := st.Conn().RemotePeer(), time.Now()
	// Before the status exchange, a peer can only send its status.
	if x.Request != p2p.MessageStatus && !s.allowed(id) {
		s.log().Debug("[p2p-service] Request before the status exchange", "peer_id", id.String(), "exchange", x.Protocol)
		st.Reset()
		return
	}
	ctx, cancel := context.WithTimeout(s.ctx, s.host.Timeout(x.Request))
	defer cancel()
	stream := s.host.Wrap(ctx, st)
	var end func()
	// Release the request slot of the peer only once.
	finish := func() {
		if end != nil {
			end()
			end = nil
		}
	}
	// Send an error, close the stream and penalize the peer if it is
	// responsible.
	fail := func(c byte) {
		s.log().Debug("[p2p-service] Request refused", "peer_id", id.String(), "exchange", x.Protocol, "code", codeName(c))
		p2p.Write(stream, p2p.MessageError, []byte{c})
		finish()
		stream.CloseWrite()
		switch c {
		case p2p.ErrorLimitExceeded:
			s.host.Fault(id, 20)
		case p2p.ErrorInvalidRequest, p2p.ErrorUnsupportedMessage:
			s.host.Fault(id, 10)
		case p2p.ErrorIncompatibleNetwork:
			st.Conn().Close()
		}
	}
	end, ok := s.host.Guard.Begin(id, x.Request)
	if !ok {
		fail(p2p.ErrorTemporarilyUnavailable)
		if x.Request != p2p.MessageStatus {
			s.host.Fault(id, 20)
		}
		return
	}
	defer finish()
	// Each group of requests has its own slots, so large blocks do not delay
	// small messages.
	slots := s.control
	switch x.Request {
	case p2p.MessageGetBlockTxs:
		slots = s.pages
	case p2p.MessageGetBlock, p2p.MessageGetCompactBlock:
		slots = s.bulk
	case p2p.MessageGetTx, p2p.MessageGetMempool:
		slots = s.small
	}
	select {
	case slots <- struct{}{}:
		defer func() { <-slots }()
	default:
		fail(p2p.ErrorTemporarilyUnavailable)
		return
	}
	// Large responses may take minutes. Their tiny requests must arrive promptly.

	b, release, e := stream.Receive(x.Request, false)
	if e != nil {
		if errors.Is(e, p2p.ErrInvalid) || errors.Is(e, p2p.ErrLimit) || errors.Is(e, p2p.ErrBusy) || code(e) == p2p.ErrorUnsupportedMessage {
			fail(code(e))
		} else {
			stream.Reset()
		}
		return
	}
	defer release()
	if x.Request == p2p.MessageStatus {
		// Check the network before answering with the local status.
		status, e := p2p.ParseStatus(b)
		if e != nil {
			fail(p2p.ErrorInvalidRequest)
			return
		}
		if status.Chain != s.net.ChainID || status.Genesis != s.net.GenesisBlockHash {
			fail(p2p.ErrorIncompatibleNetwork)
			return
		}
	}
	out, c, free := s.serve(x.Request, b)
	if free != nil {
		defer free()
	}
	if c != 0 {
		fail(c)
		return
	}
	if e = p2p.Write(stream, x.Response, out); e != nil {
		s.log().Debug("[p2p-service] Response not delivered", "peer_id", id.String(), "exchange", x.Protocol, "bytes", len(out), "cause", cause(e))
		stream.Reset()
		return
	}
	s.log().Debug("[p2p-service] Request served", "peer_id", id.String(), "exchange", x.Protocol, "bytes", len(out), "duration", time.Since(start))
	// The client can reuse its slot as soon as it reads EOF.
	finish()
	// The peer has received our status, so accept it now.
	if stream.CloseWrite() == nil && x.Request == p2p.MessageStatus {
		status, _ := p2p.ParseStatus(b)
		s.register(id, status)
	}
}

// serve builds the response to a request. It returns the payload, an error
// code and a function that releases the memory reserved for it.
func (s *Service) serve(k byte, b []byte) ([]byte, byte, func()) {
	l := s.Ledger
	var cost int
	switch k {
	case p2p.MessageStatus:
		return l.NetworkStatus().Bytes(), 0, nil
	case p2p.MessageGetHeaders:
		cost = p2p.MaxHeadersPayloadSize
	case p2p.MessageGetMempool:
		cost = p2p.MaxMempoolPayloadSize
	case p2p.MessageGetTx:
		cost = 16384
	// Requests that refer to a block. The size of the frame determines the
	// cost.
	default:
		id := p2p.Hash(b[:64])
		cost = l.FrameSize(id)
		if cost == 0 {
			return nil, p2p.ErrorNotFound, nil
		}
		if k == p2p.MessageGetBlockTxs {
			cost += p2p.MaxBlockTxsPayloadSize
		}
		if k == p2p.MessageGetCompactBlock {
			cost += p2p.MaxGossipPayloadSize
		}
	}
	free := s.host.Memory.Acquire(cost)
	if free == nil {
		return nil, p2p.ErrorTemporarilyUnavailable, nil
	}

	switch k {
	case p2p.MessageGetHeaders:
		loc, e := p2p.ParseLocator(b, s.net.GenesisBlockHash)
		if e != nil {
			return nil, code(e), free
		}
		out, c := s.headers(loc, l.Record)
		return out, c, free
	case p2p.MessageGetMempool:
		return p2p.Page(l.PoolPage(b)), 0, free
	case p2p.MessageGetTx:
		id := p2p.ID(b)
		if raw := l.PoolRaw(id); raw != nil {
			return raw, 0, free
		}
		if tx, e := l.Transaction(id); e == nil && p2p.Individual(tx.TypeCode()) {
			if raw, e := transaction.Marshal(tx); e == nil {
				return raw, 0, free
			}
		}
		return nil, p2p.ErrorNotFound, free
	}
	// Offset 64 is the end of the block hash.
	id := p2p.Hash(b[:64])
	raw, e := l.Frame(id)
	if e != nil {
		return nil, p2p.ErrorNotFound, free
	}
	if k == p2p.MessageGetBlock {
		return raw, 0, free
	}
	if id == s.net.GenesisBlockHash {
		return nil, p2p.ErrorInvalidRequest, free
	}
	if k == p2p.MessageGetCompactBlock {
		out, e := compact.Encode(raw)
		if e != nil {
			return nil, p2p.ErrorTemporarilyUnavailable, free
		}
		return out, 0, free
	}
	parts, e := compact.Split(raw)
	if e != nil {
		return nil, p2p.ErrorTemporarilyUnavailable, free
	}
	out, e := compact.Respond(b, parts)
	if e != nil {
		return nil, code(e), free
	}
	return out, 0, free
}

// headers does not report a failed local read as an unknown hash.
func (s *Service) headers(loc p2p.Locator, record func(p2p.Hash) (disk.Record, error)) ([]byte, byte) {
	v := s.Ledger.View()
	var failure error
	out, c := chainsync.Serve(v, loc, func(id p2p.Hash) (uint64, bool) {
		if failure != nil {
			return 0, false
		}
		r, e := record(id)
		if e != nil {
			if !errors.Is(e, disk.ErrMissing) {
				failure = e
			}
			return 0, false
		}
		h, ok := v.Header(r.Header.Height)
		return h.Height, ok && h == r.Header
	})
	if failure != nil {
		return nil, p2p.ErrorTemporarilyUnavailable
	}
	return out, c
}
