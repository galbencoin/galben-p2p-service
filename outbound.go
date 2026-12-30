package service

import (
	"context"
	"sync"
	"time"

	"galben.org/node/internal/p2p"
	"github.com/libp2p/go-libp2p/core/peer"
	"golang.org/x/time/rate"
)

// requestKey counts the active requests of one type to one peer.
type requestKey struct {
	id   peer.ID
	kind byte
}

// peerBudget limits the requests sent to a peer, so that it does not penalize
// us.
type peerBudget struct {
	status, headers           *rate.Limiter
	last, slowUntil           time.Time
	pending, initial, running bool
}

// outboundLimits coordinates the requests sent by the whole service. The
// changed channel is closed when a slot becomes free.
type outboundLimits struct {
	mu      sync.Mutex
	active  map[requestKey]int
	changed chan struct{}
	budgets map[peer.ID]*peerBudget
}

// Reserve both limits together. A busy peer must not consume a global slot
// or prevent a request from using another eligible source.
func (o *outboundLimits) reserve(ctx context.Context, ids []peer.ID, kind byte, global chan struct{}) (peer.ID, func(), error) {
	if len(ids) == 0 {
		return "", nil, ErrNoSource
	}
	limit := 8
	if kind == p2p.MessageGetBlock {
		limit = 2
	}
	// Look for a free slot, or wait until something is released.
	for {
		o.mu.Lock()
		if err := ctx.Err(); err != nil {
			o.mu.Unlock()
			return "", nil, err
		}
		if global == nil || len(global) < cap(global) {
			for _, id := range ids {
				key := requestKey{id, kind}
				if o.active[key] >= limit {
					continue
				}
				if o.active == nil {
					o.active = make(map[requestKey]int)
				}
				o.active[key]++
				if global != nil {
					global <- struct{}{}
				}
				o.mu.Unlock()
				return key.id, func() { o.release(key, global) }, nil
			}
		}
		if o.changed == nil {
			o.changed = make(chan struct{})
		}
		changed := o.changed
		o.mu.Unlock()
		select {
		case <-ctx.Done():
			return "", nil, ctx.Err()
		case <-changed:
		}
	}
}

// release frees a slot and wakes the requests that are waiting.
func (o *outboundLimits) release(key requestKey, global chan struct{}) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if global != nil {
		<-global
	}
	o.active[key]--
	if o.active[key] == 0 {
		delete(o.active, key)
	}
	if o.changed != nil {
		close(o.changed)
		o.changed = nil
	}
}

// Keep one token of headroom for variation in arrival times.
func (o *outboundLimits) budget(id peer.ID) *peerBudget {
	if o.budgets == nil {
		o.budgets = make(map[peer.ID]*peerBudget)
	}
	b := o.budgets[id]
	if b == nil {
		b = &peerBudget{status: rate.NewLimiter(rate.Every(10*time.Second), 5), headers: rate.NewLimiter(rate.Every(2*time.Second), 29)}
		o.budgets[id] = b
	}
	b.last = time.Now()
	return b
}

// waitHeaders waits until another page of headers can be requested.
func (o *outboundLimits) waitHeaders(ctx context.Context, id peer.ID) error {
	o.mu.Lock()
	limiter := o.budget(id).headers
	o.mu.Unlock()
	return limiter.Wait(ctx)
}

// Slow block transfers affect source preference only, never the fault score.
func (o *outboundLimits) slowBlock(id peer.ID) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.budget(id).slowUntil = time.Now().Add(10 * time.Minute)
}

// blockSources rotates the sources by offset to spread the downloads, and
// moves the slow ones to the end.
func (o *outboundLimits) blockSources(ids []peer.ID, offset int) []peer.ID {
	o.mu.Lock()
	defer o.mu.Unlock()
	now := time.Now()
	var ready, slow []peer.ID
	for _, id := range ids {
		if r := o.budgets[id]; r != nil && now.Before(r.slowUntil) {
			slow = append(slow, id)
		} else {
			ready = append(ready, id)
		}
	}
	if len(ready) > 0 {
		start := offset % len(ready)
		ready = append(ready[start:], ready[:start]...)
	}
	return append(ready, slow...)
}

// sweep removes the budgets of peers that have been inactive for two minutes.
// Only connected peers are polled. Keep budgets across brief reconnects.
func (o *outboundLimits) sweep() {
	o.mu.Lock()
	defer o.mu.Unlock()
	for id, b := range o.budgets {
		if !b.running && time.Since(b.last) > 2*time.Minute && !time.Now().Before(b.slowUntil) {
			delete(o.budgets, id)
		}
	}
}

// A tick with no change still flushes the latest pending tip. Read the
// actual ledger status only when sending, and reserve a token for reconnects.
func (s *Service) queueStatus(id peer.ID, announce, initial bool, send func(peer.ID)) {
	o := &s.outbound
	o.mu.Lock()
	b := o.budgets[id]
	if !announce && (b == nil || !b.pending) {
		o.mu.Unlock()
		return
	}
	b = o.budget(id)
	b.pending = true
	b.initial = b.initial || initial
	now := time.Now()
	if b.running || !b.initial && b.status.TokensAt(now) < 2 || !b.status.AllowN(now, 1) {
		o.mu.Unlock()
		return
	}
	b.pending, b.initial, b.running = false, false, true
	o.mu.Unlock()
	finish := func() {
		o.mu.Lock()
		b.running = false
		o.mu.Unlock()
	}
	if !s.run(func() {
		defer finish()
		send(id)
	}) {
		finish()
	}
}
