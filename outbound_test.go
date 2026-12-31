// Limits of the requests sent to other peers.

package service

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"galben.org/node/internal/config"
	"galben.org/node/internal/p2p"
	"galben.org/node/internal/p2p/peers"
	"github.com/libp2p/go-libp2p/core/peer"
)

func TestSharedBlockSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		s := &Service{ctx: ctx, downloads: make(chan struct{}, 3), peers: map[peer.ID]remote{"a": {id: "a"}}}
		guard := peers.New(config.P2P{})
		started := make(chan peer.ID, 4)
		resume := make(chan struct{})
		done := make(chan error, 4)
		request := func(ctx context.Context, id peer.ID, k byte, _ []byte) ([]byte, func(), error) {
			end, ok := guard.Begin(id, k)
			if !ok {
				t.Error("remote quota exceeded")
				return nil, nil, p2p.ErrBusy
			}
			defer end()
			started <- id
			if id == "b" {
				<-ctx.Done()
				return nil, nil, ctx.Err()
			}
			select {
			case <-resume:
				return nil, nil, p2p.ErrBusy
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			}
		}
		start := func(n byte, ids ...peer.ID) {
			go func() {
				_, err := s.downloadFrom(ctx, p2p.Hash{n}, ids, request)
				done <- err
			}()
		}
		start(1, "a")
		start(2, "a")
		synctest.Wait()
		if len(started) != 2 {
			t.Fatal("expected two active requests")
		}
		<-started
		<-started
		go func() {
			_, _, err := s.fetchHistory(p2p.Hash{3}, 1, false, request)
			done <- err
		}()
		synctest.Wait()
		if len(started) != 0 || len(s.downloads) != 2 {
			t.Fatal("history bypassed peer quota or held global slot")
		}
		start(4, "a", "b")
		synctest.Wait()
		if len(started) != 1 || <-started != "b" || len(s.downloads) != 3 {
			t.Fatal("unused alternate source")
		}
		wait, stop := context.WithCancel(ctx)
		go func() {
			_, err := s.downloadFrom(wait, p2p.Hash{5}, []peer.ID{"c"}, request)
			done <- err
		}()
		synctest.Wait()
		if len(started) != 0 {
			t.Fatal("global quota exceeded")
		}
		stop()
		if !errors.Is(<-done, context.Canceled) {
			t.Fatal("wait not cancelled")
		}
		resume <- struct{}{}
		if !errors.Is(<-done, p2p.ErrBusy) {
			t.Fatal("temporary failure lost")
		}
		synctest.Wait()
		if len(started) != 1 || <-started != "a" {
			t.Fatal("history did not reuse released slot")
		}
		cancel()
		for range 3 {
			if !errors.Is(<-done, context.Canceled) {
				t.Fatal("request not cancelled")
			}
		}
		if len(s.downloads) != 0 || len(s.outbound.active) != 0 {
			t.Fatal("leaked reservation")
		}
	})
}

func TestPeerSlotReuse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var o outboundLimits
		for _, kind := range []byte{p2p.MessageGetBlock, p2p.MessageGetBlockTxs, p2p.MessageGetCompactBlock} {
			n := 8
			if kind == p2p.MessageGetBlock {
				n = 2
			}
			guard := peers.New(config.P2P{})
			acquire := func() func() {
				id, release, err := o.reserve(context.Background(), []peer.ID{"a"}, kind, nil)
				if err != nil {
					t.Error(err)
					return func() {}
				}
				end, ok := guard.Begin(id, kind)
				if !ok {
					t.Error("guard rejected request")
					return release
				}
				return func() { end(); release() }
			}
			var held []func()
			for range n {
				held = append(held, acquire())
			}
			next := make(chan func(), 1)
			go func() { next <- acquire() }()
			synctest.Wait()
			if len(next) != 0 {
				t.Fatal("request did not wait", kind)
			}
			held[0]()
			synctest.Wait()
			if len(next) != 1 {
				t.Fatal("request did not resume", kind)
			}
			(<-next)()
			for _, release := range held[1:] {
				release()
			}
			if len(o.active) != 0 {
				t.Fatal("leaked slot")
			}
		}
	})
}

func TestStatusCoalescing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		s := &Service{ctx: ctx}
		guard := peers.New(config.P2P{})
		tip, last, count := 0, -1, 0
		send := func(id peer.ID) {
			if _, ok := guard.Begin(id, p2p.MessageStatus); !ok {
				t.Error("remote status quota exceeded")
			}
			last = tip
			count++
		}
		tick := func(announce, initial bool) {
			s.queueStatus("a", announce, initial, send)
			synctest.Wait()
		}
		tick(true, true)
		for range 9 {
			time.Sleep(time.Second)
			tip++
			tick(true, false)
		}
		if count != 4 || last == tip {
			t.Fatal("updates not coalesced", count, last)
		}
		tick(true, true)
		if count != 5 || last != tip {
			t.Fatal("handshake did not get priority")
		}
		tip++
		tick(true, false)
		if count != 5 {
			t.Fatal("reconnect reset budget")
		}
		for range 12 {
			time.Sleep(time.Second)
			tick(false, false)
		}
		if last != tip || count != 6 {
			t.Fatal("last update lost", last, count)
		}
		time.Sleep(3 * time.Minute)
		s.outbound.sweep()
		if len(s.outbound.budgets) != 0 {
			t.Fatal("stale budget")
		}
		cancel()
		tick(true, true)
		if count != 6 {
			t.Fatal("sent after cancellation")
		}
	})
}

func TestHeaderPacing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var o outboundLimits
		g := peers.New(config.P2P{})
		start := time.Now()
		for range 35 {
			if err := o.waitHeaders(context.Background(), "a"); err != nil {
				t.Fatal(err)
			}
			if _, ok := g.Begin("a", p2p.MessageGetHeaders); !ok {
				t.Fatal("remote header quota exceeded")
			}
		}
		if time.Since(start) < 12*time.Second {
			t.Fatal("missing pacing")
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- o.waitHeaders(ctx, "a") }()
		synctest.Wait()
		cancel()
		if !errors.Is(<-done, context.Canceled) {
			t.Fatal("header wait not cancelled")
		}
	})
}
