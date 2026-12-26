// Package service owns the P2P host and its ledger. Close stops network work first.
package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"galben.org/node/internal/config"
	"galben.org/node/internal/identity"
	"galben.org/node/internal/ledger"
	"galben.org/node/internal/p2p"
	"galben.org/node/internal/p2p/discovery"
	"galben.org/node/internal/p2p/gossip"
	"galben.org/node/internal/p2p/transport"
	"galben.org/node/internal/protocol"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	lp "github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-libp2p/p2p/protocol/ping"
	ma "github.com/multiformats/go-multiaddr"
	"golang.org/x/time/rate"
)

type State string

const (
	Offline         State = "Offline"
	Discovering     State = "Discovering"
	SyncingHeaders  State = "SyncingHeaders"
	SyncingBlocks   State = "SyncingBlocks"
	PartialCoverage State = "PartialCoverage"
	Synced          State = "Synced"
	Stopping        State = "Stopping"
)

type remote struct {
	id              peer.ID
	status          p2p.Status
	failures        int
	latency         time.Duration
	latencyMeasured bool
	changed         time.Time
}

type TipState string

const (
	Announced     TipState = "Announced"
	NotBetter     TipState = "NotBetter"
	BetterPending TipState = "BetterPending"
)

// Progress is a local diagnostic. TargetHeight is a peer claim.
type Progress struct {
	Target, Dependency            p2p.Hash
	TargetHeight, ValidatedHeight uint64
	LinkedHeight                  uint64
	Err                           error
	State                         TipState
	Sources                       []peer.ID
	NextRetry                     time.Time
	LocalHeight                   uint64
}

func (s *Service) Progress() Progress {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.progress.copy()
}

func (p Progress) copy() Progress {
	p.Sources = append([]peer.ID(nil), p.Sources...)
	return p
}

// TipProgress returns diagnostics for distinct remote alternatives.
func (s *Service) TipProgress() map[p2p.Hash]Progress {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[p2p.Hash]Progress, len(s.tips))
	for id, t := range s.tips {
		out[id] = t.Progress.copy()
	}
	return out
}

type Service struct {
	tips                                             map[p2p.Hash]tipRecord
	branches                                         map[p2p.Hash]branchProgress
	history                                          map[p2p.Hash]historyTurn
	historyReady                                     atomic.Bool
	progress                                         Progress
	reconstructions                                  chan struct{}
	Ledger                                           *ledger.Ledger
	dirLock                                          io.Closer
	cfg                                              config.P2P
	net                                              protocol.NetworkConfig
	ctx                                              context.Context
	cancel                                           context.CancelFunc
	host                                             *transport.Transport
	book                                             *discovery.Book
	topics                                           gossip.Topics
	wg                                               sync.WaitGroup
	mu                                               sync.Mutex
	closed                                           bool
	once                                             sync.Once
	closeErr                                         error
	peers                                            map[peer.ID]remote
	phase                                            State
	wake                                             chan struct{}
	downloads, requests, pages, control, bulk, small chan struct{}
	processing, saving                               atomic.Bool
	subscriptionErr                                  [2]error
	processErr, saveErr                              error
	relayID                                          p2p.ID
	relayErr                                         error
	dialing                                          atomic.Bool
	lastPool                                         time.Time
	poolRunning, poolAgain                           bool
	pending                                          map[identity.Address]*rate.Limiter
	relay                                            *rate.Limiter
	seen                                             map[p2p.Hash]time.Time
}

func Open(parent context.Context, c config.Config, net protocol.NetworkConfig, raw []byte, clock func() uint64) (result *Service, err error) {
	if parent == nil {
		return nil, errors.New("nil service context")
	}
	if e := parent.Err(); e != nil {
		return nil, e
	}
	if e := c.Validate(); e != nil {
		return nil, e
	}
	if e := c.P2P.Validate(); e != nil {
		return nil, e
	}
	if e := net.Validate(); e != nil {
		return nil, e
	}
	dir, e := filepath.Abs(c.Directory(net.Mode))
	if e != nil {
		return nil, e
	}
	if e = os.MkdirAll(dir, 0700); e != nil {
		return nil, e
	}
	// Canonicalize before locking so aliases within this process use one lock.
	dir, e = filepath.EvalSymlinks(dir)
	if e != nil {
		return nil, e
	}
	lock, e := vfs.Default.Lock(filepath.Join(dir, "node.lock"))
	if e != nil {
		return nil, fmt.Errorf("lock node directory %s: %w", dir, e)
	}
	ctx, cancel := context.WithCancel(parent)
	s := &Service{
		reconstructions: make(chan struct{}, 4),
		dirLock:         lock,
		cfg:             c.P2P,
		net:             net,
		ctx:             ctx,
		cancel:          cancel,
		peers:           map[peer.ID]remote{},
		phase:           Discovering,
		wake:            make(chan struct{}, 1),
		downloads:       make(chan struct{}, c.P2P.MaxConcurrentBlockDownloads),
		requests:        make(chan struct{}, c.P2P.MaxConcurrentTxRequests),
		pages:           make(chan struct{}, 32),
		control:         make(chan struct{}, 16),
		bulk:            make(chan struct{}, 4),
		small:           make(chan struct{}, 32),
		pending:         map[identity.Address]*rate.Limiter{},
		relay:           rate.NewLimiter(1<<20, 1<<20),
		seen:            map[p2p.Hash]time.Time{},
	}
	ok := false
	defer func() {
		if !ok {
			err = errors.Join(err, s.Close())
		}
	}()
	s.Ledger, e = ledger.Open(c, net, raw, nil, clock)
	if e != nil {
		return nil, e
	}
	// The database lock also excludes standalone ledger users before identity
	// or peer data is modified.
	key, e := discovery.Identity(dir)
	if e != nil {
		return nil, e
	}
	s.host, e = transport.New(c.P2P, key)
	if e != nil {
		return nil, e
	}
	s.Ledger.SetHistoryFetcher(s.fetch, s.clearHistory)
	s.book, e = discovery.Open(ctx, s.host.Host, dir, net, c.P2P.MaxKnownPeers)
	if e != nil {
		return nil, e
	}
	s.topics, e = gossip.Open(ctx, s.host.Host, net.ChainID, s.allowed, func(c context.Context, id peer.ID, k byte, b []byte) bool {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return false
		}
		s.wg.Add(1)
		s.mu.Unlock()
		defer s.wg.Done()
		return s.validate(c, id, k, b)
	}, s.reportSubscription)
	if e != nil {
		return nil, e
	}
	for _, x := range p2p.Exchanges {
		s.host.SetStreamHandler(lp.ID(x.Protocol), func(st network.Stream) {
			if !s.run(func() { s.handle(st, x) }) {
				st.Reset()
			}
		})
	}
	s.host.Network().Notify(&network.NotifyBundle{
		ConnectedF: func(_ network.Network, c network.Conn) {
			s.run(func() {
				if c.Stat().Direction == network.DirOutbound {
					s.status(c.RemotePeer())
				}
				select {
				case <-ctx.Done():
				case <-time.After(10 * time.Second):
					if !s.allowed(c.RemotePeer()) {
						c.Close()
					}
				}
			})
		},
		DisconnectedF: func(n network.Network, c network.Conn) {
			s.host.Guard.Remove(c)
			if len(n.ConnsToPeer(c.RemotePeer())) == 0 {
				s.mu.Lock()
				delete(s.peers, c.RemotePeer())
				s.signal()
				if len(s.peers) == 0 && !s.closed {
					s.phase = Offline
					s.progress = Progress{}
					s.tips = nil
					s.lastPool = time.Time{}
				}
				s.mu.Unlock()
			}
		},
	})
	for _, prefix := range []string{"/ip4/0.0.0.0", "/ip6/::"} {
		for _, suffix := range []string{"/udp/%d/quic-v1", "/tcp/%d"} {
			a, e := ma.NewMultiaddr(prefix + fmt.Sprintf(suffix, c.P2P.Port))
			if e != nil {
				return nil, e
			}
			if e = s.host.Network().Listen(a); e != nil && prefix == "/ip4/0.0.0.0" {
				return nil, e
			}
		}
	}
	// A direct ledger shutdown must also unblock service-owned downloads.
	s.run(func() {
		select {
		case <-s.Ledger.Stopping():
			s.cancel()
		case <-s.ctx.Done():
		}
	})
	s.run(s.loop)
	if e = ctx.Err(); e != nil {
		return nil, e
	}
	ok = true
	return s, nil
}
func (s *Service) run(f func()) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.runLocked(f)
}

// runLocked registers work under the same lock used by Close.
func (s *Service) runLocked(f func()) bool {
	if s.closed || s.ctx.Err() != nil {
		return false
	}
	s.wg.Add(1)
	go func() { defer s.wg.Done(); f() }()
	return true
}
func (s *Service) Close() error {
	s.once.Do(func() {
		s.mu.Lock()
		s.closed = true
		s.branches = nil
		s.history = nil
		s.phase = Stopping
		if s.Ledger != nil {
			s.Ledger.BeginClose()
		}
		s.mu.Unlock()
		s.cancel()
		s.topics.Wait()
		if s.book != nil {
			s.closeErr = s.book.DHT.Close()
		}
		if s.host != nil {
			s.closeErr = errors.Join(s.closeErr, s.host.Close())
		}
		s.wg.Wait()
		if s.book != nil {
			s.closeErr = errors.Join(s.closeErr, s.book.Save())
		}
		if s.Ledger != nil {
			s.closeErr = errors.Join(s.closeErr, s.Ledger.Close())
		}
		if s.dirLock != nil {
			s.closeErr = errors.Join(s.closeErr, s.dirLock.Close())
		}
	})
	return s.closeErr
}
func (s *Service) State() State { s.mu.Lock(); defer s.mu.Unlock(); return s.phase }
func (s *Service) set(st State) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed {
		if len(s.peers) == 0 {
			st = Offline
		}
		s.phase = st
		if st == Offline {
			s.tips = nil
			s.progress = Progress{}
		}
	}
}
func (s *Service) allowed(id peer.ID) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.peers[id]
	return ok && !s.closed
}
func (s *Service) signal() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}
func (s *Service) register(id peer.ID, st p2p.Status) bool {
	if st.Chain != s.net.ChainID || st.Genesis != s.net.GenesisBlockHash {
		return false
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return false
	}
	r, exists := s.peers[id]
	r.id = id
	available := !exists || r.status.Earliest > st.Earliest || r.status.Height < st.Height
	if available || r.status.Tip != st.Tip {
		r.changed = time.Now()
		if s.phase != SyncingBlocks {
			s.phase = SyncingHeaders
		}
	}
	r.status = st
	s.peers[id] = r
	wakeHistory := available && (len(s.history) != 0 || errors.Is(s.processErr, ledger.ErrHistoryPending))
	s.mu.Unlock()
	if available {
		s.Ledger.WakeHistory()
		if wakeHistory {
			s.historyReady.Store(true)
		}
	}
	s.book.Remember(s.host.Peerstore().PeerInfo(id))
	s.signal()
	return true
}
func (s *Service) status(id peer.ID) {
	b, done, e := s.host.Request(s.ctx, id, p2p.MessageStatus, s.Ledger.NetworkStatus().Bytes())
	if e != nil {
		if !s.allowed(id) || errors.Is(e, transport.RemoteError(p2p.ErrorIncompatibleNetwork)) {
			s.host.Network().ClosePeer(id)
		}
		return
	}
	defer done()
	st, e := p2p.ParseStatus(b)
	if e != nil || !s.register(id, st) {
		s.host.Network().ClosePeer(id)
	}
}
func (s *Service) ranked() []remote {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.rankedLocked(false)
}

// History rotation needs a stable tie break even when peers have no RTT yet.
func (s *Service) rankedLocked(history bool) []remote {
	list := make([]remote, 0, len(s.peers))
	for _, r := range s.peers {
		list = append(list, r)
	}
	sort.Slice(list, func(i, j int) bool {
		a, b := list[i], list[j]
		if x := bytes.Compare(a.status.Work[:], b.status.Work[:]); x != 0 {
			return x > 0
		}
		if a.status.Height != b.status.Height {
			return a.status.Height > b.status.Height
		}
		if a.status.Earliest != b.status.Earliest {
			return a.status.Earliest < b.status.Earliest
		}
		if !history || a.latency != b.latency {
			return a.latency < b.latency
		}
		return a.id < b.id
	})
	return list
}
func (s *Service) ping(id peer.ID) {
	ctx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
	defer cancel()
	result, ok := <-ping.Ping(ctx, s.host.Host, id)
	s.mu.Lock()
	r, exists := s.peers[id]
	if exists {
		if !ok || result.Error != nil {
			r.failures++
		} else {
			r.failures = 0
			r.latency = result.RTT
			r.latencyMeasured = true
		}
		s.peers[id] = r
	}
	s.mu.Unlock()
	if r.failures >= 3 {
		s.host.Network().ClosePeer(id)
	}
}
func (s *Service) processPending(periodic bool) {
	if !s.processing.CompareAndSwap(false, true) {
		return
	}
	s.historyReady.Store(false)
	s.run(func() {
		defer func() {
			s.processing.Store(false)
			if s.historyReady.Load() {
				s.signal()
			}
		}()
		err := s.Ledger.Process()
		s.mu.Lock()
		recovered := s.processErr != nil && err == nil
		s.processErr = err
		s.mu.Unlock()
		if recovered || err != nil && periodic {
			s.signal()
		}
	})
}

func (s *Service) loop() {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	previous := s.Ledger.View().Tip()
	activation := s.Ledger.HasPendingActivation()
	dial := func() {
		if s.dialing.CompareAndSwap(false, true) {
			s.run(func() { defer s.dialing.Store(false); s.book.Dial(s.ctx, s.host.Host, s.cfg.MaxOutbound) })
		}
	}
	dial()
	s.syncEvents(tick.C, s.synchronize, func(i int) {
		if (i+1)%5 == 0 {
			dial()
		}
		s.processPending(i%5 == 0)
		current := s.Ledger.View().Tip()
		pending := s.Ledger.HasPendingActivation()
		if previous != current || activation != pending || s.retryDue(time.Now()) {
			s.signal()
		}
		activation = pending
		if (i+1)%30 == 0 || previous != current {
			for _, id := range s.host.Network().Peers() {
				if (i+1)%30 == 0 {
					s.run(func() { s.ping(id) })
				}
				if (i+1)%60 == 0 || previous != current {
					s.run(func() { s.status(id) })
				}
			}
			previous = current
		}
		if (i+1)%s.cfg.MempoolSyncIntervalSeconds == 0 && s.cfg.MempoolSync {
			s.signal()
		}
		if (i+1)%60 == 0 {
			s.mu.Lock()
			for id, turn := range s.history {
				if time.Since(turn.at) >= tipLifetime {
					delete(s.history, id)
				}
			}
			s.mu.Unlock()
			s.host.Guard.Sweep()
			if s.saving.CompareAndSwap(false, true) {
				s.run(func() {
					defer s.saving.Store(false)
					err := s.book.Save()
					s.mu.Lock()
					s.saveErr = err
					s.mu.Unlock()
				})
			}
			s.signal()
		}
	})
}

func (s *Service) reportSubscription(k byte, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.ctx.Err() != nil {
		return
	}
	switch k {
	case p2p.MessageTx:
		s.subscriptionErr[0] = err
	case p2p.MessageCompactBlock:
		s.subscriptionErr[1] = err
	}
}

func (s *Service) MaintenanceError() error {
	s.mu.Lock()
	subs := s.subscriptionErr
	pending, save, syncErr, relay := s.processErr, s.saveErr, s.progress.Err, s.relayErr
	s.mu.Unlock()
	return errors.Join(subs[0], subs[1], pending, save, syncErr, relay, s.Ledger.MaintenanceError())
}
