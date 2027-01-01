// Package service owns the P2P host and its ledger. Close stops network work first.
package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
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
	"galben.org/node/internal/storage/disk"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	lp "github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-libp2p/p2p/protocol/ping"
	ma "github.com/multiformats/go-multiaddr"
	"golang.org/x/time/rate"
)

// State is the synchronization state shown to the user.
type State string

// Possible states. The README describes when each one applies.
const (
	Offline         State = "Offline"
	Discovering     State = "Discovering"
	SyncingHeaders  State = "SyncingHeaders"
	SyncingBlocks   State = "SyncingBlocks"
	PartialCoverage State = "PartialCoverage"
	Synced          State = "Synced"
	Stopping        State = "Stopping"
)

// remote is an accepted peer with its last status. The changed field records
// when it announced something that could allow a pending request to be
// retried.
type remote struct {
	id              peer.ID
	status          p2p.Status
	failures        int
	latency         time.Duration
	latencyMeasured bool
	changed         time.Time
}

// TipState describes what is known about a tip announced by a peer.
type TipState string

// States of an announced tip. Only the local ledger can decide the last two.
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

// copy returns a value that does not share the list of sources.
func (p Progress) copy() Progress {
	p.Sources = append([]peer.ID(nil), p.Sources...)
	return p
}

// Service joins the ledger with the network. The mutex protects the table of
// peers, the announced tips and the errors. It is never held while waiting
// for the network or the storage.
//
// The channels that hold struct{} are semaphores: downloads limits full
// blocks, requests limits transactions, pageDownloads limits the pages
// requested from peers, and control, pages, bulk and small limit the requests
// served to them. The wake channel starts a synchronization round. Every
// goroutine is registered in wg, so Close can wait for all of them.
type Service struct {
	outbound                                         outboundLimits
	pageDownloads                                    chan struct{}
	logger, syncLogger                               *slog.Logger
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
	mdns                                             io.Closer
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
	claims                                           claimBudget
	meter                                            syncMeter
	pruneGiB                                         uint64
}

// NormalizeBootstrap validates explicit seeds before the service is opened.
func NormalizeBootstrap(c config.P2P, addresses []string) ([]string, error) {
	return discovery.NormalizeBootstrap(addresses, c.LocalOnly, c.MaxKnownPeers)
}

// ValidateMDNS validates the opt-in LAN discovery policy before opening data.
func ValidateMDNS(c config.P2P, enabled bool) error {
	return discovery.ValidateMDNS(c.LocalOnly, c.ListenAddress, enabled)
}

// OpenWithDiscovery starts the complete service without reporting its advance.
func OpenWithDiscovery(parent context.Context, c config.Config, net protocol.NetworkConfig, raw []byte, clock func() uint64, logger *slog.Logger, addresses []string, mdns bool) (*Service, error) {
	return OpenWithProgress(parent, c, net, raw, clock, logger, addresses, mdns, nil)
}

// StageNetwork is the last stage of an opening, after those of the storage.
const StageNetwork = "starting_network"

// OpenWithProgress starts the complete service. It checks all the settings
// before creating files or opening sockets, and it releases everything if any
// step fails. Cancelling the context also stops a long recovery of the ledger.
func OpenWithProgress(parent context.Context, c config.Config, net protocol.NetworkConfig, raw []byte, clock func() uint64, logger *slog.Logger, addresses []string, mdns bool, progress disk.Progress) (result *Service, err error) {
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
	if c.P2P.LocalOnly && net.Mode != protocol.TestNetwork {
		return nil, errors.New("local-only P2P is available only in testnet")
	}
	if e := net.Validate(); e != nil {
		return nil, e
	}
	if len(addresses) != 0 && net.Mode != protocol.TestNetwork {
		return nil, errors.New("explicit P2P bootstrap is available only in testnet")
	}
	if mdns && net.Mode != protocol.TestNetwork {
		return nil, errors.New("P2P mDNS is available only in testnet")
	}
	if e := ValidateMDNS(c.P2P, mdns); e != nil {
		return nil, e
	}
	seeds, e := NormalizeBootstrap(c.P2P, addresses)
	if e != nil {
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
		pageDownloads:   make(chan struct{}, pageConcurrency(c.P2P.DownloadMiBPerSecond)),
		control:         make(chan struct{}, 16),
		bulk:            make(chan struct{}, 4),
		small:           make(chan struct{}, 32),
		pending:         map[identity.Address]*rate.Limiter{},
		relay:           rate.NewLimiter(1<<20, 1<<20),
		seen:            map[p2p.Hash]time.Time{},
		pruneGiB:        c.PruneGiB,
	}
	if logger != nil {
		s.logger = logger.With("component", "p2p")
		s.syncLogger = logger.With("component", "sync")
	}
	start := time.Now()
	s.log().Info("[p2p-service] Starting P2P service", "port", c.P2P.Port, "local_only", c.P2P.LocalOnly, "mdns", mdns, "bootstrap_seeds", len(seeds), "max_peers", c.P2P.MaxPeers)
	// From here on, Close releases whatever has been opened.
	ok := false
	defer func() {
		if !ok {
			err = errors.Join(err, s.Close())
		}
	}()
	s.Ledger, e = ledger.OpenWithProgress(ctx, c, net, raw, nil, clock, logger, progress)
	if e != nil {
		return nil, e
	}
	if progress != nil {
		progress(StageNetwork, 0, 0)
	}
	// The database lock also excludes standalone ledger users before identity
	// or peer data is modified.
	key, e := discovery.Identity(dir)
	if e != nil {
		return nil, e
	}
	s.host, e = transport.NewWithLogger(c.P2P, key, logger)
	if e != nil {
		return nil, e
	}
	// The ledger requests the bodies that it does not have through this
	// service.
	s.Ledger.SetHistoryFetcher(s.fetch, s.clearHistory)
	s.book, e = discovery.OpenWithBootstrap(ctx, s.host.Host, dir, net, c.P2P.MaxKnownPeers, c.P2P.LocalOnly, logger, seeds)
	if e != nil {
		return nil, e
	}
	// Validation of gossip messages counts as service work, so Close waits
	// for it.
	s.topics, e = gossip.OpenWithLogger(ctx, s.host.Host, net.ChainID, s.allowed, func(c context.Context, id peer.ID, k byte, b []byte) bool {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return false
		}
		s.wg.Add(1)
		s.mu.Unlock()
		defer s.wg.Done()
		return s.validate(c, id, k, b)
	}, s.reportSubscription, logger)
	if e != nil {
		return nil, e
	}
	// Register one stream handler for each request type.
	for _, x := range p2p.Exchanges {
		s.host.SetStreamHandler(lp.ID(x.Protocol), func(st network.Stream) {
			if !s.run(func() { s.handle(st, x) }) {
				st.Reset()
			}
		})
	}
	s.host.Network().Notify(&network.NotifyBundle{
		// The side that dials starts the status exchange. Both sides
		// disconnect a peer that does not complete it in time.
		ConnectedF: func(_ network.Network, c network.Conn) {
			if s.cfg.LocalOnly && s.logger != nil {
				s.logger.Info("[p2p-service] Transport connected", "peer_id", c.RemotePeer().String(), "transport", c.ConnState().Transport)
			} else if s.logger != nil {
				s.logger.Debug("[p2p-service] Transport connected", "peer_id", c.RemotePeer().String(), "transport", c.ConnState().Transport)
			}
			s.run(func() {
				if c.Stat().Direction == network.DirOutbound {
					s.queueStatus(c.RemotePeer(), true, true, s.status)
				}
				select {
				case <-ctx.Done():
				case <-time.After(10 * time.Second):
					if !s.allowed(c.RemotePeer()) {
						s.disconnect(c.RemotePeer(), "status handshake timeout")
						c.Close()
					}
				}
			})
		},
		DisconnectedF: func(n network.Network, c network.Conn) {
			s.host.Guard.Remove(c)
			if len(n.ConnsToPeer(c.RemotePeer())) == 0 {
				s.forget(c.RemotePeer(), "last transport connection closed")
			}
		},
	})
	// Listen with QUIC and TCP on each configured address.
	ips, e := c.P2P.ListenIPs()
	if e != nil {
		return nil, e
	}
	// Listen converts the cause to text, but the host needs to know whether the
	// port is in use. This method does the same for one address.
	listen := func(a ma.Multiaddr) error { return s.host.Network().Listen(a) }
	if n, ok := s.host.Network().(interface{ AddListenAddr(ma.Multiaddr) error }); ok {
		listen = n.AddListenAddr
	}
	for _, ip := range ips {
		family := "/ip6/"
		if ip.Is4() {
			family = "/ip4/"
		}
		prefix := family + ip.String()
		for _, suffix := range []string{"/udp/%d/quic-v1", "/tcp/%d"} {
			a, e := ma.NewMultiaddr(prefix + fmt.Sprintf(suffix, c.P2P.Port))
			if e != nil {
				return nil, e
			}
			if e = listen(a); e != nil {
				// An explicit address and IPv4 are mandatory. IPv6 is
				// optional by default.
				if c.P2P.ListenAddress != "" || ip.Is4() {
					return nil, e
				}
				if s.logger != nil {
					s.logger.Warn("[p2p-service] Optional IPv6 listener unavailable")
				}
			} else {
				s.log().Debug("[p2p-service] Listener opened", "address", a.String())
			}
		}
	}
	if mdns {
		s.mdns, e = s.book.StartMDNS(ctx, s.host.Host, net, c.P2P.Port)
		if e != nil {
			return nil, e
		}
		if s.logger != nil {
			s.logger.Info("[p2p-service] P2P mDNS discovery started")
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
	s.log().Info("[p2p-service] P2P service started", "height", s.Ledger.View().Height(), "duration", time.Since(start).Round(time.Millisecond))
	return s, nil
}

// run starts a goroutine that belongs to the service. It returns false if the
// service is closing.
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

// Close stops the service in order: new work, network, pending work, peer
// book, ledger and directory lock.
func (s *Service) Close() error {
	s.once.Do(func() {
		start := time.Now()
		s.log().Debug("[p2p-service] Stopping P2P service")
		s.mu.Lock()
		s.closed = true
		var cursors []*ledger.Branch
		for _, saved := range s.branches {
			cursors = append(cursors, saved.cursor)
		}
		s.branches = nil
		s.history = nil
		s.setPhaseLocked(Stopping)
		if s.Ledger != nil {
			s.Ledger.BeginClose()
		}
		s.mu.Unlock()
		// Release the branch cursors before the ledger waits for its
		// operations.
		closeBranches(cursors)
		s.cancel()
		s.log().Debug("[p2p-service] Closing", "stage", "network")
		if s.mdns != nil {
			s.closeErr = s.mdns.Close()
		}
		s.topics.Wait()
		if s.book != nil && s.book.DHT != nil {
			s.closeErr = errors.Join(s.closeErr, s.book.DHT.Close())
		}
		if s.host != nil {
			s.closeErr = errors.Join(s.closeErr, s.host.Close())
		}
		s.log().Debug("[p2p-service] Closing", "stage", "tasks")
		s.wg.Wait()
		s.log().Debug("[p2p-service] Closing", "stage", "peer_book")
		if s.book != nil {
			s.closeErr = errors.Join(s.closeErr, s.book.Save())
		}
		s.log().Debug("[p2p-service] Closing", "stage", "ledger")
		if s.Ledger != nil {
			s.closeErr = errors.Join(s.closeErr, s.Ledger.Close())
		}
		if s.dirLock != nil {
			s.closeErr = errors.Join(s.closeErr, s.dirLock.Close())
		}
		s.log().Info("[p2p-service] P2P service stopped", "duration", time.Since(start).Round(time.Millisecond))
	})
	return s.closeErr
}

// set changes the state, or selects Offline if there are no peers.
func (s *Service) set(st State) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed {
		if len(s.peers) == 0 {
			st = Offline
		}
		s.setPhaseLocked(st)
		if st == Offline {
			s.tips = nil
			s.progress = Progress{}
		}
	}
}

// allowed reports whether a peer has completed the status exchange.
func (s *Service) allowed(id peer.ID) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.peers[id]
	return ok && !s.closed
}

// forget removes the accepted status of a peer without connections.
func (s *Service) forget(id peer.ID, reason string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.disconnect(id, reason)
	delete(s.peers, id)
	s.signal()
	if len(s.peers) == 0 && !s.closed {
		s.setPhaseLocked(Offline)
		s.progress = Progress{}
		s.tips = nil
		s.lastPool = time.Time{}
	}
}

// forgetClosed repairs the table if a notification was missed. Transport
// locks are never taken under mu.
func (s *Service) forgetClosed() {
	s.mu.Lock()
	ids := make([]peer.ID, 0, len(s.peers))
	for id := range s.peers {
		ids = append(ids, id)
	}
	s.mu.Unlock()
	for _, id := range ids {
		if len(s.host.Network().ConnsToPeer(id)) == 0 {
			s.forget(id, "no transport connection")
		}
	}
}

// signal requests a synchronization round without blocking. Several requests
// become one.
func (s *Service) signal() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// register accepts a peer with a compatible status, or updates it.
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
	// The peer may be able to supply data that was missing before.
	available := !exists || r.status.Earliest > st.Earliest || r.status.Height < st.Height
	if available || r.status.Tip != st.Tip {
		r.changed = time.Now()
		if s.phase != SyncingBlocks {
			s.setPhaseLocked(SyncingHeaders)
		}
	}
	if s.syncLogger != nil && s.syncLogger.Enabled(s.ctx, levelTrace) && (!exists || r.status.Height != st.Height || r.status.Tip != st.Tip || r.status.Earliest != st.Earliest) {
		s.syncLogger.Log(s.ctx, levelTrace, "[p2p-service] Peer chain announcement", "peer_id", id.String(), "height", st.Height, "earliest", st.Earliest, "tip", fmt.Sprintf("%x", st.Tip[:]))
	}
	r.status = st
	s.peers[id] = r
	if !exists && s.logger != nil {
		s.logger.Info("[p2p-service] Peer accepted", "peer_id", id.String(), "announced_height", st.Height)
	}
	wakeHistory := available && (len(s.history) != 0 || errors.Is(s.processErr, ledger.ErrHistoryPending))
	s.mu.Unlock()
	if available {
		s.Ledger.WakeHistory()
		if wakeHistory {
			s.historyReady.Store(true)
		}
	}
	info := s.host.Peerstore().PeerInfo(id)
	prioritizeOutbound(&info, s.host.Network().ConnsToPeer(id))
	s.book.Remember(info)
	s.signal()
	// The last connection may have closed before the peer was added. The
	// transport drops it before notifying, so a later close still removes it.
	if len(s.host.Network().ConnsToPeer(id)) == 0 {
		s.forget(id, "connection closed during the status exchange")
	}
	return true
}

// prioritizeOutbound puts the address of an active outbound connection first,
// because it is known to work.
func prioritizeOutbound(info *peer.AddrInfo, conns []network.Conn) {
	for _, conn := range conns {
		if conn.Stat().Direction != network.DirOutbound || conn.IsClosed() {
			continue
		}
		addr := conn.RemoteMultiaddr()
		addrs := make([]ma.Multiaddr, 1, len(info.Addrs)+1)
		addrs[0] = addr
		for _, a := range info.Addrs {
			if !a.Equal(addr) {
				addrs = append(addrs, a)
			}
		}
		info.Addrs = addrs
		return
	}
}

// status sends the local status to a peer and registers its answer.
func (s *Service) status(id peer.ID) {
	b, done, e := s.host.Request(s.ctx, id, p2p.MessageStatus, s.Ledger.NetworkStatus().Bytes())
	if e != nil {
		if !s.allowed(id) || errors.Is(e, transport.RemoteError(p2p.ErrorIncompatibleNetwork)) {
			s.disconnect(id, "status request failed or incompatible network")
			s.host.Network().ClosePeer(id)
		}
		return
	}
	defer done()
	st, e := p2p.ParseStatus(b)
	if e != nil || !s.register(id, st) {
		s.disconnect(id, "invalid or incompatible status")
		s.host.Network().ClosePeer(id)
	}
}

// ranked returns the accepted peers, best announced chain first.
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

// ping measures the latency of a peer and disconnects it after three
// failures.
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
	if exists && r.failures == 0 {
		s.log().Debug("[p2p-service] Peer latency measured", "peer_id", id.String(), "latency", r.latency)
	} else if exists {
		s.log().Debug("[p2p-service] Peer ping failed", "peer_id", id.String(), "failures", r.failures)
	}
	if r.failures >= 3 {
		s.disconnect(id, "ping failure limit reached")
		s.host.Network().ClosePeer(id)
	}
}

// processPending runs the periodic work of the ledger. Only one call is
// active at a time.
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
		// A block that arrived before its time was not relayed then.
		for _, id := range s.Ledger.Promoted() {
			s.run(func() { s.announceCanonical(id) })
		}
		s.mu.Lock()
		recovered := s.processErr != nil && err == nil
		if s.logger != nil && err != nil && s.processErr == nil && !errors.Is(err, ledger.ErrHistoryPending) {
			s.logger.Warn("[p2p-service] Pending block processing failed", "cause", cause(err))
		}
		s.processErr = err
		s.mu.Unlock()
		if recovered || err != nil && periodic {
			s.signal()
		}
	})
}

// loop is the main task of the service. It runs periodic work once per second
// and synchronization rounds on request.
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
		// Every 5 seconds: look for outbound peers.
		if (i+1)%5 == 0 {
			dial()
		}
		s.processPending(i%5 == 0)
		view := s.Ledger.View()
		current := view.Tip()
		if previous != current && s.syncLogger != nil {
			s.syncLogger.Info("[p2p-service] Chain tip changed", "height", view.Height(), "tip", hashValue(current))
		}
		s.countClaims(current, time.Now())
		pending := s.Ledger.HasPendingActivation()
		// Something changed that could complete or restart a synchronization.
		if previous != current || activation != pending || s.retryDue(time.Now()) {
			s.signal()
		}
		activation = pending
		// Announce the status every minute and after each tip change.
		announce := (i+1)%60 == 0 || previous != current
		for _, id := range s.host.Network().Peers() {
			if (i+1)%30 == 0 {
				s.run(func() { s.ping(id) })
			}
			s.queueStatus(id, announce, false, s.status)
		}
		previous = current
		if (i+1)%s.cfg.MempoolSyncIntervalSeconds == 0 && s.cfg.MempoolSync {
			s.signal()
		}
		// Every minute: remove expired data and save the peer book.
		if (i+1)%60 == 0 {
			s.logSummary()
			s.mu.Lock()
			for id, turn := range s.history {
				if time.Since(turn.at) >= tipLifetime {
					delete(s.history, id)
				}
			}
			s.mu.Unlock()
			s.host.Guard.Sweep()
			s.outbound.sweep()
			s.forgetClosed()
			if s.saving.CompareAndSwap(false, true) {
				s.run(func() {
					defer s.saving.Store(false)
					err := s.book.Save()
					s.mu.Lock()
					if s.logger != nil && err != nil && s.saveErr == nil {
						s.logger.Warn("[p2p-service] Peer book save failed")
					}
					s.saveErr = err
					s.mu.Unlock()
				})
			}
			s.signal()
		}
	})
}

// reportSubscription records the state of the gossip subscriptions.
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

// MaintenanceError joins the current errors of the service and the ledger.
func (s *Service) MaintenanceError() error {
	s.mu.Lock()
	syncErr, relay := s.progress.Err, s.relayErr
	s.mu.Unlock()
	return errors.Join(s.healthError(), syncErr, relay)
}

// healthError omits remote tips that could not be checked and announcements
// that were not published. Neither affects the active chain.
func (s *Service) healthError() error {
	s.mu.Lock()
	subs := s.subscriptionErr
	pending, save := s.processErr, s.saveErr
	s.mu.Unlock()
	return errors.Join(subs[0], subs[1], pending, save, s.Ledger.MaintenanceError())
}
