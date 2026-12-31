package service

import (
	"context"
	"errors"
	"fmt"
	"runtime/trace"
	"sync"
	"time"

	"galben.org/node/internal/block"
	"galben.org/node/internal/config"
	"galben.org/node/internal/ledger"
	"galben.org/node/internal/p2p"
	chainsync "galben.org/node/internal/p2p/sync"
	"galben.org/node/internal/storage/disk"
	"github.com/libp2p/go-libp2p/core/peer"
)

// tipLifetime is how long the result of a check or a paused branch is kept.
const tipLifetime = 15 * time.Minute

// maxPausedBranches limits the validated states kept in memory.
const maxPausedBranches = 2

// A paused cursor owns its base and validated view, never network buffers.
// Header progress is diagnostic only and cannot advance the locator.
type branchProgress struct {
	cursor *ledger.Branch
	linked p2p.Hash
	height uint64
	until  time.Time
}

// The caller holds mu and closes the expired cursors after releasing it.
func (s *Service) expireBranches(now time.Time) (expired []*ledger.Branch) {
	for id, saved := range s.branches {
		if !now.Before(saved.until) {
			delete(s.branches, id)
			expired = append(expired, saved.cursor)
		}
	}
	return expired
}

// Closing a cursor waits for the store, so it never runs under mu.
func closeBranches(cursors []*ledger.Branch) {
	for _, c := range cursors {
		c.Close()
	}
}

// The caller owns the returned cursor and must pause or close it.
func (s *Service) takeBranch(id p2p.Hash) branchProgress {
	s.mu.Lock()
	expired := s.expireBranches(time.Now())
	saved := s.branches[id]
	delete(s.branches, id)
	s.mu.Unlock()
	closeBranches(expired)
	return saved
}

// pauseBranch saves a cursor so that the next attempt continues from there.
// If there are too many, it closes the oldest one.
func (s *Service) pauseBranch(id p2p.Hash, saved branchProgress) {
	var closing []*ledger.Branch
	defer func() { closeBranches(closing) }()
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	if s.closed || !now.Before(saved.until) {
		closing = append(closing, saved.cursor)
		return
	}
	closing = s.expireBranches(now)
	if s.branches == nil {
		s.branches = make(map[p2p.Hash]branchProgress)
	}
	s.branches[id] = saved
	if len(s.branches) > maxPausedBranches {
		oldest := id
		for tip, entry := range s.branches {
			if entry.until.Before(s.branches[oldest].until) {
				oldest = tip
			}
		}
		closing = append(closing, s.branches[oldest].cursor)
		delete(s.branches, oldest)
	}
}

// tipRecord holds the result of checking an announced tip and its next retry.
type tipRecord struct {
	Progress
	base             p2p.Hash
	checked, expires time.Time
	delay            time.Duration
}

// due reports whether the record has expired or must be retried.
func (t tipRecord) due(now time.Time) bool {
	return !now.Before(t.expires) || !t.NextRetry.IsZero() && !now.Before(t.NextRetry)
}

// retryDue reports whether any tip needs another attempt.
func (s *Service) retryDue(now time.Time) bool {
	var expired []*ledger.Branch
	defer func() { closeBranches(expired) }()
	s.mu.Lock()
	defer s.mu.Unlock()
	expired = s.expireBranches(now)
	for _, t := range s.tips {
		if t.due(now) {
			return true
		}
	}
	return false
}

// reusable reports whether the previous result still applies, which avoids
// checking the same tip again in every round.
func (t tipRecord) reusable(now time.Time, base p2p.Hash, list []remote) bool {
	if t.checked.IsZero() || t.base != base || t.due(now) {
		return false
	}
	if t.Err != nil {
		for _, r := range list {
			if !r.changed.After(t.checked) {
				continue
			}
			// After a failure, a new announcement can offer the data that was
			// missing.
			canServe := r.status.Earliest <= t.TargetHeight && r.status.Height >= t.TargetHeight
			if r.status.Tip == t.Target || t.State == BetterPending || t.Dependency != t.Target || canServe || errors.Is(t.Err, ledger.ErrHistoryPending) {
				return false
			}
		}
	}
	return true
}

// failed records an error, its sources and the time of the next attempt.
func (t *tipRecord) failed(now time.Time, err error) {
	t.Err = err
	var fetch *fetchError
	if errors.As(err, &fetch) {
		log := sourceLog{seen: make(map[peer.ID]bool)}
		for _, id := range t.Sources {
			log.add(id)
		}
		for _, id := range fetch.sources {
			log.add(id)
		}
		t.Sources = log.ids
	}
	var missing *ledger.DependencyError
	if errors.As(err, &missing) {
		t.Dependency = missing.ID
	}
	if t.Dependency == (p2p.Hash{}) {
		t.Dependency = t.Target
	}
	t.delay = min(time.Minute, max(time.Second, 2*t.delay))
	t.NextRetry = now.Add(t.delay)
}

// Only the event loop changes running and pending. The worker reports
// completion without depending on the loop remaining alive during shutdown.
func (s *Service) syncEvents(ticks <-chan time.Time, synchronize func(), periodic func(int)) {
	done := make(chan struct{})
	running, pending := false, false
	i := 0
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-s.wake:
			if s.historyReady.Load() {
				s.processPending(false)
			}
			if running {
				pending = true
				continue
			}
			running = s.run(func() {
				synchronize()
				select {
				case done <- struct{}{}:
				case <-s.ctx.Done():
				}
			})
		case <-done:
			running = false
			if pending {
				pending = false
				// Merge the repeat with any signal already buffered at completion.
				s.signal()
			}
		case <-ticks:
			periodic(i)
			i++
		}
	}
}

// Keep one record per connected tip. Only local comparison can establish
// that an alternative needs activation, regardless of advertised work.
func (s *Service) synchronize() {
	start := time.Now()
	list := s.ranked()
	if len(list) == 0 {
		s.mu.Lock()
		if !s.closed && len(s.peers) == 0 {
			s.setPhaseLocked(Offline)
			s.progress, s.tips = Progress{}, nil
		}
		s.mu.Unlock()
		return
	}
	s.mu.Lock()
	old := s.tips
	s.mu.Unlock()
	base := s.Ledger.View()
	next := make(map[p2p.Hash]tipRecord)
	for _, r := range list {
		if s.ctx.Err() != nil {
			return
		}
		id := r.status.Tip
		// Peers often announce the same tip. Check each one only once.
		if _, seen := next[id]; seen || id == s.Ledger.View().Tip() {
			continue
		}
		t := old[id]
		if !start.Before(t.expires) {
			t = tipRecord{expires: start.Add(tipLifetime)}
		}
		if !t.reusable(start, base.Tip(), list) {
			t.base, t.checked = base.Tip(), start
			s.checkTip(&t, r, list)
		}
		next[id] = t
	}
	current := s.Ledger.View()
	active := current.Tip()
	delete(next, active)
	// The ledger may read the store, so ask before taking mu.
	pending := s.Ledger.HasPendingActivation()
	s.mu.Lock()
	// Publish the result only if the service is still running.
	if s.closed {
		s.mu.Unlock()
		return
	}
	if len(s.peers) == 0 {
		s.setPhaseLocked(Offline)
		s.progress, s.tips = Progress{}, nil
		s.mu.Unlock()
		return
	}
	s.tips = make(map[p2p.Hash]tipRecord)
	previousPhase := s.phase
	s.phase = Synced
	s.progress = Progress{ValidatedHeight: current.Height(), LocalHeight: current.Height()}
	var matched []remote
	// Classify each peer by the result of its tip.
	for _, p := range s.peers {
		id := p.status.Tip
		if id == active {
			matched = append(matched, p)
			continue
		}
		t, ok := next[id]
		if !ok {
			s.signal()
			t = tipRecord{Progress: Progress{State: Announced, Target: id, TargetHeight: p.status.Height, Dependency: id}}
			if s.phase == Synced {
				s.phase = SyncingHeaders
			}
		}
		t.LocalHeight = current.Height()
		s.tips[id] = t
		if t.Err != nil && (s.progress.Err == nil || t.State == BetterPending) {
			s.progress = t.Progress
			s.phase = PartialCoverage
			if t.State == BetterPending {
				s.phase = SyncingBlocks
			}
		}
	}
	// The active tip changed during the round, so run another one.
	if current != base || s.Ledger.View() != current {
		s.signal()
		if s.phase != SyncingBlocks {
			s.phase = SyncingHeaders
		}
	}
	if pending {
		s.phase = SyncingBlocks
	}
	phase := s.phase
	s.logPhase(previousPhase, phase)
	s.mu.Unlock()
	s.syncLog().Debug("[p2p-service] Synchronization round completed", "state", string(phase), "height", current.Height(), "accepted_peers", len(list), "announced_tips", len(next), "duration", time.Since(start).Round(time.Microsecond))
	if phase == PartialCoverage {
		list = matched
	}
	// Synchronize the mempool only with peers on a known chain.
	if phase == Synced || phase == PartialCoverage {
		s.syncPool(list)
	}
}

// checkTip compares an announced tip with the active chain, downloading its
// branch if it is unknown.
func (s *Service) checkTip(t *tipRecord, r remote, list []remote) {
	id := r.status.Tip
	t.Progress = Progress{Target: id, TargetHeight: r.status.Height, Dependency: id, State: Announced, LocalHeight: s.Ledger.View().Height()}
	s.reportTip(t.Progress)
	c, err := s.Ledger.CompareTip(id)
	if errors.Is(err, disk.ErrMissing) && !c.Known {
		log := &sourceLog{seen: make(map[peer.ID]bool)}
		ctx := context.WithValue(s.ctx, sourceKey{}, log)
		s.syncLog().Debug("[p2p-service] Following an unknown tip", "tip", hashValue(id), "target_height", r.status.Height, "local_height", t.LocalHeight)
		// Try each peer that announces this tip.
		for _, src := range list {
			if src.status.Tip != id {
				continue
			}
			t.TargetHeight = src.status.Height
			err = s.follow(ctx, src, list, &t.Progress)
			if err == nil || s.ctx.Err() != nil {
				break
			}
		}
		t.Sources = log.ids
		// Adoption may have stored a validated tip before publication failed.
		result, compareErr := s.Ledger.CompareTip(id)
		if !errors.Is(compareErr, disk.ErrMissing) || result.Known {
			c, err = result, compareErr
		} else if err == nil {
			err = compareErr
		}
	}
	if c.Known {
		s.takeBranch(id).cursor.Close()
		t.LinkedHeight = c.Height
	}
	t.ValidatedHeight = max(t.ValidatedHeight, c.Height)
	if err != nil {
		if c.Better {
			t.State = BetterPending
		} else if c.Known {
			t.State = NotBetter
		}
		t.failed(time.Now(), err)
		if s.syncLogger != nil {
			s.syncLogger.Debug("[p2p-service] Synchronization retry scheduled", "target_height", t.TargetHeight, "delay", t.delay, "cause", cause(err))
		}
		return
	}
	t.State, t.Dependency, t.delay = NotBetter, p2p.Hash{}, 0
}

// reportTip publishes the progress of the current target.
func (s *Service) reportTip(p Progress) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed && len(s.peers) != 0 {
		s.progress = p
		s.measureSync(p, time.Now())
	}
}

// follow downloads and validates the branch announced by a peer.
func (s *Service) follow(ctx context.Context, r remote, list []remote, progress *Progress) error {
	return s.followWith(ctx, r, list, progress, s.blockRequest, s.fetchBody)
}

// bodyRequest obtains the body of a block from one of the given sources.
type bodyRequest func(context.Context, p2p.Hash, []peer.ID, bool) (frame, error)

// fetchBody uses compact blocks near the tip, where the mempool probably has
// most of the transactions, and full blocks for the rest.
func (s *Service) fetchBody(ctx context.Context, id p2p.Hash, sources []peer.ID, recent bool) (frame, error) {
	if recent {
		return s.recent(ctx, id, sources)
	}
	return s.full(ctx, id, sources)
}

// followWith is follow with replaceable requests. It processes one page of
// headers at a time until it reaches the announced tip.
func (s *Service) followWith(ctx context.Context, r remote, list []remote, progress *Progress, request blockRequester, fetch bodyRequest) (result error) {
	// Continue from the cursor of an earlier attempt if it is still valid.
	saved := s.takeBranch(r.status.Tip)
	var last p2p.Hash
	var height uint64
	var resumed bool
	if saved.cursor != nil {
		last, height, resumed, result = saved.cursor.ResumeChecked()
		if result != nil {
			s.pauseBranch(r.status.Tip, saved)
			return result
		}
	}
	// Start again from the common history with a new cursor.
	reset := func() {
		saved.cursor.Close()
		saved = branchProgress{cursor: s.Ledger.Branch()}
		last, height, resumed = p2p.Hash{}, 0, false
		progress.LinkedHeight, progress.ValidatedHeight = 0, 0
	}
	if !resumed || height >= r.status.Height {
		reset()
	} else {
		progress.LinkedHeight, progress.ValidatedHeight = saved.height, height
	}
	defer func() {
		if result != nil && progress.ValidatedHeight != 0 {
			s.pauseBranch(r.status.Tip, saved)
		} else {
			saved.cursor.Close()
		}
	}()
	for s.allowed(r.id) && s.ctx.Err() == nil {
		if err := ctx.Err(); err != nil {
			return err
		}
		s.mu.Lock()
		current, ok := s.peers[r.id]
		s.mu.Unlock()
		// The peer has moved to another tip.
		if !ok || current.status.Tip != r.status.Tip {
			return ErrNoSource
		}
		progress.Dependency = r.status.Tip
		var loc p2p.Locator
		if last != (p2p.Hash{}) {
			// The previous page already supplied a checked anchor.
			loc.Max = uint16(min(s.cfg.MaxPendingHeaders, p2p.MaxHeadersPerMessage))
			loc.Hashes = []p2p.Hash{last, s.net.GenesisBlockHash}
		} else {
			loc, result = chainsync.Locator(s.Ledger.View(), s.cfg.MaxPendingHeaders)
			if result != nil {
				return result
			}
		}
		loc.Stop = r.status.Tip
		anchors := map[p2p.Hash]uint64{}
		for _, id := range loc.Hashes {
			rec, e := s.Ledger.Record(id)
			if e != nil {
				progress.Dependency = id
				return fmt.Errorf("read locator anchor %x: %w", id, e)
			}
			anchors[id] = rec.Header.Height
		}
		// Request the next page of headers.
		raw, free, e := request(ctx, r.id, p2p.MessageGetHeaders, loc.Bytes())
		if e != nil {
			return e
		}
		headers, e := p2p.ParseHeaders(raw, loc.Max)
		free()
		if e != nil {
			s.host.Fault(r.id, 30)
			return p2p.ErrInvalid
		}
		if len(headers) == 0 {
			if resumed {
				reset()
				continue
			}
			return ErrNoSource
		}
		hashes, e := chainsync.Check(headers, anchors, s.net.GenesisBlockHash)
		if e != nil || headers[len(headers)-1].Height > r.status.Height {
			s.host.Fault(r.id, 30)
			return p2p.ErrInvalid
		}
		// The active chain is already validated. Any other header needs
		// preliminary proof of work before its body is requested.
		view, known := s.Ledger.View(), 0
		for known < len(headers) {
			h, ok := view.Header(headers[known].Height)
			if !ok || h != headers[known] {
				break
			}
			known++
		}
		for i := known; i < len(headers); i++ {
			if (&block.Block{Hash: hashes[i], Header: headers[i]}).CheckPreliminaryPoW(s.net.Consensus) != nil {
				s.host.Fault(r.id, 30)
				return p2p.ErrInvalid
			}
		}
		// The page must continue the previous one.
		if height != 0 && (headers[0].PreviousBlockHash != last || headers[0].Height != height+1) {
			if resumed {
				reset()
				continue
			}
			return ErrNoSource
		}
		resumed = false
		saved.linked = hashes[len(hashes)-1]
		saved.height = headers[len(headers)-1].Height
		progress.LinkedHeight = saved.height
		s.syncLog().Debug("[p2p-service] Headers received", "peer_id", r.id.String(), "headers", len(headers), "new_headers", len(headers)-known, "linked_height", saved.height, "target_height", r.status.Height, "percent", percent(saved.height, r.status.Height))
		if known < len(headers) {
			s.set(SyncingBlocks)
		}
		before := progress.ValidatedHeight
		err := s.download(ctx, saved.cursor, r, list, headers[known:], hashes[known:], progress, fetch)
		if progress.ValidatedHeight > before {
			saved.until = time.Now().Add(tipLifetime)
		}
		if err != nil {
			return err
		}
		last, height = saved.linked, saved.height
		if last == r.status.Tip {
			if height != r.status.Height {
				return p2p.ErrInvalid
			}
			return nil
		}
		// A short page that does not reach the tip means that the peer has no
		// more.
		if len(headers) < int(loc.Max) {
			return ErrNoSource
		}
	}
	return ErrNoSource
}

// consume transfers the permit out of the window. All validation and
// storage reads finish before release, including on cancellation or error.
func (f *frame) consume(ctx context.Context, cursor *ledger.Branch, failure error) error {
	owned := *f
	*f = frame{}
	if owned.release != nil {
		defer owned.release()
	}
	if failure != nil {
		return failure
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Keep adoption synchronous. After a crash only the in-flight extension
	// may need restaging. A durable complete intent can resume on reopen.
	// Prefetched bodies have no such guarantee and may be requested again.
	defer trace.StartRegion(ctx, "history.adopt").End()
	if owned.decoded != nil {
		return cursor.AdoptFrame(owned.decoded)
	}
	return cursor.Adopt([][]byte{owned.raw})
}

// download obtains the bodies of a page and adopts them in order. Requests
// run in parallel, and each group ends before the next one starts.
func (s *Service) download(ctx context.Context, cursor *ledger.Branch, r remote, list []remote, headers []block.Header, hashes []p2p.Hash, progress *Progress, fetch bodyRequest) error {
	parallel := min(s.cfg.MaxConcurrentBlockDownloads, s.cfg.MaxSyncPeers, max(1, s.cfg.MemoryMiB/config.MinTransferMiB))
	for offset := 0; offset < len(hashes); {
		n := min(parallel, len(hashes)-offset)
		frames := make([]frame, n)
		failures := make([]error, n)
		var wg sync.WaitGroup
		for j := range n {
			i := offset + j
			h, id := headers[i].Height, hashes[i]
			if err := ctx.Err(); err != nil {
				failures[j] = err
				continue
			}
			// A pruned or damaged record still has its header. Only a successful body
			// read can replace a request, and it must pass the normal adoption checks.
			raw, err := s.Ledger.Block(id)
			if err == nil {
				if len(raw) < block.FixedSize || len(raw) > block.RulesFor(s.net).MaxBlockSize || p2p.Hash(raw[:block.HashSize]) != id {
					failures[j] = block.ErrHash
					continue
				}
				frames[j].raw = raw
				continue
			}
			if !errors.Is(err, disk.ErrMissing) && !errors.Is(err, disk.ErrDamaged) {
				failures[j] = err
				continue
			}
			var sources []peer.ID
			// Prefer the peer that announced the branch, then others that
			// should have the block.
			for _, p := range list {
				if p.status.Earliest <= h && p.status.Height >= h && p.id != r.id {
					sources = append(sources, p.id)
				}
			}
			if r.status.Earliest <= h {
				sources = append([]peer.ID{r.id}, sources...)
			}
			if len(sources) == 0 {
				failures[j] = ErrNoSource
				continue
			}
			sources = s.outbound.blockSources(sources, i)
			sources = sources[:min(len(sources), s.cfg.MaxSyncPeers)]
			wg.Add(1)
			go func() {
				defer wg.Done()
				frames[j], failures[j] = fetch(ctx, id, sources, r.status.Height-h < 6)
				if frames[j].decoded != nil {
					frames[j].raw = nil
				}
			}()
		}
		wg.Wait()
		var failure error
		// Adopt the group in order. After a failure, only release the rest.
		for i := range frames {
			if failure != nil {
				frames[i].consume(ctx, cursor, failure)
				continue
			}
			progress.Dependency = hashes[offset+i]
			s.reportTip(*progress)
			err := failures[i]
			if err == nil {
				err = s.ctx.Err()
			}
			active, source := s.Ledger.View().Tip(), frames[i].source
			failure = frames[i].consume(ctx, cursor, err)
			s.blame(r.id, source, failure)
			if failure == nil {
				if tip := s.Ledger.View().Tip(); tip != active && tip == hashes[offset+i] {
					s.recordProgress(r.status.Tip, time.Now())
				}
				progress.ValidatedHeight = max(progress.ValidatedHeight, headers[offset+i].Height)
				progress.Dependency = p2p.Hash{}
				s.reportTip(*progress)
			} else {
				s.syncLog().Debug("[p2p-service] Block download or adoption failed", "height", headers[offset+i].Height, "block_id", hashValue(hashes[offset+i]), "peer_id", source.String(), "cause", cause(failure))
			}
		}
		if failure != nil {
			return failure
		}
		offset += n
	}
	return nil
}

// Retain a bounded window of parents. Long gaps use normal header sync.
// recoverParents walks back from an announced block until it reaches a known
// parent, and then adopts the missing blocks from the oldest one.
func (s *Service) recoverParents(ctx context.Context, src peer.ID, h block.Header) bool {
	ids := s.sources(src)
	cursor := s.Ledger.Branch()
	defer cursor.Close()
	var path []frame
	defer func() {
		for _, f := range path {
			if f.release != nil {
				f.release()
			}
		}
	}()
	for {
		if h.Height == 0 || ctx.Err() != nil {
			return false
		}
		id := h.PreviousBlockHash
		if h.Height == 1 && id != s.net.GenesisBlockHash {
			return false
		}
		if rec, e := s.Ledger.Record(id); e == nil {
			if rec.Header.Height != h.Height-1 {
				return false
			}
			break
		}
		if h.Height == 1 || len(path) >= min(128, s.cfg.MaxPendingHeaders) {
			return false
		}

		f, e := s.recent(ctx, id, ids)
		if e != nil {
			return false
		}
		var parent block.Header
		if f.decoded != nil {
			parent = f.decoded.Header()
			f.raw = nil
		} else if len(f.raw) >= block.FixedSize {
			e = parent.UnmarshalBinary(f.raw[block.HashSize : block.HashSize+block.HeaderSize])
		} else {
			e = block.ErrFormat
		}
		path = append(path, f)
		if e != nil || parent.Height != h.Height-1 {
			return false
		}
		// The announced block only proves its own work.
		if (&block.Block{Hash: id, Header: parent}).CheckPreliminaryPoW(s.net.Consensus) != nil {
			s.host.Fault(src, 30)
			return false
		}
		h = parent
	}
	for i := len(path) - 1; i >= 0; i-- {
		if ctx.Err() != nil {
			return false
		}
		source := path[i].source
		if e := path[i].consume(ctx, cursor, nil); e != nil {
			s.blame(src, source, e)
			return false
		}
	}
	s.syncLog().Debug("[p2p-service] Missing parents recovered", "peer_id", src.String(), "blocks", len(path))
	return true
}
