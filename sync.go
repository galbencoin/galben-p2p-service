package service

import (
	"context"
	"errors"
	"sync"
	"time"

	"galben.org/node/internal/block"
	"galben.org/node/internal/ledger"
	"galben.org/node/internal/p2p"
	chainsync "galben.org/node/internal/p2p/sync"
	"galben.org/node/internal/storage/disk"
	"github.com/libp2p/go-libp2p/core/peer"
)

const tipLifetime = 15 * time.Minute

type tipRecord struct {
	Progress
	base             p2p.Hash
	checked, expires time.Time
	delay            time.Duration
}

func (t tipRecord) due(now time.Time) bool {
	return !now.Before(t.expires) || !t.NextRetry.IsZero() && !now.Before(t.NextRetry)
}

func (s *Service) retryDue(now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, t := range s.tips {
		if t.due(now) {
			return true
		}
	}
	return false
}

func (t tipRecord) reusable(now time.Time, base p2p.Hash, list []remote) bool {
	if t.checked.IsZero() || t.base != base || t.due(now) {
		return false
	}
	if t.Err != nil {
		for _, r := range list {
			if !r.changed.After(t.checked) {
				continue
			}
			canServe := r.status.Earliest <= t.TargetHeight && r.status.Height >= t.TargetHeight
			if r.status.Tip == t.Target || t.State == BetterPending || t.Dependency != t.Target || canServe {
				return false
			}
		}
	}
	return true
}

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

// Keep one record per connected tip. Only local comparison can establish
// that an alternative needs activation, regardless of advertised work.
func (s *Service) synchronize() {
	start := time.Now()
	list := s.ranked()
	if len(list) == 0 {
		s.mu.Lock()
		if !s.closed && len(s.peers) == 0 {
			s.phase, s.progress, s.tips = Offline, Progress{}, nil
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
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	if len(s.peers) == 0 {
		s.phase, s.progress, s.tips = Offline, Progress{}, nil
		s.mu.Unlock()
		return
	}
	s.tips = make(map[p2p.Hash]tipRecord)
	s.phase = Synced
	s.progress = Progress{ValidatedHeight: current.Height(), LocalHeight: current.Height()}
	var matched []remote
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
	if current != base || s.Ledger.View() != current {
		s.signal()
		if s.phase != SyncingBlocks {
			s.phase = SyncingHeaders
		}
	}
	if s.Ledger.HasPendingActivation() {
		s.phase = SyncingBlocks
	}
	phase := s.phase
	s.mu.Unlock()
	if phase == PartialCoverage {
		list = matched
	}
	if s.cfg.MempoolSync && (phase == Synced || phase == PartialCoverage) && len(list) != 0 {
		s.run(func() { s.syncPool(list) })
	}
}

func (s *Service) checkTip(t *tipRecord, r remote, list []remote) {
	id := r.status.Tip
	t.Progress = Progress{Target: id, TargetHeight: r.status.Height, ValidatedHeight: t.ValidatedHeight, Dependency: id, State: Announced, LocalHeight: s.Ledger.View().Height()}
	s.reportTip(t.Progress)
	c, err := s.Ledger.CompareTip(id)
	if errors.Is(err, disk.ErrMissing) && !c.Known {
		log := &sourceLog{seen: make(map[peer.ID]bool)}
		ctx := context.WithValue(s.ctx, sourceKey{}, log)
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
	t.ValidatedHeight = max(t.ValidatedHeight, c.Height)
	if err != nil {
		if c.Better {
			t.State = BetterPending
		} else if c.Known {
			t.State = NotBetter
		}
		t.failed(time.Now(), err)
		return
	}
	t.State, t.Dependency, t.delay = NotBetter, p2p.Hash{}, 0
}

func (s *Service) reportTip(p Progress) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed && len(s.peers) != 0 {
		s.progress = p
	}
}

func (s *Service) follow(ctx context.Context, r remote, list []remote, progress *Progress) error {
	cursor := s.Ledger.Branch()
	var last p2p.Hash
	var height uint64
	for s.allowed(r.id) && s.ctx.Err() == nil {
		s.mu.Lock()
		current, ok := s.peers[r.id]
		s.mu.Unlock()
		if !ok || current.status.Tip != r.status.Tip {
			return ErrNoSource
		}
		progress.Dependency = r.status.Tip
		loc := chainsync.Locator(s.Ledger.View(), s.cfg.MaxPendingHeaders)
		if last != (p2p.Hash{}) {
			loc.Hashes = []p2p.Hash{last, s.net.GenesisBlockHash}
		}
		loc.Stop = r.status.Tip
		anchors := map[p2p.Hash]uint64{}
		for _, id := range loc.Hashes {
			rec, e := s.Ledger.Record(id)
			if e != nil {
				progress.Dependency = id
				return e
			}
			anchors[id] = rec.Header.Height
		}
		raw, free, e := s.blockRequest(ctx, r.id, p2p.MessageGetHeaders, loc.Bytes())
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
			return ErrNoSource
		}
		hashes, e := chainsync.Check(headers, anchors, s.net.GenesisBlockHash)
		if e != nil || headers[len(headers)-1].Height > r.status.Height {
			s.host.Fault(r.id, 30)
			return p2p.ErrInvalid
		}
		if height != 0 && headers[0].PreviousBlockHash != last {
			return ErrNoSource
		}
		s.set(SyncingBlocks)
		if err := s.download(ctx, cursor, r, list, headers, hashes, progress); err != nil {
			return err
		}
		last = hashes[len(hashes)-1]
		height = headers[len(headers)-1].Height
		if last == r.status.Tip {
			if height != r.status.Height {
				return p2p.ErrInvalid
			}
			return nil
		}
		if len(headers) < int(loc.Max) {
			return ErrNoSource
		}
	}
	return ErrNoSource
}
func (s *Service) download(ctx context.Context, cursor *ledger.Branch, r remote, list []remote, headers []block.Header, hashes []p2p.Hash, progress *Progress) error {
	parallel := min(s.cfg.MaxConcurrentBlockDownloads, s.cfg.MaxSyncPeers, max(1, s.cfg.MemoryMiB/272))
	for offset := 0; offset < len(hashes); {
		n := min(parallel, len(hashes)-offset)
		frames := make([]frame, n)
		failures := make([]error, n)
		var wg sync.WaitGroup
		for j := range n {
			i := offset + j
			h, id := headers[i].Height, hashes[i]
			var sources []peer.ID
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
			sources = sources[:min(len(sources), s.cfg.MaxSyncPeers)]
			start := i % len(sources)
			sources = append(sources[start:], sources[:start]...)
			wg.Add(1)
			go func() {
				defer wg.Done()
				if r.status.Height-h < 6 {
					frames[j], failures[j] = s.recent(ctx, id, sources)
				} else {
					frames[j], failures[j] = s.full(ctx, id, sources)
				}
			}()
		}
		wg.Wait()
		var failure error
		for i, f := range frames {
			frames[i] = frame{}
			if failure != nil {
				if f.release != nil {
					f.release()
				}
				continue
			}
			id := hashes[offset+i]
			progress.Dependency = id
			s.reportTip(*progress)
			err := failures[i]
			if err == nil {
				err = s.ctx.Err()
			}
			if err == nil {
				err = cursor.Adopt([][]byte{f.raw})
			}
			if err != nil {
				failure = err
			} else {
				progress.ValidatedHeight = max(progress.ValidatedHeight, headers[offset+i].Height)
				progress.Dependency = p2p.Hash{}
				s.reportTip(*progress)
			}
			if f.release != nil {
				f.release()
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
func (s *Service) recoverParents(ctx context.Context, src peer.ID, h block.Header) bool {
	ids := s.sources(src)
	cursor := s.Ledger.Branch()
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
		e = parent.UnmarshalBinary(f.raw[64 : 64+block.HeaderSize])
		path = append(path, f)
		if e != nil || parent.Height != h.Height-1 {
			return false
		}
		h = parent
	}
	for i := len(path) - 1; i >= 0; i-- {
		if ctx.Err() != nil {
			return false
		}
		f := path[i]
		e := cursor.Adopt([][]byte{f.raw})
		f.release()
		path[i] = frame{}
		if e != nil {
			return false
		}
	}
	return true
}
