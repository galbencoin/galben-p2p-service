// Percentage, speed and remaining time of the synchronization.

package service

import (
	"testing"
	"time"

	"galben.org/node/internal/p2p"
	"github.com/libp2p/go-libp2p/core/peer"
)

// want compares an estimate, where a negative number means an unknown value.
func (e SyncEstimate) expect(t *testing.T, percent, speed float64, remaining int64) {
	t.Helper()
	same := func(got *float64, want float64) bool {
		return got == nil && want < 0 || got != nil && *got == want
	}
	if !same(e.Percent, percent) || !same(e.BlocksPerSecond, speed) ||
		(e.RemainingSeconds == nil) != (remaining < 0) || e.RemainingSeconds != nil && int64(*e.RemainingSeconds) != remaining {
		t.Fatal("wrong estimate", text(e.Percent), text(e.BlocksPerSecond), e.RemainingSeconds, "expected", percent, speed, remaining)
	}
}

func text(v *float64) any {
	if v == nil {
		return "null"
	}
	return *v
}

func TestSyncEstimate(t *testing.T) {
	start := time.Now()
	s := &Service{ctx: t.Context()}
	at := func(seconds int) time.Time { return start.Add(time.Duration(seconds) * time.Second) }
	progress := func(height uint64) Progress { return Progress{ValidatedHeight: height, TargetHeight: 10_000} }

	for _, state := range []State{Offline, Discovering, PartialCoverage, Stopping} {
		s.estimate(state, false, progress(5_000), start).expect(t, -1, -1, -1)
	}
	// A synchronized node has nothing to measure, whatever its state.
	for _, state := range []State{Synced, SyncingHeaders, SyncingBlocks, PartialCoverage} {
		s.estimate(state, true, progress(5_000), start).expect(t, 100, -1, -1)
	}

	// Without a target, only the announcements of the peers are left.
	s.estimate(SyncingHeaders, false, Progress{LocalHeight: 40}, start).expect(t, -1, -1, -1)
	s.peers = map[peer.ID]remote{"a": {status: p2p.Status{Height: 50}}, "b": {status: p2p.Status{Height: 160}}}
	s.estimate(SyncingHeaders, false, Progress{LocalHeight: 40}, start).expect(t, 25, -1, -1)

	// 20 blocks per second, measured several times per second.
	for i := range 101 {
		s.measureSync(progress(1_000+uint64(i)*5), start.Add(time.Duration(i)*250*time.Millisecond))
		if i == 8 {
			s.estimate(SyncingBlocks, false, progress(1_040), at(2)).expect(t, 10.4, -1, -1)
		}
	}
	s.estimate(SyncingBlocks, false, progress(1_500), at(25)).expect(t, 15, 20, 425)
	// The speed is that of the last minute, not the average since the start.
	for i := range 100 {
		s.measureSync(progress(1_500+uint64(i+1)*100), at(26+i))
	}
	if n := len(s.meter.samples); n > 62 {
		t.Fatal("too many samples", n)
	}
	s.estimate(SyncingBlocks, false, Progress{ValidatedHeight: 11_500, TargetHeight: 20_000}, at(125)).expect(t, 57.5, 100, 85)

	// A stopped download loses speed until it has none.
	stopped := Progress{ValidatedHeight: 11_500, TargetHeight: 20_000}
	s.estimate(SyncingBlocks, false, stopped, at(155)).expect(t, 57.5, 50, 170)
	s.estimate(SyncingBlocks, false, stopped, at(185)).expect(t, 57.5, 0, -1)
	s.estimate(SyncingBlocks, false, stopped, at(1_000)).expect(t, 57.5, 0, -1)

	// Every block is here, but the announcements decide when the work has ended.
	s.estimate(SyncingBlocks, false, Progress{ValidatedHeight: 20_000, TargetHeight: 20_000}, at(125)).expect(t, 99.99, 100, -1)
	s.finishSync(Synced)
	s.estimate(Synced, true, Progress{ValidatedHeight: 20_000}, at(126)).expect(t, 100, -1, -1)
}
