// Log messages for state changes and peers.

package service

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"galben.org/node/internal/block"
	"galben.org/node/internal/genesis"
	"galben.org/node/internal/identity"
	"galben.org/node/internal/p2p"
	"galben.org/node/internal/p2p/gossip"
)

type logBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

func TestServiceLogging(t *testing.T) {
	key := must(identity.GenerateKey())
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, key))
	var now atomic.Uint64
	var logs logBuffer
	logger := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	a, b := nodeWithLogger(t, g, &now, logger), node(t, g, &now)
	connect(t, b, a, false)
	waitFor(t, "peer accepted log", func() bool {
		return strings.Contains(logs.String(), "Peer accepted") && strings.Contains(logs.String(), b.host.ID().String())
	})
	waitFor(t, "state changed log", func() bool {
		return strings.Contains(logs.String(), "State changed")
	})
	mine(t, a, key)
	now.Store(block.MinimumBlockInterval)
	if err := a.Ledger.Process(); err != nil {
		t.Fatal(err)
	}
	tip := a.Ledger.View().Tip()
	waitFor(t, "height log", func() bool {
		return strings.Contains(logs.String(), `"msg":"[p2p-service] Chain tip changed","component":"sync","height":1,"tip":"`+hex.EncodeToString(tip[:])+`"`)
	})
	if err := a.host.Network().ClosePeer(b.host.ID()); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "disconnect log", func() bool { return strings.Contains(logs.String(), "last transport connection closed") })
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), "Stopping") {
		t.Fatal(logs.String())
	}
}

func TestSyncLogTransitions(t *testing.T) {
	var logs logBuffer
	logger := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: levelTrace}))
	s := &Service{syncLogger: logger.With("component", "sync"), phase: Discovering}
	for _, phase := range []State{Discovering, Synced, Synced, Offline, Offline, Synced} {
		s.setPhaseLocked(phase)
	}
	if strings.Count(logs.String(), "State changed") != 3 || strings.Count(logs.String(), `"component":"sync"`) != 3 {
		t.Fatal(logs.String())
	}
}

func TestTraceAnnouncement(t *testing.T) {
	g := must(genesis.CreateGenesisBlock(block.ChainID{1}, 0, must(identity.GenerateKey())))
	var now atomic.Uint64
	var logs logBuffer
	logger := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: levelTrace}))
	a, b := nodeWithLogger(t, g, &now, logger), node(t, g, &now)
	connect(t, b, a, false)
	waitFor(t, "initial announcement", func() bool { return a.allowed(b.host.ID()) })
	st := b.Ledger.NetworkStatus()
	for range 3 {
		if !a.register(b.host.ID(), st) {
			t.Fatal("status rejected")
		}
	}
	got := logs.String()
	if strings.Count(got, "Peer chain announcement") != 1 || !strings.Contains(got, `"earliest":0`) || !strings.Contains(got, `"tip":"`) {
		t.Fatal(got)
	}
}

func TestSyncProgressLogging(t *testing.T) {
	var logs logBuffer
	s := &Service{syncLogger: slog.New(slog.NewJSONHandler(&logs, nil)), ctx: t.Context()}
	start := time.Now()
	report := func(seconds, height, target uint64) {
		s.measureSync(Progress{ValidatedHeight: height, LinkedHeight: 1000, TargetHeight: target}, start.Add(time.Duration(seconds)*time.Second))
	}
	report(0, 100, 1100)
	report(9, 190, 1100)
	report(10, 200, 1100)
	report(19, 290, 1100)
	report(20, 350, 1100)
	report(40, 1100, 1100)
	d := json.NewDecoder(strings.NewReader(logs.String()))
	for _, want := range []struct {
		percent, speed float64
		remaining      time.Duration
	}{{18.18, 10, 90 * time.Second}, {31.81, 12.5, time.Minute}} {
		var row struct {
			Msg       string
			Linked    uint64 `json:"linked_height"`
			Percent   float64
			Speed     float64 `json:"blocks_per_second"`
			Remaining time.Duration
		}
		if err := d.Decode(&row); err != nil || row.Msg != "[p2p-service] Synchronization progress" || row.Linked != 1000 ||
			row.Percent != want.percent || row.Speed != want.speed || row.Remaining != want.remaining {
			t.Fatal(row, err)
		}
	}
	if d.More() {
		t.Fatal("unexpected message", logs.String())
	}
	s.finishSync(Synced)
	if !strings.Contains(logs.String(), `"[p2p-service] Synchronization completed","height":1100,"blocks":1000`) || !s.meter.start.IsZero() {
		t.Fatal(logs.String())
	}
	// A new block of the active chain is only a debug message.
	start = time.Now()
	report(0, 1100, 1101)
	report(0, 1101, 1101)
	s.finishSync(Synced)
	if strings.Count(logs.String(), "Synchronization completed") != 1 {
		t.Fatal(logs.String())
	}
}

func TestRelayLogging(t *testing.T) {
	var logs logBuffer
	s := &Service{logger: slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))}
	s.logRelay(p2p.ID{1}, true, nil)
	s.logRelay(p2p.ID{1}, true, ErrRelayDeferred)
	if strings.Contains(logs.String(), "tx_id") {
		t.Fatal("own transaction identified", logs.String())
	}
	s.logRelay(p2p.ID{2}, false, nil)
	if !strings.Contains(logs.String(), `"tx_id":"02`) {
		t.Fatal(logs.String())
	}
}

func TestRelayCause(t *testing.T) {
	for want, err := range map[string]error{
		"no_gossip_peers": errors.Join(gossip.ErrNoPeers, context.DeadlineExceeded),
		"timeout":         context.DeadlineExceeded,
		"memory_budget":   p2p.ErrBusy,
	} {
		if got := RelayCause(err); got != want {
			t.Fatal(got, want)
		}
	}
}
