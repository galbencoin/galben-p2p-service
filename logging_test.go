// Log messages for state changes and peers.

package service

import (
	"bytes"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"galben.org/node/internal/block"
	"galben.org/node/internal/genesis"
	"galben.org/node/internal/identity"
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
	waitFor(t, "height log", func() bool { return strings.Contains(logs.String(), "Chain tip changed") })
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
