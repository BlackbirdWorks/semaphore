package corehttp_test

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
)

// pendingSets is more flag sets than any queue bound the lanes once had.
const pendingSets = 1100

// tally records, per flag set, the newest snapshot that a service was told, and blocks every delivery until its gate
// opens: a service that is far behind.
type tally struct {
	gate     chan struct{}
	entered  chan struct{}
	done     chan struct{}
	seen     map[string]uint64
	enterOne sync.Once
	mu       sync.Mutex
	told     int
}

func newTally() *tally {
	return &tally{
		gate: make(chan struct{}), entered: make(chan struct{}), done: make(chan struct{}),
		seen: map[string]uint64{},
	}
}

func (g *tally) record(name string, snapshot uint64) {
	g.enterOne.Do(func() { close(g.entered) })

	<-g.gate

	g.mu.Lock()
	defer g.mu.Unlock()

	g.seen[name] = snapshot

	g.told++
	if g.told == pendingSets {
		close(g.done)
	}
}

type tallySSE struct {
	stream.SSEService

	*tally
}

func (s tallySSE) BroadcastConfigChange(name string, config stream.ConfigIdentity) error {
	s.record(name, config.Snapshot)

	return nil
}

func (tallySSE) Close(context.Context) error { return nil }

type tallyWebsocket struct {
	stream.WebsocketService

	*tally
}

func (w tallyWebsocket) BroadcastChange(name string, snapshot uint64, _ notifier.DiffCache) {
	w.record(name, snapshot)
}

func (tallyWebsocket) WaitIdle(context.Context) error { return nil }
func (tallyWebsocket) Close(context.Context) error    { return nil }

// idleSSE and idleWebsocket take every delivery and keep none.
type idleSSE struct{ stream.SSEService }

func (idleSSE) BroadcastConfigChange(string, stream.ConfigIdentity) error { return nil }
func (idleSSE) Close(context.Context) error                               { return nil }

type idleWebsocket struct{ stream.WebsocketService }

func (idleWebsocket) BroadcastChange(string, uint64, notifier.DiffCache) {}
func (idleWebsocket) WaitIdle(context.Context) error                     { return nil }
func (idleWebsocket) Close(context.Context) error                        { return nil }

// TestStreams_EveryFlagSetIsToldItsNewestState: while a worker is blocked, more flag sets change than any fixed bound,
// some of them twice; when the worker resumes, every flag set is told once with its newest state.
func TestStreams_EveryFlagSetIsToldItsNewestState(t *testing.T) {
	t.Parallel()

	tests := []struct {
		build func(held *tally) *corehttp.StreamsConfig
		name  string
	}{
		{
			name: "sse",
			build: func(held *tally) *corehttp.StreamsConfig {
				return &corehttp.StreamsConfig{SSE: tallySSE{tally: held}, Websocket: idleWebsocket{}}
			},
		},
		{
			name: "websocket",
			build: func(held *tally) *corehttp.StreamsConfig {
				return &corehttp.StreamsConfig{Websocket: tallyWebsocket{tally: held}, SSE: idleSSE{}}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			held := newTally()
			cfg := tt.build(held)
			cfg.Label = "pending-" + tt.name
			streams := corehttp.NewStreamsWith(cfg)

			t.Cleanup(func() { closeStreams(t, streams) })

			flag := &flagdef.InternalFlag{}
			change := func(set string, snapshot uint64) flagruntime.Change {
				out := added(set, "f", flag)
				out.Snapshot = snapshot

				return out
			}

			// the first change reaches the blocked worker; the others wait
			streams.Broadcast(change("set-0000", 1))
			recv(t, held.entered, "the worker to take the first change")

			snapshot := uint64(1)

			for i := 1; i < pendingSets; i++ {
				snapshot++
				streams.Broadcast(change(fmt.Sprintf("set-%04d", i), snapshot))
			}

			// the sets change again while they wait: the newest state is the one that counts
			newest := map[string]uint64{}

			for i := 1; i < pendingSets; i += 2 {
				snapshot++
				set := fmt.Sprintf("set-%04d", i)
				newest[set] = snapshot

				streams.Broadcast(change(set, snapshot))
			}

			close(held.gate)
			recv(t, held.done, "every flag set to be told")

			held.mu.Lock()
			defer held.mu.Unlock()

			require.Len(t, held.seen, pendingSets)
			assert.Zero(t, streams.Dropped())

			for set, want := range newest {
				assert.Equal(t, want, held.seen[set], "%s was told a stale state", set)
			}
		})
	}
}
