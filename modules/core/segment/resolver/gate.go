package resolver

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

// gateQuiet ends the refusals of a [Gate]: they are over once a call starts this long after the last one. Under a
// steady overload calls start and are refused in turn, which is one state, told once.
const gateQuiet = 10 * time.Second

// Gate caps the calls of lookups to the store that run at once. One gate is shared by the resolvers of one
// connection (see [Options.Gate]). Nothing waits at it: the lookups that would need a call over the cap are Unknown
// with [ErrOverLimit]. It is safe for concurrent use. A nil gate is no cap.
type Gate struct {
	refusedAt  time.Time
	connection string
	mu         sync.Mutex
	limit      int
	running    int
	refusing   bool
}

// NewGate returns the gate of the connection with the name, which lets limit calls run at once. It returns nil, no
// cap, when limit is 0 or less.
func NewGate(connection string, limit int) *Gate {
	if limit <= 0 {
		return nil
	}

	return &Gate{connection: connection, limit: limit}
}

// enter calls send only while a place is free, and takes the place when send reports that a call is made: one step,
// so that a place is only ever held by a call that is sent, which gives it back with release. It reports false, and
// does not call send, when every place is taken. A nil gate only calls send. send runs under the lock of the gate.
func (g *Gate) enter(send func() bool) bool {
	if g == nil {
		send()

		return true
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	if g.running >= g.limit {
		return false
	}

	if send() {
		g.running++
	}

	return true
}

func (g *Gate) release() {
	g.mu.Lock()
	defer g.mu.Unlock()

	g.running--
}

// refused notes a call that got no place: the first one since the refusals were over is told.
func (g *Gate) refused(ctx context.Context, now time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()

	g.refusedAt = now

	if g.refusing {
		return
	}

	g.refusing = true

	logctx.From(ctx).LogAttrs(ctx, slog.LevelWarn,
		"segment lookups are over the concurrency limit of the connection: the excess is not sent to the store and "+
			"follows the onError of its segment",
		slog.String("connection", g.connection), slog.Int("limit", g.limit))
}

// started notes a call that goes to the store: the first one a quiet period after the last refusal ends them.
func (g *Gate) started(ctx context.Context, now time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()

	if !g.refusing || now.Sub(g.refusedAt) < gateQuiet {
		return
	}

	g.refusing = false

	logctx.From(ctx).LogAttrs(ctx, slog.LevelInfo,
		"segment lookups are within the concurrency limit of the connection again",
		slog.String("connection", g.connection), slog.Int("limit", g.limit))
}
