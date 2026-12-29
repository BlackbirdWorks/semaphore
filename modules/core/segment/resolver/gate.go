package resolver

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
)

// gateQuiet ends the refusals of a [Gate]: they are over once a call starts this long after the last one. Under a
// steady overload calls start and are refused in turn, which is one state, told once.
const gateQuiet = 10 * time.Second

const (
	// gateSilent is no change of state, so no line.
	gateSilent gateLine = iota
	// gateOver is the beginning of the refusals.
	gateOver
	// gateWithin is their end.
	gateWithin
)

// gateLine is the line that a change of state of a [Gate] is due.
type gateLine uint8

// Gate caps the calls of lookups to the store that run at once. One gate is shared by the resolvers of one
// connection (see [Options.Gate]). Nothing waits at it: the lookups that would need a call over the cap are Unknown
// with [ErrOverLimit]. It is safe for concurrent use. A nil gate is no cap.
type Gate struct {
	refusedAt  time.Time
	connection string
	// due holds the lines that are decided and not written yet, in the order of their changes
	due      []gateLine
	mu       sync.Mutex
	limit    int
	running  int
	refusing bool
	// telling is true while one caller writes the lines that are due
	telling bool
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

// refused notes a call that got no place. It returns [gateOver] for the first one since the refusals were over. It
// writes nothing: the line is due, and the caller has it written with no lock held, see tell.
func (g *Gate) refused(now time.Time) gateLine {
	g.mu.Lock()
	defer g.mu.Unlock()

	g.refusedAt = now

	if g.refusing {
		return gateSilent
	}

	g.refusing = true
	g.due = append(g.due, gateOver)

	return gateOver
}

// started notes a call that goes to the store. It returns [gateWithin] when the call ends the refusals: the first one
// a quiet period after the last of them.
func (g *Gate) started(now time.Time) gateLine {
	g.mu.Lock()
	defer g.mu.Unlock()

	if !g.refusing || now.Sub(g.refusedAt) < gateQuiet {
		return gateSilent
	}

	g.refusing = false
	g.due = append(g.due, gateWithin)

	return gateWithin
}

// tell writes the lines that are due, in the order of their changes. One caller writes at a time: another one leaves
// its line to it and does not wait, so a caller that is late cannot write an old state over a newer one. It is called
// with no lock of the gate, of a segment or of the admission held: a slow log writer holds up no lookup that has no
// line, and not the shutdown. Each line is written under a recover of its own, so the caller that claimed the writing
// empties the queue: a panic of lineContext or of the log handler loses that line only.
func (g *Gate) tell(ctx context.Context, lineContext func(context.Context) context.Context) {
	if !g.claim() {
		return
	}

	for line := g.next(); line != gateSilent; line = g.next() {
		panicguard.Run(ctx, "segment concurrency limit line", func() { g.write(lineContext(ctx), line) })
	}
}

// claim makes the caller the one that writes, when there is no other.
func (g *Gate) claim() bool {
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.telling {
		return false
	}

	g.telling = true

	return true
}

// next takes the oldest line that is due. With none it returns [gateSilent] and gives the writing up, in one step: a
// line that becomes due later is written by its own caller.
func (g *Gate) next() gateLine {
	g.mu.Lock()
	defer g.mu.Unlock()

	if len(g.due) == 0 {
		g.telling = false

		return gateSilent
	}

	line := g.due[0]
	g.due = g.due[1:]

	return line
}

func (g *Gate) write(ctx context.Context, line gateLine) {
	switch line {
	case gateOver:
		logctx.From(ctx).LogAttrs(ctx, slog.LevelWarn,
			"segment lookups are over the concurrency limit of the connection: the excess is not sent to the store and "+
				"follows the onError of its segment",
			slog.String("connection", g.connection), slog.Int("limit", g.limit))
	case gateWithin:
		logctx.From(ctx).LogAttrs(ctx, slog.LevelInfo,
			"segment lookups are within the concurrency limit of the connection again",
			slog.String("connection", g.connection), slog.Int("limit", g.limit))
	case gateSilent:
	}
}
