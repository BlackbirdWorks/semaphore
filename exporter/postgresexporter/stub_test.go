package postgresexporter_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/postgresexporter"
)

// The kinds of a [call].
const (
	kindBegin    = "begin"
	kindExec     = "exec"
	kindCommit   = "commit"
	kindRollback = "rollback"
	kindClose    = "close"
)

// testClock is a clock that a test moves by hand, safe for concurrent use.
type testClock struct{ ns atomic.Int64 }

// call is one thing the stub saw: a transaction step, the close, or a statement with its arguments.
type call struct {
	deadline time.Time
	ctxErr   error
	kind     string
	sql      string
	args     []any
	bounded  bool
}

// stub is a [postgresexporter.Querier] that records what it is asked and answers from a script.
type stub struct {
	// beginErr fails Begin; execErr fails the statement whose text contains the key; commitErr fails Commit.
	beginErr  error
	execErr   map[string]error
	execWait  map[string]bool
	commitErr error
	// rollbackErr is the answer of Rollback.
	rollbackErr error
	// panicOn makes the statement whose text contains it panic; afterCommit runs after the first commit.
	panicOn     string
	afterCommit func()
	beforeExec  func()
	// onPrune runs when a delete of expired rows starts (its first statement), before the statement is answered.
	onPrune func()
	calls   []call
	mu      sync.Mutex
}

// now is the one instant of the tests.
func now() time.Time { return time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC) }

func newClock(at time.Time) *testClock {
	c := &testClock{}
	c.ns.Store(at.UnixNano())

	return c
}

func (c *testClock) Now() time.Time { return time.Unix(0, c.ns.Load()).UTC() }

func (c *testClock) Advance(d time.Duration) { c.ns.Add(int64(d)) }

func usageEvent(set, flag string, count int64, lastUsed time.Time) *exporter.UsageEvent {
	return exporter.NewUsageEvent(&exporter.UsageEventParams{
		FlagSet:     set,
		Key:         flag,
		Count:       count,
		LastUsed:    lastUsed,
		WindowStart: lastUsed.Add(-time.Minute),
		WindowEnd:   lastUsed,
	})
}

func (s *stub) Begin(ctx context.Context) (postgresexporter.Tx, error) {
	deadline, bounded := ctx.Deadline()
	s.record(&call{kind: kindBegin, ctxErr: ctx.Err(), deadline: deadline, bounded: bounded})

	if s.beginErr != nil {
		return postgresexporter.Tx{}, s.beginErr
	}

	// as the driver does: a context that is done starts nothing
	if ctx.Err() != nil {
		return postgresexporter.Tx{}, fmt.Errorf("begin: %w", ctx.Err())
	}

	return postgresexporter.Tx{
		Exec: func(execCtx context.Context, sql string, args ...any) error {
			s.record(&call{kind: kindExec, sql: sql, args: args})

			if s.beforeExec != nil {
				s.beforeExec()
			}

			if s.onPrune != nil && strings.Contains(sql, "set_config('statement_timeout'") {
				s.onPrune()
			}

			if s.panicOn != "" && strings.Contains(sql, s.panicOn) {
				panic("stub statement panic")
			}

			if s.waits(sql) {
				<-execCtx.Done()

				return fmt.Errorf("exec wait: %w", execCtx.Err())
			}

			return s.scripted(sql)
		},
		Commit: func(context.Context) error {
			s.record(&call{kind: kindCommit})

			if s.afterCommit != nil && s.commitErr == nil {
				s.afterCommit()
			}

			return s.commitErr
		},
		Rollback: func(ctx context.Context) error {
			_, limited := ctx.Deadline()
			s.record(&call{kind: kindRollback, ctxErr: ctx.Err(), bounded: limited})

			return s.rollbackErr
		},
	}, nil
}

func (s *stub) Close() { s.record(&call{kind: kindClose}) }

// scripted is the error the script has for the statement.
func (s *stub) scripted(sql string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	for part, err := range s.execErr {
		if strings.Contains(sql, part) {
			return err
		}
	}

	return nil
}

func (s *stub) waits(sql string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	for part := range s.execWait {
		if strings.Contains(sql, part) {
			return true
		}
	}

	return false
}

func (s *stub) record(c *call) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.calls = append(s.calls, *c)
}

// seen are the calls so far.
func (s *stub) seen() []call {
	s.mu.Lock()
	defer s.mu.Unlock()

	return append([]call(nil), s.calls...)
}

// kinds are the kinds of the calls.
func (s *stub) kinds() []string {
	seen := s.seen()
	out := make([]string, 0, len(seen))

	for _, c := range seen {
		out = append(out, c.kind)
	}

	return out
}

// statements are the statements run so far.
func (s *stub) statements() []call {
	var out []call

	for _, c := range s.seen() {
		if c.kind == kindExec {
			out = append(out, c)
		}
	}

	return out
}

// render writes the statements as text, one argument array to a line, with the times in UTC and a NULL as NULL.
func render(calls []call) string {
	var out strings.Builder

	for _, c := range calls {
		_, _ = out.WriteString(c.sql + "\n")

		for i, arg := range c.args {
			fmt.Fprintf(&out, "  $%d = %s\n", i+1, renderArg(arg))
		}
	}

	return out.String()
}

func renderArg(arg any) string {
	switch got := arg.(type) {
	case []time.Time:
		parts := make([]string, len(got))
		for i, t := range got {
			parts[i] = t.UTC().Format(time.RFC3339)
		}

		return fmt.Sprint(parts)
	case []*time.Time:
		parts := make([]string, len(got))

		for i, t := range got {
			parts[i] = "NULL"
			if t != nil {
				parts[i] = t.UTC().Format(time.RFC3339)
			}
		}

		return fmt.Sprint(parts)
	case time.Time:
		return got.UTC().Format(time.RFC3339)
	}

	return fmt.Sprint(arg)
}

// dialTo is a Dial that hands out the stub and counts the dials.
func dialTo(s *stub, dials *atomic.Int32) func() (postgresexporter.Querier, error) {
	return func() (postgresexporter.Querier, error) {
		dials.Add(1)

		return s, nil
	}
}
