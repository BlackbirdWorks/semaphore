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

// now is the one instant of the tests.
func now() time.Time { return time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC) }

// testClock is a clock that a test moves by hand, safe for concurrent use.
type testClock struct{ ns atomic.Int64 }

func newClock(at time.Time) *testClock {
	c := &testClock{}
	c.ns.Store(at.UnixNano())

	return c
}

func (c *testClock) Now() time.Time { return time.Unix(0, c.ns.Load()).UTC() }

func (c *testClock) Advance(d time.Duration) { c.ns.Add(int64(d)) }

func usage(set, flag string, count int64, lastUsed time.Time) *exporter.UsageEvent {
	return exporter.NewUsageEvent(set, flag, count, lastUsed, lastUsed.Add(-time.Minute), lastUsed)
}

// call is one thing the stub saw: "begin", "commit", "rollback", "close" or a statement.
type call struct {
	kind string
	sql  string
	args []any
}

// stub is a [postgresexporter.Querier] that records what it is asked and answers from a script.
type stub struct {
	mu    sync.Mutex
	calls []call
	// beginErr fails Begin; execErr fails the statement whose text contains the key; commitErr fails Commit.
	beginErr  error
	execErr   map[string]error
	commitErr error
}

func (s *stub) record(c call) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.calls = append(s.calls, c)
}

// seen are the calls so far.
func (s *stub) seen() []call {
	s.mu.Lock()
	defer s.mu.Unlock()

	return append([]call(nil), s.calls...)
}

// kinds are the kinds of the calls, with every statement as "exec".
func (s *stub) kinds() []string {
	var out []string

	for _, c := range s.seen() {
		out = append(out, c.kind)
	}

	return out
}

// statements are the statements run so far.
func (s *stub) statements() []call {
	var out []call

	for _, c := range s.seen() {
		if c.kind == "exec" {
			out = append(out, c)
		}
	}

	return out
}

func (s *stub) Begin(context.Context) (postgresexporter.Tx, error) {
	s.record(call{kind: "begin"})

	if s.beginErr != nil {
		return nil, s.beginErr
	}

	return stubTx{s: s}, nil
}

func (s *stub) Close() { s.record(call{kind: "close"}) }

type stubTx struct{ s *stub }

func (t stubTx) Exec(_ context.Context, sql string, args ...any) error {
	t.s.record(call{kind: "exec", sql: sql, args: args})

	for part, err := range t.s.execErr {
		if strings.Contains(sql, part) {
			return err
		}
	}

	return nil
}

func (t stubTx) Commit(context.Context) error {
	t.s.record(call{kind: "commit"})

	return t.s.commitErr
}

func (t stubTx) Rollback(context.Context) error {
	t.s.record(call{kind: "rollback"})

	return nil
}

// render writes the statements as text, one argument array to a line, with the times in UTC and a NULL as NULL.
func render(calls []call) string {
	var out strings.Builder

	for _, c := range calls {
		out.WriteString(c.sql + "\n")

		for i, arg := range c.args {
			fmt.Fprintf(&out, "  $%d = %s\n", i+1, renderArg(arg))
		}
	}

	return out.String()
}

func renderArg(arg any) string {
	switch v := arg.(type) {
	case []time.Time:
		parts := make([]string, len(v))
		for i, t := range v {
			parts[i] = t.UTC().Format(time.RFC3339)
		}

		return fmt.Sprint(parts)
	case []*time.Time:
		parts := make([]string, len(v))

		for i, t := range v {
			parts[i] = "NULL"
			if t != nil {
				parts[i] = t.UTC().Format(time.RFC3339)
			}
		}

		return fmt.Sprint(parts)
	case time.Time:
		return v.UTC().Format(time.RFC3339)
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
