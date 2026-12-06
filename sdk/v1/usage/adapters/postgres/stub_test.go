package postgres_test

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/postgres"
)

//go:embed testdata/fixtures
var fixturesFS embed.FS

var errBroken = errors.New("broken stream with secret-host:5432")

// call is one statement the stub received.
type call struct {
	sql  string
	args []any
}

// reply is what the stub answers to one statement: the rows (each a list of column values), or an error before the
// rows, or an error after row number failAfter.
type reply struct {
	err       error
	streamErr error
	rows      [][]any
}

// stub is a hand-written [postgres.Querier]: it records the statements, answers them in order from the replies (an
// empty answer after the last), and counts the rows it was asked to close.
type stub struct {
	replies []reply
	calls   []call
	mu      sync.Mutex
	closed  atomic.Int32
}

var _ postgres.Querier = (*stub)(nil)

func (s *stub) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.calls = append(s.calls, call{sql: sql, args: args})

	var answer reply
	if len(s.replies) >= len(s.calls) {
		answer = s.replies[len(s.calls)-1]
	}

	if answer.err != nil {
		return nil, answer.err
	}

	return &stubRows{rows: answer.rows, err: answer.streamErr, closed: &s.closed, pos: -1}, nil
}

// stubRows replays rows and checks the type of every destination, as the driver does.
type stubRows struct {
	err    error
	closed *atomic.Int32
	rows   [][]any
	pos    int
}

func (r *stubRows) Close() { r.closed.Add(1) }

func (r *stubRows) Err() error {
	if r.pos >= len(r.rows) {
		return r.err
	}

	return nil
}

func (*stubRows) CommandTag() pgconn.CommandTag { return pgconn.CommandTag{} }

func (*stubRows) FieldDescriptions() []pgconn.FieldDescription { return nil }

func (r *stubRows) Next() bool {
	r.pos++

	return r.pos < len(r.rows)
}

func (r *stubRows) Scan(dest ...any) error {
	row := r.rows[r.pos]
	if len(row) != len(dest) {
		return fmt.Errorf("%d columns for %d destinations", len(row), len(dest))
	}

	for i, value := range row {
		switch d := dest[i].(type) {
		case *string:
			v, ok := value.(string)
			if !ok {
				return fmt.Errorf("column %d is %T", i, value)
			}

			*d = v
		case *int64:
			v, ok := value.(int64)
			if !ok {
				return fmt.Errorf("column %d is %T", i, value)
			}

			*d = v
		case *time.Time:
			v, ok := value.(time.Time)
			if !ok {
				return fmt.Errorf("column %d is %T", i, value)
			}

			*d = v
		default:
			return fmt.Errorf("destination %d is %T", i, dest[i])
		}
	}

	return nil
}

func (*stubRows) Values() ([]any, error) { return nil, nil }

func (*stubRows) RawValues() [][]byte { return nil }

func (*stubRows) Conn() *pgx.Conn { return nil }

func (*stubRows) TypeMap() *pgtype.Map { return nil }

// render writes the statements of the stub as text: one block for each, the statement and its arguments (a list of
// text is shown by its length and its first and last member, so a thousand keys stay readable).
func render(calls []call) string {
	var out strings.Builder

	for i, c := range calls {
		fmt.Fprintf(&out, "-- statement %d\n%s\n", i+1, c.sql)

		for j, arg := range c.args {
			fmt.Fprintf(&out, "$%d = %s\n", j+1, show(arg))
		}
	}

	return out.String()
}

func show(arg any) string {
	switch v := arg.(type) {
	case time.Time:
		return v.Format(time.RFC3339)
	case []string:
		if len(v) > 3 {
			return fmt.Sprintf("[%d keys: %q ... %q]", len(v), v[0], v[len(v)-1])
		}

		return fmt.Sprintf("%q", v)
	}

	return fmt.Sprintf("%#v", arg)
}

// testClock is a clock a test steps.
type testClock struct{ nanos atomic.Int64 }

func newClock(at time.Time) *testClock {
	c := &testClock{}
	c.nanos.Store(at.UnixNano())

	return c
}

func (c *testClock) Now() time.Time { return time.Unix(0, c.nanos.Load()).UTC() }

func (c *testClock) Advance(d time.Duration) { c.nanos.Add(int64(d)) }

// at is the clock of the tests at the start.
func at() time.Time { return time.Date(2099, 6, 16, 12, 0, 0, 0, time.UTC) }

func newStore(t *testing.T, s *stub, clock *testClock) *postgres.Store {
	t.Helper()

	store, err := postgres.New(s, "", postgres.WithNow(clock.Now))
	require.NoError(t, err)

	return store
}
