package postgresstore_test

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

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/postgresstore"
)

//go:embed testdata/fixtures
var fixturesFS embed.FS

var (
	errBroken      = errors.New("broken stream with secret-host:5432")
	errRefused     = errors.New("dial tcp secret-host:5432: refused")
	errColumns     = errors.New("wrong number of columns")
	errColumnType  = errors.New("wrong column type")
	errDestination = errors.New("unknown destination")
)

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

// stub is a hand-written query function: it records the statements, answers them in order from the replies (an empty
// answer after the last), and counts the rows it was asked to close. Its Query is a function value, as the adapter
// takes the method of a pool.
type stub struct {
	Query   postgresstore.QueryFunc
	replies []reply
	calls   []call
	mu      sync.Mutex
	closed  atomic.Int32
}

func newStub(replies ...reply) *stub {
	fake := &stub{replies: replies}

	fake.Query = func(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
		fake.mu.Lock()
		defer fake.mu.Unlock()

		fake.calls = append(fake.calls, call{sql: sql, args: args})

		var answer reply
		if len(fake.replies) >= len(fake.calls) {
			answer = fake.replies[len(fake.calls)-1]
		}

		if answer.err != nil {
			return nil, answer.err
		}

		return &stubRows{rows: answer.rows, err: answer.streamErr, closed: &fake.closed, pos: -1}, nil
	}

	return fake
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
		return fmt.Errorf("%w: %d columns for %d destinations", errColumns, len(row), len(dest))
	}

	for i, value := range row {
		switch dst := dest[i].(type) {
		case *string:
			val, ok := value.(string)
			if !ok {
				return fmt.Errorf("%w: column %d is %T", errColumnType, i, value)
			}

			*dst = val
		case *int64:
			val, ok := value.(int64)
			if !ok {
				return fmt.Errorf("%w: column %d is %T", errColumnType, i, value)
			}

			*dst = val
		case *time.Time:
			val, ok := value.(time.Time)
			if !ok {
				return fmt.Errorf("%w: column %d is %T", errColumnType, i, value)
			}

			*dst = val
		default:
			return fmt.Errorf("%w: destination %d is %T", errDestination, i, dest[i])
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
	switch val := arg.(type) {
	case time.Time:
		return val.Format(time.RFC3339)
	case []string:
		if len(val) > 3 {
			return fmt.Sprintf("[%d keys: %q ... %q]", len(val), val[0], val[len(val)-1])
		}

		return fmt.Sprintf("%q", val)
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

func newStore(t *testing.T, fake *stub, clock *testClock) *postgresstore.Store {
	t.Helper()

	store, err := postgresstore.New(fake.Query, "", postgresstore.WithNow(clock.Now))
	require.NoError(t, err)

	return store
}

// timeArg is the argument of a statement at the index, as a time.
func timeArg(t *testing.T, c call, index int) time.Time {
	t.Helper()

	val, ok := c.args[index].(time.Time)
	require.True(t, ok, "argument %d is %T", index, c.args[index])

	return val
}

// keysArg is the argument of a statement at the index, as a list of keys.
func keysArg(t *testing.T, c call, index int) []string {
	t.Helper()

	val, ok := c.args[index].([]string)
	require.True(t, ok, "argument %d is %T", index, c.args[index])

	return val
}
