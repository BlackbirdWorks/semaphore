package sqlstate_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/replycode"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/sqlstate"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

var (
	errRefused = errors.New("dial tcp secret-host:5432: refused")
	errNoReply = errors.New("refused")
)

func replied(code string) error {
	return fmt.Errorf(
		"call: %w",
		&pgconn.PgError{Code: code, Message: "secret-table is missing", Detail: "secret-host"},
	)
}

func TestReduce(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err      error
		wantIs   error
		name     string
		wantText string
	}{
		{name: "a cancelled context", err: fmt.Errorf("x: %w", context.Canceled), wantIs: context.Canceled},
		{name: "a deadline", err: fmt.Errorf("x: %w", context.DeadlineExceeded), wantIs: context.DeadlineExceeded},
		{name: "a reply", err: replied("42501"), wantIs: store.ErrReplied, wantText: "usage: store replied 42501"},
		{
			name:     "a missing table is a reply too",
			err:      replied("42P01"),
			wantIs:   store.ErrReplied,
			wantText: "usage: store replied 42P01",
		},
		{name: "a reply with a short code", err: replied("42"), wantIs: store.ErrUnexpectedReply},
		{name: "a reply with a lower case code", err: replied("42p01"), wantIs: store.ErrUnexpectedReply},
		{name: "a reply with a symbol in the code", err: replied("42-01"), wantIs: store.ErrUnexpectedReply},
		{name: "a broken connection", err: errRefused, wantIs: store.ErrUnavailable},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := sqlstate.Reduce(tt.err)
			require.ErrorIs(t, got, tt.wantIs)

			if tt.wantText != "" {
				require.EqualError(t, got, tt.wantText)
			}

			assert.NotContains(t, got.Error(), "secret")
		})
	}
}

func TestIsUndefinedTable(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err  error
		name string
		want bool
	}{
		{name: "a missing table", err: replied("42P01"), want: true},
		{name: "another reply", err: replied("42501")},
		{name: "no reply", err: errNoReply},
		{name: "no error"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, sqlstate.IsUndefinedTable(tt.err))
		})
	}
}

// The code of a reply is a typed field of the error, named sqlstate, and only a reply has one.
func TestReduce_ReplyCode(t *testing.T) {
	t.Parallel()

	got, ok := replycode.Reply(fmt.Errorf("read: %w", sqlstate.Reduce(replied("42P01"))))
	require.True(t, ok)
	assert.Equal(t, "42P01", got.Code)
	assert.Equal(t, "sqlstate", got.Name)

	_, ok = replycode.Reply(sqlstate.Reduce(errRefused))
	assert.False(t, ok, "an outage has no code")

	_, ok = replycode.Reply(sqlstate.Reduce(replied("42")))
	assert.False(t, ok, "a reply without a valid code has none")
}
