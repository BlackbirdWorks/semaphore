package store_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

var errRefused = errors.New("dial 10.0.0.1: refused")

// The code of an answer of the server is found through any wrapping, a bare class and any other error have none, and
// the answer is a [store.ErrReplied] whose text is the class and the code.
func TestReplyCode(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err      error
		name     string
		wantCode string
		wantOK   bool
	}{
		{name: "nil", err: nil},
		{name: "the bare class", err: store.ErrReplied},
		{name: "an unrelated error", err: errRefused},
		{name: "another class", err: store.ErrUnavailable},
		{name: "with a code", err: store.Replied("NOPERM"), wantCode: "NOPERM", wantOK: true},
		{name: "wrapped once", err: fmt.Errorf("read: %w", store.Replied("42P01")), wantCode: "42P01", wantOK: true},
		{
			name:     "wrapped twice",
			err:      fmt.Errorf("outer: %w", fmt.Errorf("inner: %w", store.Replied("42501"))),
			wantCode: "42501", wantOK: true,
		},
		{
			name:     "joined with another error",
			err:      errors.Join(errRefused, store.Replied("MOVED")),
			wantCode: "MOVED", wantOK: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			code, ok := store.ReplyCode(tt.err)
			assert.Equal(t, tt.wantOK, ok)
			assert.Equal(t, tt.wantCode, code)
		})
	}
}

func TestReplied(t *testing.T) {
	t.Parallel()

	err := store.Replied("NOPERM")

	require.ErrorIs(t, err, store.ErrReplied)
	require.EqualError(t, err, "usage: store replied NOPERM")
}
