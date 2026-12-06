package replycode_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/replycode"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

const errCode = "ERR"

func TestOf(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		text string
		want string
	}{
		{"noperm", "NOPERM this user has no permissions on key flags", "NOPERM"},
		{"moved", "MOVED 3999 10.0.0.5:6379", "MOVED"},
		{"wrongpass", "WRONGPASS invalid username-password pair", "WRONGPASS"},
		{"loading", "LOADING Redis is loading the dataset", "LOADING"},
		{"alone", "READONLY", "READONLY"},
		{"digits and underscore", "CODE_2 rest", "CODE_2"},
		{"empty", "", errCode},
		{"leading space", " NOPERM", errCode},
		{"lowercase", "err lowercase", errCode},
		{"tab inside", "TENANT:flags\tsecret rest", errCode},
		{"newline inside", "ERR\nkey rest", errCode},
		{"colon", "TENANT:flags too many", errCode},
		{"digit first", "1ERR rest", errCode},
		{"underscore first", "_ERR rest", errCode},
		{"non ascii", "ERRÄ rest", errCode},
		{"32 bytes", strings.Repeat("A", 32) + " x", strings.Repeat("A", 32)},
		{"33 bytes", strings.Repeat("A", 33) + " x", errCode},
		{"200 bytes", strings.Repeat("A", 200), errCode},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, replycode.Of(tt.text))
		})
	}
}

// A reply of the server is a store.ErrReplied for [errors.Is], its text is the class and the code, and Reply
// finds it in a chain.
func TestError(t *testing.T) {
	t.Parallel()

	var err error = &replycode.Error{Code: "NOPERM", Name: "reply"}

	require.ErrorIs(t, err, store.ErrReplied)
	require.EqualError(t, err, "usage: store replied NOPERM")

	got, ok := replycode.Reply(fmt.Errorf("wrapped: %w", err))
	require.True(t, ok)
	assert.Equal(t, "NOPERM", got.Code)

	_, ok = replycode.Reply(store.ErrReplied)
	assert.False(t, ok, "the bare class has no code")
}
