package flagspec_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
)

func TestStepsExceeded_Default(t *testing.T) {
	t.Parallel()

	limit := func(n int) []flagspec.ReadOption { return []flagspec.ReadOption{flagspec.WithMaxSteps(n)} }

	tests := []struct {
		name  string
		opts  []flagspec.ReadOption
		steps int
		want  bool
	}{
		{name: "one under the default", steps: flagspec.DefaultMaxSteps - 1, want: false},
		{name: "at the default", steps: flagspec.DefaultMaxSteps, want: true},
		{name: "zero keeps the default", steps: flagspec.DefaultMaxSteps - 1, opts: limit(0)},
		{name: "negative keeps the default", steps: flagspec.DefaultMaxSteps, opts: limit(-1), want: true},
		{name: "one under a set limit", steps: 99, opts: limit(100)},
		{name: "at a set limit", steps: 100, opts: limit(100), want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, flagspec.StepsExceeded(tt.steps, tt.opts...))
		})
	}

	assert.Equal(t, 1_000_000, flagspec.DefaultMaxSteps)
}

// A reader refuses a file that takes more steps than its limit, with the error of a file that is too large, and reads
// it with the default limit.
func TestUnmarshalFlags_MaxSteps(t *testing.T) {
	t.Parallel()

	text := "a:\n  variations: {v: 1}\n  defaultRule: {variation: v}\n  metadata: {m: [" +
		strings.TrimSuffix(strings.Repeat("0,", 60), ",") + "]}\n"

	tests := []struct {
		name string
		want string
		opts []flagspec.ReadOption
	}{
		{name: "default limit", want: ""},
		{
			name: "limit below the file",
			opts: []flagspec.ReadOption{flagspec.WithMaxSteps(50)},
			want: "the document is too deep or too large",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, _, err := flagspec.UnmarshalFlags([]byte(text), "yaml", tt.opts...)
			if tt.want == "" {
				require.NoError(t, err)

				return
			}

			var derr *flagspec.DecodeError

			require.ErrorAs(t, err, &derr)
			assert.Equal(t, tt.want, derr.Reason)
		})
	}
}

// The merged mapping of a "<<" key is a step of its own: the root and the merged mapping take two steps, so limit 1
// refuses the file and limit 2 reads it.
func TestUnmarshalFlags_MaxSteps_CountsMergedMapping(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		limit   int
		refused bool
	}{
		{name: "one step", limit: 1, refused: true},
		{name: "two steps", limit: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, _, err := flagspec.UnmarshalFlags([]byte("<<: {}\n"), "yaml", flagspec.WithMaxSteps(tt.limit))
			if tt.refused {
				var derr *flagspec.DecodeError

				require.ErrorAs(t, err, &derr)
				assert.Equal(t, "the document is too deep or too large", derr.Reason)

				return
			}

			require.NoError(t, err)
		})
	}
}
