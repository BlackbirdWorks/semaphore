package folderloader_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/folderloader"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	formatYAML = "yaml"
	flagAName  = "flagA"
)

// An unchanged poll hands on the result of the last one (a copy of the same bytes), and any change of the files is
// seen on the next poll: new content (even of the same length), an added file, a removed file, a renamed file, a
// switch of format.
func TestLoader_Load_UnchangedPollKeepsTheResult(t *testing.T) {
	t.Parallel()

	const sameLengthA = "flagA:\n  variations:\n    on: true\n    off: false\n  defaultRule:\n    variation: ox\n"

	require.Len(t, sameLengthA, len(yamlA))

	tests := []struct {
		change func(store *fakeStore)
		name   string
		want   string
		absent string
		format string
		// sameBytes is for a change that leaves the flags as they were: the answer is the same, but it is made again
		sameBytes bool
	}{
		{name: "content of the same length", change: func(s *fakeStore) { s.put(fixtures.FileAYAML, sameLengthA) },
			want: "variation: ox", format: formatYAML},
		{
			name:   "a file is added",
			change: func(s *fakeStore) { s.put("f/c.yaml", "flagY:\n  variations:\n    on: true\n") },
			want:   "flagY",
			format: formatYAML,
		},
		{name: "a file is removed", change: func(s *fakeStore) { s.del("f/b.yaml") }, want: flagAName,
			absent: "flagB", format: formatYAML},
		{name: "a file is renamed", change: func(s *fakeStore) {
			s.del(fixtures.FileAYAML)
			s.put("f/z.yaml", yamlA)
		}, want: flagAName, format: formatYAML, sameBytes: true},
		{name: "the format switches", change: func(s *fakeStore) {
			s.del(fixtures.FileAYAML)
			s.del("f/b.yaml")
			s.put(fileCJSON, jsonC)
		}, want: "flagC", absent: flagAName, format: "json"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := &fakeStore{}
			store.put(fixtures.FileAYAML, yamlA)
			store.put("f/b.yaml", yamlB)

			opts := options("f/")

			ldr := folderloader.New(store, &opts)

			first, err := ldr.Load(t.Context())
			require.NoError(t, err)

			second, err := ldr.Load(t.Context())
			require.NoError(t, err)
			assert.Equal(t, first, second)
			assert.NotSame(t, &first[0], &second[0], "an unchanged poll hands on a copy: the caller owns what it gets")
			assert.Equal(t, 1, store.calls(fixtures.FileAYAML), "and downloads nothing")

			tt.change(store)

			third, err := ldr.Load(t.Context())
			require.NoError(t, err)

			if tt.sameBytes {
				assert.Equal(t, first, third)
				assert.NotSame(t, &first[0], &third[0], "the files are merged again")
			} else {
				assert.NotEqual(t, first, third)
			}

			assert.Contains(t, string(third), tt.want)

			if tt.absent != "" {
				assert.NotContains(t, string(third), tt.absent)
			}

			assert.Equal(t, tt.format, ldr.OutputFormat())

			// the change is the new state: the next unchanged poll keeps it
			fourth, err := ldr.Load(t.Context())
			require.NoError(t, err)
			assert.Equal(t, third, fourth)
		})
	}
}

// Reset drops the result that is kept, and a failed poll does not leave it behind.
func TestLoader_Load_ResetAndFailureDropTheKeptResult(t *testing.T) {
	t.Parallel()

	store := &fakeStore{}
	store.put(fixtures.FileAYAML, yamlA)

	opts := options("f/")

	ldr := folderloader.New(store, &opts)

	first, err := ldr.Load(t.Context())
	require.NoError(t, err)

	ldr.Reset()

	again, err := ldr.Load(t.Context())
	require.NoError(t, err)
	assert.Equal(t, first, again)
	assert.NotSame(t, &first[0], &again[0], "after Reset the files are read and merged again")
	assert.Equal(t, 2, store.calls(fixtures.FileAYAML))

	store.put("f/b.yaml", yamlB)
	store.getErr = errBoom

	_, err = ldr.Load(t.Context())
	require.ErrorContains(t, err, "boom")

	store.getErr = nil

	healed, err := ldr.Load(t.Context())
	require.NoError(t, err)
	assert.Contains(t, string(healed), "flagB")
}

// What a caller does to the bytes it gets never reaches the next poll: neither the first answer nor the one of an
// unchanged poll is the slice that the loader keeps.
func TestLoader_Load_TheCallerOwnsTheBytes(t *testing.T) {
	t.Parallel()

	store := &fakeStore{}
	store.put(fixtures.FileAYAML, yamlA)
	store.put("f/b.yaml", yamlB)

	opts := options("f/")
	ldr := folderloader.New(store, &opts)

	first, err := ldr.Load(t.Context())
	require.NoError(t, err)

	want := string(first)

	clear(first) // the caller writes into the first answer

	second, err := ldr.Load(t.Context())
	require.NoError(t, err)
	assert.Equal(t, want, string(second), "the poll after a write into the first answer")

	clear(second) // and into the answer of an unchanged poll

	third, err := ldr.Load(t.Context())
	require.NoError(t, err)
	assert.Equal(t, want, string(third), "the poll after a write into an unchanged answer")
	assert.Equal(t, 1, store.calls(fixtures.FileAYAML), "and nothing was downloaded again")
}
