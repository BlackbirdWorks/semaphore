package bootstrap_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
)

const connPrefix = "connections.c."

// A section that is refused as a whole reports the conflict first and none of its own problems: one cause, no noise.
func TestParse_RefusedSectionReportsOneCause(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		body      string
		wantPaths []string
	}{
		{
			name:      "sentinel next to addresses, the sentinel also broken",
			body:      "addresses: [\"h:1\"], db: -1, sentinel: {addresses: [\"s\"]}",
			wantPaths: []string{connPrefix + "addresses", connPrefix + "db"},
		},
		{
			name:      "the sentinel alone is checked",
			body:      "sentinel: {addresses: [\"s\"]}",
			wantPaths: []string{connPrefix + "sentinel.addresses[0]", connPrefix + "sentinel.masterName"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc := "version: 2\nconnections:\n  c: {type: redis, " + tt.body + "}\n"
			_, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))
			require.Error(t, err)

			var paths []string
			for _, item := range pathErrors(err) {
				paths = append(paths, item.Path)
			}

			assert.Equal(t, tt.wantPaths, paths)
		})
	}
}

// The range of a timeout states both ends.
func TestParse_RangeNamesBothEnds(t *testing.T) {
	t.Parallel()

	doc := "version: 2\nconnections:\n  c: {type: valkey, addresses: [\"h:1\"], timeouts: {io: 2h}}\n"
	_, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))

	require.ErrorIs(t, err, bootstrap.ErrInvalidValue)
	assert.Contains(t, err.Error(), "expected a duration from 1s to 1m")
}
