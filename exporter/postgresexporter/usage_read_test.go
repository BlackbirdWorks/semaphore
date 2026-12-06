package postgresexporter_test

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter/postgresexporter"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/postgres"
)

// The exporter and the reader accept the same table prefixes: a prefix one of them takes and the other refuses would
// write tables the reader can never open.
func TestTablePrefix_ReaderAgrees(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		prefix string
	}{
		{name: "empty takes the default", prefix: ""},
		{name: "plain", prefix: "usage"},
		{name: "with a quote", prefix: `a"b`},
		{name: "the longest", prefix: strings.Repeat("p", 55)},
		{name: "one too long", prefix: strings.Repeat("p", 56)},
		{name: "a NUL", prefix: "a\x00"},
		{name: "invalid UTF-8", prefix: "a\xff"},
		{name: "non-ASCII UTF-8 at the limit", prefix: strings.Repeat("é", 27) + "p"},
		{name: "non-ASCII UTF-8 over the limit", prefix: strings.Repeat("é", 28)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			wrote := postgresexporter.CheckTablePrefix(tt.prefix)
			_, read := postgres.New(&noQuery{}, tt.prefix)

			assert.Equal(t, wrote == nil, read == nil, "the exporter says %v, the reader says %v", wrote, read)

			if wrote != nil {
				require.ErrorIs(t, read, postgres.ErrInvalidTablePrefix)
			}
		})
	}

	assert.Equal(t, postgresexporter.DefaultTablePrefix, postgres.DefaultTablePrefix)
}

// noQuery is a querier that is never asked.
type noQuery struct{}

func (*noQuery) Query(context.Context, string, ...any) (pgx.Rows, error) { return nil, errNoQuery }

var errNoQuery = errors.New("not asked")
