package events_test

import (
	"context"
	"fmt"
	"io"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/mongoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/sqlstate"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

const (
	kindPG    = "postgresql"
	openError = `level=ERROR msg="the usage store could not be opened" component=exporter exporter=u `
	pgLine    = openError + `kind=postgresql class=`
	redisLine = openError + `kind=redis class=`
	mongoLine = openError + `kind=mongodb class=`
)

// The code of an answer of the server is part of the class of a failed open: another code is another record, the
// same code again is not, and the record holds the code and nothing else of the answer.
func TestRuntime_UsageReader_OpenFailureLogsTheReplyCode(t *testing.T) {
	t.Parallel()

	missing := sqlstate.Reduce(&pgconn.PgError{Code: "42P01"})
	denied := sqlstate.Reduce(&pgconn.PgError{Code: "42501"})
	word := store.Replied("NOPERM")
	unauthorized := mongoschema.ReplyCode(13)

	tests := []struct {
		name  string
		kind  string
		want  string
		steps []error
	}{
		{name: "the same code repeated is one record", kind: kindPG, steps: []error{missing, missing, missing},
			want: pgLine + "unavailable sqlstate=42P01\n"},
		{name: "another code is another record", kind: kindPG, steps: []error{missing, denied, denied},
			want: pgLine + "unavailable sqlstate=42P01\n" + pgLine + "unavailable sqlstate=42501\n"},
		{name: "a reply after an outage is a record", kind: kindPG, steps: []error{errRefused, missing},
			want: pgLine + "unavailable\n" + pgLine + "unavailable sqlstate=42P01\n"},
		{name: "a key-value reply word", kind: "redis", steps: []error{word, word},
			want: redisLine + "unavailable reply=NOPERM\n"},
		{name: "a mongodb server code", kind: "mongodb", steps: []error{unauthorized, unauthorized},
			want: mongoLine + "unavailable code=13\n"},
		{name: "a wrapped reply is found", kind: kindPG, steps: []error{fmt.Errorf("ping: %w", missing)},
			want: pgLine + "unavailable sqlstate=42P01\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var calls atomic.Int32

			out := &lockedBuffer{}
			runtime := logRuntimeKind(t, out, tt.kind, func(context.Context) (usage.Store, io.Closer, error) {
				return nil, nil, tt.steps[calls.Add(1)-1]
			})

			for range tt.steps {
				_, _, err := runtime.UsageReader(t.Context(), "u")
				require.ErrorIs(t, err, usage.ErrStore)
			}

			assert.Equal(t, tt.want, out.String())
		})
	}
}

// The kind of an entry is what the usage endpoints pick the key of the reply code by; an unknown entry has none.
func TestRuntime_UsageKind(t *testing.T) {
	t.Parallel()

	empty := events.NewRuntime(&events.RuntimeConfig{})
	assert.Empty(t, empty.UsageKind("u"), "a runtime that was never applied")

	runtime := logRuntimeKind(t, &lockedBuffer{}, kindPG, func(context.Context) (usage.Store, io.Closer, error) {
		return nil, nil, errRefused
	})

	assert.Equal(t, kindPG, runtime.UsageKind("u"))
	assert.Empty(t, runtime.UsageKind("other"))
}
