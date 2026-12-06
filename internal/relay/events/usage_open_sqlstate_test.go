package events_test

import (
	"context"
	"fmt"
	"io"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/replycode"
)

// The code of an answer of the server is part of the class of a failed open: another code is another record, the
// same code again is not, and the record holds the code and nothing else of the answer.
func TestRuntime_UsageReader_OpenFailureLogsTheReplyCode(t *testing.T) {
	t.Parallel()

	missing := &replycode.Error{Code: "42P01", Name: "sqlstate"}
	denied := &replycode.Error{Code: "42501", Name: "sqlstate"}
	word := &replycode.Error{Code: "NOPERM", Name: "reply"}

	tests := []struct {
		name  string
		want  string
		steps []error
	}{
		{name: "the same code repeated is one record", steps: []error{missing, missing, missing},
			want: openErrorLine + "unavailable sqlstate=42P01\n"},
		{name: "another code is another record", steps: []error{missing, denied, denied},
			want: openErrorLine + "unavailable sqlstate=42P01\n" + openErrorLine + "unavailable sqlstate=42501\n"},
		{name: "a reply after an outage is a record", steps: []error{errRefused, missing},
			want: openErrorLine + "unavailable\n" + openErrorLine + "unavailable sqlstate=42P01\n"},
		{name: "a key-value reply word", steps: []error{word, word},
			want: openErrorLine + "unavailable reply=NOPERM\n"},
		{name: "a wrapped reply is found", steps: []error{fmt.Errorf("ping: %w", missing)},
			want: openErrorLine + "unavailable sqlstate=42P01\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var calls atomic.Int32

			out := &lockedBuffer{}
			runtime := logRuntime(t, out, func(context.Context) (usage.Store, io.Closer, error) {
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
