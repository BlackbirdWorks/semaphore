package semaphore_test

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/replycode"
)

// errRefusedAt is a failure whose text holds an address.
var errRefusedAt = errors.New("dial 10.9.8.7: refused")

// A read that fails logs the code of the answer of the store, when it was one, and nothing else of the error: a missing
// table and an outage are told apart in the log while the answer stays the same 503.
func TestUsageRead_FailureLogsTheReplyCode(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		failure error
		want    string
	}{
		{name: "an outage", failure: errRefusedAt,
			want: `level=WARN msg="the usage store did not answer" timeout=false canceled=false` + "\n"},
		{name: "a missing table", failure: &replycode.Error{Code: "42P01", Name: "sqlstate"},
			want: `level=WARN msg="the usage store did not answer" timeout=false canceled=false sqlstate=42P01` + "\n"},
		{name: "a reply word", failure: fmt.Errorf("at 10.9.8.7: %w", &replycode.Error{Code: "NOPERM", Name: "reply"}),
			want: `level=WARN msg="the usage store did not answer" timeout=false canceled=false reply=NOPERM` + "\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var out bytes.Buffer

			logger := slog.New(slog.NewTextHandler(&out, &slog.HandlerOptions{
				ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
					if len(groups) == 0 && a.Key == slog.TimeKey {
						return slog.Attr{}
					}

					return a
				},
			}))
			ctx := logctx.With(t.Context(), logger)

			readers := usageReaders{err: errors.Join(usage.ErrStore, tt.failure)}
			client := semaphore.NewUsageRead(readers, usageFlags{}, usageNow)
			_, err := client.Last(ctx, &semaphore.UsageLastInput{FlagSet: usageSet})
			require.Error(t, err)

			code, _ := httpErrorOf(t, err)
			assert.Equal(t, 503, code)
			assert.Equal(t, tt.want, out.String())
		})
	}
}
