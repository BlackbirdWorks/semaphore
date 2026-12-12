package dynamoschema_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// answer is an error that carries the code of an answer of the service, as the errors of the AWS SDK do.
type answer struct{ code, text string }

func (a *answer) Error() string     { return a.text }
func (a *answer) ErrorCode() string { return a.code }

var (
	errNoAnswer = errors.New(secretText)
	errPlain    = errors.New("plain")
)

const secretText = "table secret_table key secret-flag https://secret-host.example:8000"

func TestReduce(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err      error
		wantIs   error
		name     string
		wantCode string
	}{
		{
			name:     "an answer",
			err:      fmt.Errorf("op: %w", &answer{"AccessDeniedException", secretText}),
			wantIs:   store.ErrReplied,
			wantCode: "AccessDeniedException",
		},
		{
			name:     "a code with a dot",
			err:      &answer{"com.amazon.Throttle", secretText},
			wantIs:   store.ErrReplied,
			wantCode: "com.amazon.Throttle",
		},
		{
			name:   "a code that is no token",
			err:    &answer{"has space: " + secretText, ""},
			wantIs: store.ErrUnexpectedReply,
		},
		{
			name:   "a code that is too long",
			err:    &answer{"A" + strings.Repeat("b", 64), ""},
			wantIs: store.ErrUnexpectedReply,
		},
		{name: "no code", err: &answer{"", secretText}, wantIs: store.ErrUnexpectedReply},
		{name: "no answer", err: errNoAnswer, wantIs: store.ErrUnavailable},
		{name: "cancelled", err: fmt.Errorf("x: %w", context.Canceled), wantIs: context.Canceled},
		{name: "deadline", err: fmt.Errorf("x: %w", context.DeadlineExceeded), wantIs: context.DeadlineExceeded},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := dynamoschema.Reduce(tt.err)
			require.ErrorIs(t, got, tt.wantIs)
			assert.NotContains(t, got.Error(), "secret")

			if tt.wantCode != "" {
				code, ok := store.ReplyCode(got)
				assert.True(t, ok)
				assert.Equal(t, tt.wantCode, code)
			}
		})
	}
}

func TestErrorCode(t *testing.T) {
	t.Parallel()

	code, ok := dynamoschema.ErrorCode(fmt.Errorf("op: %w", &answer{"ValidationException", ""}))
	assert.True(t, ok)
	assert.Equal(t, "ValidationException", code)

	code, ok = dynamoschema.ErrorCode(errPlain)
	assert.False(t, ok)
	assert.Empty(t, code)
}
