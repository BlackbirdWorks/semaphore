package connectcheck_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
)

var (
	errClosing = errors.New("the client is closing")
	errOther   = errors.New("x")
)

func TestDescribeTellsTheTextOfAFixedSentinel(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err  error
		name string
		want string
	}{
		{name: "fixed", err: connectcheck.Fixed(errClosing), want: `error "the client is closing"`},
		{name: "plain", err: errClosing, want: "error type *errors.errorString"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, connectcheck.Describe(tt.err))
			require.ErrorIs(t, tt.err, errClosing)
			assert.Equal(t, tt.want, connectcheck.Detail(connectcheck.Tag(errOther, tt.err)))
		})
	}
}
