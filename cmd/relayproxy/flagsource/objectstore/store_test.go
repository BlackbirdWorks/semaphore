package objectstore_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
)

var errCause = errors.New("the cause")

func TestFetchError_Message(t *testing.T) {
	t.Parallel()

	cause := errCause

	tests := []struct {
		name string
		err  *objectstore.FetchError
		want string
	}{
		{
			name: "with a cause",
			err:  &objectstore.FetchError{Err: cause, Reason: objectstore.ReasonError},
			want: "manifestreader: fetch failed: error: the cause",
		},
		{
			name: "without a cause",
			err:  &objectstore.FetchError{Reason: objectstore.ReasonDenied},
			want: "manifestreader: fetch failed: denied",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Helper()

			t.Parallel()

			assert.Equal(t, tt.want, tt.err.Error())

			if tt.err.Err != nil {
				assert.ErrorIs(t, tt.err, cause)
			}
		})
	}
}
