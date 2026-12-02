package boundedio_test

import (
	"bytes"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
)

const (
	nameAtLimit = "at the limit"
	nameOver    = "one byte over"
	atLimit     = "abcd"
)

var errBroken = errors.New("broken stream")

type failing struct{}

func (failing) Read([]byte) (int, error) { return 0, errBroken }

func TestRead(t *testing.T) {
	t.Parallel()

	tests := []struct {
		input   io.Reader
		failure error
		name    string
		want    string
		limit   int64
		tooBig  bool
	}{
		{name: "empty", input: strings.NewReader(""), limit: 4},
		{name: "below the limit", input: strings.NewReader("abc"), limit: 4, want: "abc"},
		{name: nameAtLimit, input: strings.NewReader(atLimit), limit: 4, want: atLimit},
		{name: nameOver, input: strings.NewReader("abcde"), limit: 4, tooBig: true},
		{name: "zero limit, empty", input: strings.NewReader(""), limit: 0},
		{name: "zero limit, one byte", input: strings.NewReader("a"), limit: 0, tooBig: true},
		{name: "no limit in practice", input: strings.NewReader("abc"), limit: math.MaxInt64, want: "abc"},
		{name: "read error", input: failing{}, limit: 4, failure: errBroken},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := boundedio.Read(tt.input, tt.limit)

			switch {
			case tt.tooBig:
				require.ErrorIs(t, err, boundedio.ErrTooLarge)
				assert.True(t, boundedio.TooLarge(err))
				assert.Nil(t, got)

				limitErr, ok := errors.AsType[*boundedio.LimitError](err)
				require.True(t, ok)
				assert.Equal(t, tt.limit, limitErr.Limit)
				assert.NotContains(t, err.Error(), "abc", "the error never carries the content")
			case tt.failure != nil:
				require.ErrorIs(t, err, tt.failure)
				assert.False(t, boundedio.TooLarge(err))
			default:
				require.NoError(t, err)
				assert.Equal(t, tt.want, string(got))
			}
		})
	}
}

func TestReadBody(t *testing.T) {
	t.Parallel()

	tests := []struct {
		body    io.Reader
		failure error
		name    string
		want    string
		tooBig  bool
	}{
		{name: nameAtLimit, body: strings.NewReader(atLimit), want: atLimit},
		{name: nameOver, body: strings.NewReader("abcde"), tooBig: true},
		{name: "read error", body: failing{}, failure: errBroken},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rec := httptest.NewRecorder()

			got, err := boundedio.ReadBody(rec, io.NopCloser(tt.body), 4)

			switch {
			case tt.tooBig:
				require.ErrorIs(t, err, boundedio.ErrTooLarge)
				assert.Nil(t, got)
			case tt.failure != nil:
				require.ErrorIs(t, err, tt.failure)
			default:
				require.NoError(t, err)
				assert.Equal(t, tt.want, string(got))
			}
		})
	}
}

func TestLimitBody(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		body   string
		tooBig bool
	}{
		{name: nameAtLimit, body: atLimit},
		{name: nameOver, body: "abcde", tooBig: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", bytes.NewReader([]byte(tt.body)))

			boundedio.LimitBody(httptest.NewRecorder(), req, 4)

			_, err := io.ReadAll(req.Body)
			assert.Equal(t, tt.tooBig, boundedio.TooLarge(err))

			if !tt.tooBig {
				require.NoError(t, err)
			}
		})
	}
}

func TestTooLarge_Other(t *testing.T) {
	t.Parallel()

	assert.False(t, boundedio.TooLarge(nil))
	assert.False(t, boundedio.TooLarge(errBroken))
}
