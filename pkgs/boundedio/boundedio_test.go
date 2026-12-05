package boundedio_test

import (
	"bytes"
	"errors"
	"fmt"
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
	nameAtLimit   = "at the limit"
	nameOver      = "one byte over"
	atLimit       = "abcd"
	textABC       = "abc"
	nameReadError = "read error"
)

var (
	errBroken = errors.New("broken stream")
	// errWrappedEOF is an end of stream that is not [io.EOF] itself: [io.ReadAll] takes it for a failure,
	// so does ReadSized.
	errWrappedEOF = fmt.Errorf("stream ended: %w", io.EOF)
)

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
		{name: "below the limit", input: strings.NewReader(textABC), limit: 4, want: textABC},
		{name: nameAtLimit, input: strings.NewReader(atLimit), limit: 4, want: atLimit},
		{name: nameOver, input: strings.NewReader("abcde"), limit: 4, tooBig: true},
		{name: "zero limit, empty", input: strings.NewReader(""), limit: 0},
		{name: "zero limit, one byte", input: strings.NewReader("a"), limit: 0, tooBig: true},
		{name: "no limit in practice", input: strings.NewReader(textABC), limit: math.MaxInt64, want: textABC},
		{name: nameReadError, input: failing{}, limit: 4, failure: errBroken},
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
				assert.NotContains(t, err.Error(), textABC, "the error never carries the content")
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
		{name: nameReadError, body: failing{}, failure: errBroken},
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

// chunky serves its text in pieces of one byte, and then ends with err (io.EOF when nil).
type chunky struct {
	end  error
	text string
}

func (c *chunky) Read(dst []byte) (int, error) {
	if c.text == "" {
		if c.end != nil {
			return 0, c.end
		}

		return 0, io.EOF
	}

	dst[0] = c.text[0]
	c.text = c.text[1:]

	return 1, nil
}

func TestReadSized(t *testing.T) {
	t.Parallel()

	tests := []struct {
		input   io.Reader
		failure error
		name    string
		want    string
		size    int64
		limit   int64
		tooBig  bool
	}{
		{name: "as long as declared", input: strings.NewReader(textABC), size: 3, limit: 4, want: textABC},
		{name: "declared at the limit", input: strings.NewReader(atLimit), size: 4, limit: 4, want: atLimit},
		{name: "one byte at a time", input: &chunky{text: textABC}, size: 3, limit: 4, want: textABC},
		{name: "shorter than declared", input: strings.NewReader("ab"), size: 3, limit: 4, want: "ab"},
		{
			name:    "shorter, ends on the error",
			input:   &chunky{text: "ab", end: errBroken},
			size:    3,
			limit:   4,
			failure: errBroken,
		},
		{
			name:  "longer than declared, within the limit",
			input: strings.NewReader("abcd"),
			size:  2,
			limit: 4,
			want:  "abcd",
		},
		{
			name:  "longer than declared, over the limit",
			input: strings.NewReader("abcde"),
			size:  2,
			limit: 4, tooBig: true,
		},
		{name: "longer by one at the limit", input: strings.NewReader("abcde"), size: 4, limit: 4, tooBig: true},
		{
			name:    "longer, error after the first extra byte",
			input:   &chunky{text: textABC, end: errBroken},
			size:    2,
			limit:   8,
			failure: errBroken,
		},
		{
			name:    "error after the declared size",
			input:   &chunky{text: "ab", end: errBroken},
			size:    2,
			limit:   4,
			failure: errBroken,
		},
		{name: "unknown length", input: strings.NewReader(textABC), size: -1, limit: 4, want: textABC},
		{name: "zero length", input: strings.NewReader(textABC), size: 0, limit: 4, want: textABC},
		{
			name:  "declared above the limit, short stream",
			input: strings.NewReader(textABC),
			size:  math.MaxInt64,
			limit: 4,
			want:  textABC,
		},
		{
			name:  "declared above the limit, long stream",
			input: strings.NewReader("abcde"),
			size:  5,
			limit: 4, tooBig: true,
		},
		{
			name:    "wrapped EOF before the declared size",
			input:   &chunky{text: "ab", end: errWrappedEOF},
			size:    3,
			limit:   4,
			failure: errWrappedEOF,
		},
		{name: "wrapped EOF at once", input: &chunky{end: errWrappedEOF}, size: 3, limit: 4, failure: errWrappedEOF},
		{
			name:    "wrapped EOF after the declared size",
			input:   &chunky{text: "ab", end: errWrappedEOF},
			size:    2,
			limit:   4,
			failure: errWrappedEOF,
		},
		{name: nameReadError, input: failing{}, size: 3, limit: 4, failure: errBroken},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := boundedio.ReadSized(tt.input, tt.size, tt.limit)

			switch {
			case tt.tooBig:
				require.ErrorIs(t, err, boundedio.ErrTooLarge)
				assert.Nil(t, got)
			case tt.failure != nil:
				require.ErrorIs(t, err, tt.failure)
				assert.Nil(t, got)
			default:
				require.NoError(t, err)
				assert.Equal(t, tt.want, string(got))
			}
		})
	}
}
