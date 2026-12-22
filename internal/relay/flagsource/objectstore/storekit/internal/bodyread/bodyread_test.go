package bodyread_test

import (
	"errors"
	"io"
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/internal/bodyread"
)

var errTransfer = errors.New("connection reset")

// scriptedBody serves its steps one Read at a time: bytes and the error that goes with them. read counts the
// bytes it served.
type scriptedBody struct {
	steps []bodyStep
	read  int
}

type bodyStep struct {
	err  error
	data string
}

func (s *scriptedBody) Read(buf []byte) (int, error) {
	if len(s.steps) == 0 {
		return 0, io.EOF
	}

	step := s.steps[0]
	s.steps = s.steps[1:]

	copied := copy(buf, step.data)
	s.read += copied

	return copied, step.err
}

// TestRead: the body within the limit, with a content length and without one. A body longer than the limit is too
// large, whether the transfer error came in the same Read as the extra byte or after it; an error before the limit
// is the transfer error; a body that ends before its content length is a broken transfer.
func TestRead(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr  error
		length   *int64
		name     string
		want     string
		steps    []bodyStep
		limit    int64
		wantRead int
	}{
		{
			name: "unknown length, at the limit", limit: 4, steps: []bodyStep{{data: "1234"}},
			want: "1234", wantRead: 4,
		},
		{
			name: "unknown length, empty", limit: 4,
		},
		{
			name: "unknown length, no limit", limit: math.MaxInt64, steps: []bodyStep{{data: "1234"}},
			want: "1234", wantRead: 4,
		},
		{
			name: "unknown length, one byte over the limit", limit: 4, steps: []bodyStep{{data: "12345"}},
			wantErr: bodyread.ErrTooLarge, wantRead: 5,
		},
		{
			name: "the extra byte and an error in one read", limit: 4,
			steps: []bodyStep{{data: "12345", err: errTransfer}}, wantErr: bodyread.ErrTooLarge, wantRead: 5,
		},
		{
			name: "the extra byte, then an error", limit: 4,
			steps: []bodyStep{{data: "12345"}, {err: errTransfer}}, wantErr: bodyread.ErrTooLarge, wantRead: 5,
		},
		{
			name: "an error before the limit", limit: 4,
			steps: []bodyStep{{data: "12", err: errTransfer}}, wantErr: errTransfer, wantRead: 2,
		},
		{
			name: "the limit exactly, then an error", limit: 4,
			steps: []bodyStep{{data: "1234", err: errTransfer}}, wantErr: errTransfer, wantRead: 4,
		},
		{
			name: "content length, at the limit", limit: 4, length: new(int64(4)), steps: []bodyStep{{data: "1234"}},
			want: "1234", wantRead: 4,
		},
		{
			name: "negative content length (unknown length): read as unknown", limit: 4, length: new(int64(-1)),
			steps: []bodyStep{{data: "1234"}}, want: "1234", wantRead: 4,
		},
		{
			name: "negative content length, over the limit", limit: 4, length: new(int64(-1)),
			steps: []bodyStep{{data: "12345"}}, wantErr: bodyread.ErrTooLarge, wantRead: 5,
		},
		{
			name: "content length over the limit: nothing is read", limit: 3, length: new(int64(4)),
			steps: []bodyStep{{data: "1234"}}, wantErr: bodyread.ErrTooLarge,
		},
		{
			name: "content length, an error", limit: 4, length: new(int64(4)),
			steps: []bodyStep{{data: "12", err: errTransfer}}, wantErr: errTransfer, wantRead: 2,
		},
		{
			name: "the body ends before its content length", limit: 4, length: new(int64(4)),
			steps: []bodyStep{{data: "12"}}, wantErr: io.ErrUnexpectedEOF, wantRead: 2,
		},
		{
			name: "no body at all, with a content length", limit: 4, length: new(int64(4)),
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name: "known length, error returned with final byte", limit: 4, length: new(int64(4)),
			steps: []bodyStep{{data: "1234", err: errTransfer}}, wantErr: errTransfer, wantRead: 4,
		},
		{
			name: "known length, error on post-full EOF probe", limit: 4, length: new(int64(4)),
			steps: []bodyStep{{data: "1234"}, {err: errTransfer}}, wantErr: errTransfer, wantRead: 4,
		},
		{
			name: "zero content length, error on EOF probe", limit: 4, length: new(int64(0)),
			steps: []bodyStep{{err: errTransfer}}, wantErr: errTransfer, wantRead: 0,
		},
		{
			name: "zero content length, unexpected extra byte", limit: 4, length: new(int64(0)),
			steps: []bodyStep{{data: "x"}}, wantErr: io.ErrUnexpectedEOF, wantRead: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			body := &scriptedBody{steps: tt.steps}
			got, err := bodyread.Read(body, tt.length, tt.limit)

			assert.Equal(t, tt.wantRead, body.read, "bytes read from the body")

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Nil(t, got)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, string(got))
			assert.Equal(t, len(got), cap(got), "no spare capacity is returned")
		})
	}
}

// TestRead_Capacity: a body of any size, with no content length, comes back in a buffer of exactly its size: a
// small body that the reader grew a large buffer for does not keep it.
func TestRead_Capacity(t *testing.T) {
	t.Parallel()

	for _, size := range []int{0, 1, 10, 100, 512, 4096, 5000, 65_536, 100_000} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			t.Parallel()

			body := strings.Repeat("z", size)

			got, err := bodyread.Read(strings.NewReader(body), nil, math.MaxInt64)
			require.NoError(t, err)
			assert.Equal(t, body, string(got))
			assert.Equal(t, size, cap(got))
		})
	}
}
