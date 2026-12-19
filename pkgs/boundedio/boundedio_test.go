package boundedio_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
)

// smallBodyForTest is the smallBody of the package: the largest declared length that is read in one exact buffer.
const smallBodyForTest = 4096

const (
	nameAtLimit   = "at the limit"
	nameOver      = "one byte over"
	atLimit       = "abcd"
	textABC       = "abc"
	nameReadError = "read error"
	textABCDE     = "abcde"
)

var (
	errBroken = errors.New("broken stream")
	// errWrappedEOF is an end of stream that is not [io.EOF] itself: [io.ReadAll] takes it for a failure,
	// so does ReadSized.
	errWrappedEOF = fmt.Errorf("stream ended: %w", io.EOF)
)

type failing struct{}

func (failing) Read([]byte) (int, error) { return 0, errBroken }

type readRow struct {
	input   io.Reader
	failure error
	name    string
	want    string
	limit   int64
	tooBig  bool
}

// chunkBoundaryRows are the rows of a body exactly at each growth step, one byte under and one byte over it, each read
// with a limit that the body fits (its size), with a limit that it hits (one byte less) and with a large limit, the
// stream ending on its own or together with its last bytes. The growth steps are the sizes where the chunks end: the
// first chunk holds 512 bytes and each next one is half larger than the one before (256, 384, 576, 864, 1296), so the
// totals are 512, 768, 1152, 1728, 2592 and 3888.
func chunkBoundaryRows() []readRow {
	var rows []readRow

	for _, step := range []int{512, 768, 1152, 1728, 2592, 3888} {
		for _, size := range []int{step - 1, step, step + 1} {
			body := strings.Repeat("x", size)

			for _, withEOF := range []bool{false, true} {
				newInput := func() io.Reader {
					if withEOF {
						return iotest.DataErrReader(strings.NewReader(body))
					}

					return strings.NewReader(body)
				}

				label := fmt.Sprintf("%d bytes, end with data %t", size, withEOF)

				fits := int64(size)
				rows = append(rows, readRow{name: label + ", at the limit", input: newInput(), limit: fits, want: body})
				rows = append(rows, readRow{
					name: label + ", one byte over the limit", input: newInput(), limit: fits - 1, tooBig: true,
				})
				rows = append(rows, readRow{
					name: label + ", far below the limit", input: newInput(), limit: math.MaxInt32, want: body,
				})
			}
		}
	}

	return rows
}

func TestRead(t *testing.T) {
	t.Parallel()

	tests := append([]readRow{
		{name: "empty", input: strings.NewReader(""), limit: 4},
		{name: "below the limit", input: strings.NewReader(textABC), limit: 4, want: textABC},
		{name: nameAtLimit, input: strings.NewReader(atLimit), limit: 4, want: atLimit},
		{name: nameOver, input: strings.NewReader(textABCDE), limit: 4, tooBig: true},
		{name: "zero limit, empty", input: strings.NewReader(""), limit: 0},
		{name: "zero limit, one byte", input: strings.NewReader("a"), limit: 0, tooBig: true},
		{name: "no limit in practice", input: strings.NewReader(textABC), limit: math.MaxInt64, want: textABC},
		{name: nameReadError, input: failing{}, limit: 4, failure: errBroken},
	}, chunkBoundaryRows()...)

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

func TestReadPrefix(t *testing.T) {
	t.Parallel()

	tests := []struct {
		input   io.Reader
		failure error
		name    string
		want    string
		limit   int64
	}{
		{name: "below the limit", input: strings.NewReader(textABC), limit: 4, want: textABC},
		{name: nameAtLimit, input: strings.NewReader(atLimit), limit: 4, want: atLimit},
		{name: nameOver, input: strings.NewReader(textABCDE), limit: 4, want: atLimit},
		{name: "zero limit", input: strings.NewReader("a"), limit: 0},
		{
			name: "read error after some bytes", input: io.MultiReader(strings.NewReader("ab"), failing{}), limit: 4,
			want: "ab", failure: errBroken,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := boundedio.ReadPrefix(tt.input, tt.limit)

			if tt.failure != nil {
				require.ErrorIs(t, err, tt.failure)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.want, string(got))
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
		{name: nameOver, body: strings.NewReader(textABCDE), tooBig: true},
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
			input: strings.NewReader(textABCDE),
			size:  2,
			limit: 4, tooBig: true,
		},
		{name: "longer by one at the limit", input: strings.NewReader(textABCDE), size: 4, limit: 4, tooBig: true},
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
			input: strings.NewReader(textABCDE),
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

// step is one answer of a scripted reader: up to len(data) bytes with err.
type step struct {
	err  error
	data string
}

// scripted answers each Read with the next step (what does not fit in the buffer is kept for the next call), and
// records the size of the buffers that it was offered. After its last step it ends with [io.EOF].
type scripted struct {
	steps   []step
	offered []int
}

func (s *scripted) Read(dst []byte) (int, error) {
	s.offered = append(s.offered, len(dst))

	if len(s.steps) == 0 {
		return 0, io.EOF
	}

	current := &s.steps[0]
	copied := copy(dst, current.data)
	current.data = current.data[copied:]

	if current.data != "" {
		return copied, nil
	}

	err := current.err
	s.steps = s.steps[1:]

	return copied, err
}

// ReadSized answers as Read does for the same stream whatever the declared size is: the data and the error that
// come with the same read, a read error that comes with the last bytes, and reads that return nothing.
func TestReadSized_SameAsRead(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		steps []step
		limit int64
	}{
		{name: "data with EOF", steps: []step{{data: textABC, err: io.EOF}}, limit: 8},
		{name: "data with an error", steps: []step{{data: textABC, err: errBroken}}, limit: 8},
		{name: "data, then data with an error", steps: []step{{data: "ab"}, {data: "c", err: errBroken}, {}}, limit: 8},
		{name: "data, then data with EOF", steps: []step{{data: "ab"}, {data: "c", err: io.EOF}}, limit: 8},
		{name: "data with a wrapped EOF", steps: []step{{data: textABC, err: errWrappedEOF}}, limit: 8},
		{name: "reads of nothing between data", steps: []step{{}, {}, {data: "ab"}, {}, {}, {data: "c"}, {}}, limit: 8},
		{name: "reads of nothing, then an error", steps: []step{{}, {}, {}, {err: errBroken}}, limit: 8},
		{name: "reads of nothing, then EOF", steps: []step{{}, {}, {}, {err: io.EOF}}, limit: 8},
		{name: "over the limit with an error", steps: []step{{data: textABCDE, err: errBroken}}, limit: 4},
		{name: "over the limit with EOF", steps: []step{{data: textABCDE, err: io.EOF}}, limit: 4},
		{name: "at the limit with an error", steps: []step{{data: atLimit, err: errBroken}}, limit: 4},
		{name: "an error at once", steps: []step{{err: errBroken}}, limit: 4},
		{name: "no data", steps: nil, limit: 4},
	}

	for _, tt := range tests {
		for _, size := range []int64{1, 2, 3, 4, 5, 6, smallBodyForTest - 1, smallBodyForTest, smallBodyForTest + 1} {
			t.Run(fmt.Sprintf("%s, declared %d", tt.name, size), func(t *testing.T) {
				t.Parallel()

				want, wantErr := boundedio.Read(&scripted{steps: slicesClone(tt.steps)}, tt.limit)
				got, gotErr := boundedio.ReadSized(&scripted{steps: slicesClone(tt.steps)}, size, tt.limit)

				assert.Equal(t, string(want), string(got))
				assert.Equal(t, want == nil, got == nil)
				assert.Equal(t, wantErr == nil, gotErr == nil, "want %v, got %v", wantErr, gotErr)
				assert.Equal(t, boundedio.TooLarge(wantErr), boundedio.TooLarge(gotErr))

				if wantErr != nil && !boundedio.TooLarge(wantErr) {
					require.EqualError(t, gotErr, wantErr.Error())
					require.ErrorIs(t, gotErr, errors.Unwrap(wantErr))
				}
			})
		}
	}
}

func slicesClone(in []step) []step { return append([]step(nil), in...) }

// offering is a reader that serves a stream of the given length in pieces of at most piece bytes and records the
// size of every buffer that it was offered.
type offering struct {
	offered []int
	left    int
	piece   int
}

func (o *offering) Read(dst []byte) (int, error) {
	o.offered = append(o.offered, len(dst))

	if o.left == 0 {
		return 0, io.EOF
	}

	count := min(len(dst), o.left, o.piece)
	for i := range count {
		dst[i] = 'x'
	}

	o.left -= count

	return count, nil
}

// A declared length is not trusted: above smallBody the reader is offered what [Read] offers for the same stream, at
// or below it the first buffer is at most smallBody, and a stream that is not longer than declared is offered at
// most smallBody and one probe byte.
func TestReadSized_OfferedBuffers(t *testing.T) {
	t.Parallel()

	const declaredMax = 1 << 20

	for _, declared := range []int64{1, 100, smallBodyForTest - 1, smallBodyForTest, smallBodyForTest + 1, declaredMax} {
		for _, actual := range []int{0, 10, smallBodyForTest, 3 * smallBodyForTest} {
			t.Run(fmt.Sprintf("declared %d, sent %d", declared, actual), func(t *testing.T) {
				t.Parallel()

				plain := &offering{left: actual, piece: 512}
				sized := &offering{left: actual, piece: 512}

				want, wantErr := boundedio.Read(plain, declaredMax)
				got, gotErr := boundedio.ReadSized(sized, declared, declaredMax)

				require.NoError(t, wantErr)
				require.NoError(t, gotErr)
				assert.Len(t, got, len(want))

				if declared <= smallBodyForTest {
					assert.LessOrEqual(t, sized.offered[0], smallBodyForTest)

					if int64(actual) <= declared {
						assert.LessOrEqual(t, slices.Max(sized.offered), smallBodyForTest+1)
					}

					return
				}

				assert.LessOrEqual(t, slices.Max(sized.offered), slices.Max(plain.offered))
			})
		}
	}
}
