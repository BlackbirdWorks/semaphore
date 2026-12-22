package helper_test

import (
	"cmp"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

const textPlain = "text/plain"

// failingReader fails every read with err.
type failingReader struct{ err error }

// countingReader serves an endless stream of spaces and counts what it served.
type countingReader struct{ served int64 }

func (f failingReader) Read([]byte) (int, error) { return 0, f.err }

func TestBindBody_ReadFailure(t *testing.T) {
	t.Parallel()

	errTooLarge := helper.NewHTTPError(http.StatusRequestEntityTooLarge, "too large")

	tests := []struct {
		err         error
		name        string
		wantMessage string
		wantCode    int
	}{
		{name: "a body that can not be read is a 400", err: errBoom, wantCode: http.StatusBadRequest,
			wantMessage: "Bad Request"},
		{name: "a read error that has a status keeps it", err: errTooLarge,
			wantCode: http.StatusRequestEntityTooLarge, wantMessage: "too large"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", http.NoBody)
			req.Body = io.NopCloser(failingReader{err: tt.err})
			req.ContentLength = 10
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

			var target struct{}

			err := helper.BindBody(httptest.NewRecorder(), req, &target, helper.MaxBodyBytes)

			var httpErr *helper.HTTPError
			require.ErrorAs(t, err, &httpErr)
			require.ErrorIs(t, err, tt.err)
			assert.Equal(t, tt.wantCode, httpErr.Code)
			assert.Equal(t, tt.wantMessage, httpErr.Message)
		})
	}
}

func (c *countingReader) Read(buf []byte) (int, error) {
	for i := range buf {
		buf[i] = ' '
	}

	c.served += int64(len(buf))

	return len(buf), nil
}

// A body of more than MaxBodyBytes is a 413, announced or not; one at the limit is read; a stream with no end is cut
// near the limit, never read to its end.
func TestBindBody_Limit(t *testing.T) {
	t.Parallel()

	pad := func(size int) string { return `{"a":1}` + strings.Repeat(" ", size-len(`{"a":1}`)) }

	tests := []struct {
		body       io.Reader
		name       string
		length     int64
		wantStatus int
		wantServed int64
	}{
		{name: "at the limit", body: strings.NewReader(pad(helper.MaxBodyBytes)), length: helper.MaxBodyBytes},
		{
			name: "one byte over, announced", body: strings.NewReader(pad(helper.MaxBodyBytes + 1)),
			length: helper.MaxBodyBytes + 1, wantStatus: http.StatusRequestEntityTooLarge,
		},
		{
			name: "one byte over, not announced", body: strings.NewReader(pad(helper.MaxBodyBytes + 1)), length: -1,
			wantStatus: http.StatusRequestEntityTooLarge,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", tt.body)
			req.ContentLength = tt.length
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

			var target struct{ A int }

			err := helper.BindBody(httptest.NewRecorder(), req, &target, helper.MaxBodyBytes)
			if tt.wantStatus == 0 {
				require.NoError(t, err)
				assert.Equal(t, 1, target.A)

				return
			}

			var httpErr *helper.HTTPError
			require.ErrorAs(t, err, &httpErr)
			assert.Equal(t, tt.wantStatus, httpErr.Code)
		})
	}

	t.Run("a stream with no end is cut", func(t *testing.T) {
		t.Parallel()

		stream := &countingReader{}
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", stream)
		req.ContentLength = -1
		req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

		var target struct{}

		err := helper.BindBody(httptest.NewRecorder(), req, &target, helper.MaxBodyBytes)

		var httpErr *helper.HTTPError
		require.ErrorAs(t, err, &httpErr)
		assert.Equal(t, http.StatusRequestEntityTooLarge, httpErr.Code)
		assert.Less(t, stream.served, int64(helper.MaxBodyBytes)+(1<<20), "the stream was not read to an end")
	})
}

// TestBindBody_ConfiguredLimit: the limit is the argument; a body at it is read, one byte over is a 413 and an
// announced body over it is not read at all; zero or less is the default of 64 KiB.
func TestBindBody_ConfiguredLimit(t *testing.T) {
	t.Parallel()

	pad := func(size int) string { return `{"a":1}` + strings.Repeat(" ", size-len(`{"a":1}`)) }

	tests := []struct {
		name       string
		limit      int64
		size       int
		wantStatus int
		wantRead   bool
	}{
		{name: "lowered, at the limit", limit: 100, size: 100, wantRead: true},
		{name: "lowered, one byte over", limit: 100, size: 101, wantStatus: http.StatusRequestEntityTooLarge},
		{name: "raised, over the default", limit: 128 << 10, size: 100 << 10, wantRead: true},
		{
			name:       "raised, one byte over",
			limit:      128 << 10,
			size:       128<<10 + 1,
			wantStatus: http.StatusRequestEntityTooLarge,
		},
		{name: "zero is the default, at it", limit: 0, size: 64 << 10, wantRead: true},
		{name: "zero is the default, one byte over", limit: 0, size: 64<<10 + 1,
			wantStatus: http.StatusRequestEntityTooLarge},
		{name: "negative is the default", limit: -1, size: 64<<10 + 1, wantStatus: http.StatusRequestEntityTooLarge},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(pad(tt.size)))
			req.ContentLength = int64(tt.size)
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

			var target struct{ A int }

			err := helper.BindBody(httptest.NewRecorder(), req, &target, tt.limit)
			if tt.wantRead {
				require.NoError(t, err)
				assert.Equal(t, 1, target.A)

				return
			}

			var httpErr *helper.HTTPError
			require.ErrorAs(t, err, &httpErr)
			assert.Equal(t, tt.wantStatus, httpErr.Code)
			assert.Zero(t, target.A)
		})
	}
}

// TestBindBody_DeclaredOverTheLimitClosesTheConnection: a body refused by its declared length is not read, so the
// connection ends with the answer on HTTP/1 (net/http would otherwise read what it can of the body first and wait for
// a client that sends none); on HTTP/2 the header is not sent.
func TestBindBody_DeclaredOverTheLimitClosesTheConnection(t *testing.T) {
	t.Parallel()

	const limit = 1024

	tests := []struct {
		name        string
		contentType string
		protoMajor  int
		length      int64
		wantClose   bool
	}{
		{name: "HTTP/1 near the limit", protoMajor: 1, length: limit + 1, wantClose: true},
		{name: "HTTP/1 not JSON and over the limit", protoMajor: 1, length: limit + 1, contentType: textPlain,
			wantClose: true},
		{name: "HTTP/2 not JSON and over the limit", protoMajor: 2, length: limit + 1, contentType: textPlain},
		{name: "HTTP/1 not JSON and within the limit", protoMajor: 1, length: limit, contentType: textPlain},
		{name: "HTTP/2 near the limit", protoMajor: 2, length: limit + 1},
		{name: "HTTP/1 at the limit is read", protoMajor: 1, length: limit},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(`{}`))
			req.ProtoMajor, req.ContentLength = tt.protoMajor, tt.length
			req.Header.Set(protocol.HeaderContentType, cmp.Or(tt.contentType, protocol.MIMEApplicationJSON))

			rec := httptest.NewRecorder()

			var target map[string]any

			//nolint:errcheck // error ignored; test checks side effects or faults
			_ = helper.BindBody(rec, req, &target, limit)

			assert.Equal(t, tt.wantClose, rec.Header().Get("Connection") == "close")
		})
	}
}
