package helper_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/danielgtaylor/huma/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/helper"
)

var errBoom = errors.New("boom")

func TestHTTPError_Error(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err  *helper.HTTPError
		name string
		want string
	}{
		{name: "message", err: helper.NewHTTPError(http.StatusNotFound, "nf"), want: "code=404, message=nf"},
		{name: "no message", err: helper.NewHTTPError(http.StatusNotFound, ""), want: "code=404, message=Not Found"},
		{name: "wrapped", err: helper.WrapHTTPError(http.StatusBadRequest, errBoom),
			want: "code=400, message=Bad Request, err=boom"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.err.Error())
		})
	}
}

func TestWriteError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err         error
		name        string
		method      string
		wantBody    string
		wantStatus  int
		exposeError bool
	}{
		{name: "http error", err: helper.NewHTTPError(http.StatusTeapot, "tea"), method: http.MethodGet,
			wantStatus: http.StatusTeapot, wantBody: `{"message":"tea"}` + "\n"},
		{
			name:       "wrapped error hidden",
			err:        helper.WrapHTTPError(http.StatusBadRequest, errBoom),
			method:     http.MethodGet,
			wantStatus: http.StatusBadRequest,
			wantBody:   `{"message":"Bad Request"}` + "\n",
		},
		{name: "wrapped error exposed", err: helper.WrapHTTPError(http.StatusBadRequest, errBoom),
			method: http.MethodGet, exposeError: true, wantStatus: http.StatusBadRequest,
			wantBody: `{"message":"Bad Request","error":"boom"}` + "\n"},
		{name: "plain error", err: errBoom, method: http.MethodGet, wantStatus: http.StatusInternalServerError,
			wantBody: `{"message":"Internal Server Error"}` + "\n"},
		{name: "plain error exposed", err: errBoom, method: http.MethodGet, exposeError: true,
			wantStatus: http.StatusInternalServerError,
			wantBody:   `{"message":"Internal Server Error","error":"boom"}` + "\n"},
		{name: "status error", err: helper.ErrUnauthorized, method: http.MethodGet, wantStatus: http.StatusUnauthorized,
			wantBody: `{"message":"Unauthorized"}` + "\n"},
		{name: "head has no body", err: helper.ErrNotFound, method: http.MethodHead, wantStatus: http.StatusNotFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rec := httptest.NewRecorder()
			rec.Header().Set("Content-Length", "12")
			helper.WriteError(
				rec,
				httptest.NewRequestWithContext(t.Context(), tt.method, "/", nil),
				tt.err,
				tt.exposeError,
			)
			assert.Equal(t, tt.wantStatus, rec.Code)
			assert.Equal(t, tt.wantBody, rec.Body.String())
			assert.Empty(t, rec.Header().Get("Content-Length"))
		})
	}
}

func TestHandle(t *testing.T) {
	t.Parallel()

	tests := []struct {
		handler    func(http.ResponseWriter, *http.Request) error
		name       string
		wantBody   string
		wantStatus int
		cancelled  bool
	}{
		{
			name:       "error of a client that is gone: nothing is written",
			handler:    func(http.ResponseWriter, *http.Request) error { return errBoom },
			cancelled:  true,
			wantStatus: http.StatusOK,
			wantBody:   "",
		},
		{
			name:       "error",
			handler:    func(http.ResponseWriter, *http.Request) error { return errBoom },
			wantStatus: http.StatusInternalServerError,
			wantBody:   `{"message":"Internal Server Error"}` + "\n",
		},
		{
			name: "response written",
			handler: func(w http.ResponseWriter, _ *http.Request) error {
				return helper.WriteJSON(w, http.StatusCreated, map[string]int{"a": 1})
			},
			wantStatus: http.StatusCreated,
			wantBody:   `{"a":1}` + "\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			reqCtx, cancel := context.WithCancel(t.Context())
			defer cancel()

			if tt.cancelled {
				cancel()
			}

			rec := httptest.NewRecorder()
			helper.Handle(tt.handler, false).
				ServeHTTP(rec, httptest.NewRequestWithContext(reqCtx, http.MethodGet, "/",
					nil))
			assert.Equal(t, tt.wantStatus, rec.Code)
			assert.Equal(t, tt.wantBody, rec.Body.String())
		})
	}
}

func TestBindBody(t *testing.T) {
	t.Parallel()

	type payload struct {
		A int `json:"a"`
	}

	tests := []struct {
		name        string
		contentType string
		body        string
		wantMessage string
		want        payload
		wantCode    int
	}{
		{name: "json", contentType: "application/json", body: `{"a":2}`, want: payload{A: 2}},
		{
			name:        "json with charset",
			contentType: "application/json; charset=utf-8",
			body:        `{"a":3}`,
			want:        payload{A: 3},
		},
		{name: "empty body is not bound", contentType: textPlain, body: ""},
		{name: "other content type", contentType: textPlain, body: `{"a":2}`,
			wantCode: http.StatusUnsupportedMediaType, wantMessage: "Unsupported Media Type"},
		{name: "invalid json", contentType: "application/json", body: `{`,
			wantCode: http.StatusBadRequest, wantMessage: "Bad Request"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(tt.body))
			req.Header.Set("Content-Type", tt.contentType)

			var got payload

			err := helper.BindBody(req, &got)
			if tt.wantCode == 0 {
				require.NoError(t, err)
				assert.Equal(t, tt.want, got)

				// the same document, read before
				var raw payload

				require.NoError(t, helper.BindRawBody(tt.contentType, []byte(tt.body), &raw))
				assert.Equal(t, tt.want, raw)

				return
			}

			var he *helper.HTTPError
			require.ErrorAs(t, err, &he)
			assert.Equal(t, tt.wantCode, he.Code)
			assert.Equal(t, tt.wantMessage, he.Message)

			// the same document, read before
			var raw payload

			rawErr := helper.BindRawBody(tt.contentType, []byte(tt.body), &raw)

			var rawHE *helper.HTTPError
			require.ErrorAs(t, rawErr, &rawHE)
			assert.Equal(t, tt.wantCode, rawHE.Code)
			assert.Equal(t, tt.wantMessage, rawHE.Message)
		})
	}
}

func TestHTTPError_Accessors(t *testing.T) {
	t.Parallel()

	wrapped := helper.WrapHTTPError(http.StatusBadGateway, errBoom)

	assert.Equal(t, http.StatusBadGateway, wrapped.StatusCode())
	assert.Equal(t, http.StatusBadGateway, wrapped.GetStatus())
	assert.Equal(t, "application/json", wrapped.ContentType("application/json"))
	assert.Equal(t, errBoom, wrapped.Unwrap())
	require.ErrorIs(t, wrapped, errBoom)
	assert.NoError(t, helper.NewHTTPError(http.StatusNotFound, "nf").Unwrap())
}

func TestHTTPError_Schema(t *testing.T) {
	t.Parallel()

	registry := huma.NewMapRegistry("#/components/schemas/", huma.DefaultSchemaNamer)
	schema := helper.NewHTTPError(http.StatusNotFound, "nf").Schema(registry)

	require.NotNil(t, schema)
	assert.Equal(t, "#/components/schemas/ErrorBody", schema.Ref)
	assert.Contains(t, registry.Map(), "ErrorBody")
}

func TestWriteJSON(t *testing.T) {
	t.Parallel()

	tests := []struct {
		value      any
		name       string
		wantBody   string
		wantErr    string
		wantStatus int
	}{
		{name: "value", value: map[string]int{"a": 1}, wantStatus: http.StatusCreated, wantBody: "{\"a\":1}\n"},
		{name: "a value that is not JSON", value: make(chan int), wantStatus: http.StatusOK,
			wantErr: "encoding the JSON response"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rec := httptest.NewRecorder()
			code := tt.wantStatus

			err := helper.WriteJSON(rec, code, tt.value)

			assert.Equal(t, code, rec.Code)
			assert.Equal(t, "application/json", rec.Header().Get("Content-Type"))
			assert.Equal(t, tt.wantBody, rec.Body.String())

			if tt.wantErr != "" {
				assert.ErrorContains(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
		})
	}
}

type failingWriter struct{ header http.Header }

func (w failingWriter) Header() http.Header     { return w.header }
func (failingWriter) WriteHeader(int)           {}
func (failingWriter) Write([]byte) (int, error) { return 0, errWriteFailed }

var errWriteFailed = errors.New("the connection is closed")

func TestWriteJSON_ConnectionClosed(t *testing.T) {
	t.Parallel()

	err := helper.WriteJSON(failingWriter{header: http.Header{}}, http.StatusOK, map[string]int{"a": 1})
	require.ErrorIs(t, err, errWriteFailed)
}

func TestWriteJSONSized(t *testing.T) {
	t.Parallel()

	body := map[string][]int{"a": {1, 2, 3}, "b": nil, "<&>": {4}}

	plain := httptest.NewRecorder()
	require.NoError(t, helper.WriteJSON(plain, http.StatusOK, body))

	// the count only sizes the buffer: whatever it is, the bytes sent are the bytes of WriteJSON
	for _, flags := range []int{-1, 0, 1, 1000, 1 << 40} {
		t.Run("flags="+strconv.Itoa(flags), func(t *testing.T) {
			t.Parallel()

			rec := httptest.NewRecorder()

			require.NoError(t, helper.WriteJSONSized(rec, http.StatusOK, body, flags))
			assert.Equal(t, plain.Body.String(), rec.Body.String())
			assert.Equal(t, plain.Header(), rec.Header())
			assert.Equal(t, plain.Code, rec.Code)
		})
	}
}

func TestWriteJSONSized_Failures(t *testing.T) {
	t.Parallel()

	rec := httptest.NewRecorder()
	err := helper.WriteJSONSized(rec, http.StatusOK, make(chan int), 1)
	require.ErrorContains(t, err, "encoding the JSON response")

	err = helper.WriteJSONSized(failingWriter{header: http.Header{}}, http.StatusOK, map[string]int{"a": 1}, 1)
	require.ErrorIs(t, err, errWriteFailed)
}

func TestSizedBuffer(t *testing.T) {
	t.Parallel()

	const capped = 2 << 20

	tests := []struct {
		name    string
		flags   int
		wantMin int
		wantMax int
	}{
		{name: "negative", flags: -3, wantMax: 0},
		{name: "none", flags: 0, wantMax: 0},
		{name: "one", flags: 1, wantMin: 1, wantMax: 128},
		{name: "hundred", flags: 100, wantMin: 6400, wantMax: 8192},
		// a count that a client could make large never makes a large buffer
		{name: "huge", flags: 1 << 40, wantMin: 1 << 20, wantMax: capped},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			buf := helper.SizedBuffer(tt.flags)

			assert.Zero(t, buf.Len())
			assert.GreaterOrEqual(t, buf.Cap(), tt.wantMin)
			assert.LessOrEqual(t, buf.Cap(), tt.wantMax)
		})
	}
}
