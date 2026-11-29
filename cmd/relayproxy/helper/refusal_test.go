package helper_test

import (
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/helper"
	"github.com/blackbirdworks/semaphore/internal/protocol"
)

func TestQueryValue(t *testing.T) {
	t.Parallel()

	const uuid = "0b3c1a52-9f1e-4d5a-8f0e-2a6d7c1b9e44"

	long := strings.Repeat("k", 64<<10)

	tests := []struct {
		name  string
		query string
		want  string
	}{
		{name: "plain string key", query: "apiKey=tenant-key", want: "tenant-key"},
		{name: "UUID shaped key", query: "apiKey=" + uuid, want: uuid},
		{name: "among other parameters", query: "a=1&apiKey=k&b=2", want: "k"},
		{name: "the first one wins", query: "apiKey=first&apiKey=second", want: "first"},
		{name: "escaped value", query: "apiKey=a%20b%2Bc+d", want: "a b+c d"},
		{name: "escaped name", query: "api%4Bey=k", want: "k"},
		{name: "bad escape in another pair is skipped", query: "x=%zz&apiKey=k", want: "k"},
		{name: "bad escape in the value is skipped", query: "apiKey=%zz&apiKey=k", want: "k"},
		{name: "semicolon pair is skipped", query: "x=1;apiKey=bad&apiKey=k", want: "k"},
		{name: "other name", query: "apikey=k", want: ""},
		{name: "empty value", query: "apiKey=", want: ""},
		{name: "no value", query: "apiKey", want: ""},
		{name: "empty query", query: "", want: ""},
		{name: "empty pairs", query: "&&apiKey=k&&", want: "k"},
		{name: "64 KiB key", query: "apiKey=" + long, want: long},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, helper.QueryValue(tt.query, "apiKey"))
		})
	}
}

func TestWriteRefusal(t *testing.T) {
	t.Parallel()

	const body = `{"message":"Unauthorized"}` + "\n"

	tests := []struct {
		header         http.Header
		name           string
		method         string
		reqBody        string
		wantBody       string
		wantConnection string
		wantType       string
		proto          int
	}{
		{name: "no body", method: http.MethodGet, proto: 1, wantBody: body, wantType: protocol.MIMEApplicationJSON},
		{
			name: "a body closes the connection on HTTP/1", method: http.MethodPost, reqBody: "{}", proto: 1,
			wantBody: body, wantConnection: "close", wantType: protocol.MIMEApplicationJSON,
		},
		{
			name: "a body does not close an HTTP/2 connection", method: http.MethodPost, reqBody: "{}", proto: 2,
			wantBody: body, wantType: protocol.MIMEApplicationJSON,
		},
		{name: "HEAD sends the status only", method: http.MethodHead, proto: 1, wantBody: ""},
		{
			name: "the headers of a response that failed are dropped", method: http.MethodGet, proto: 1,
			header:   http.Header{"Content-Encoding": {"gzip"}, "Content-Length": {"9"}, "Content-Disposition": {"x"}},
			wantBody: body, wantType: protocol.MIMEApplicationJSON,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequestWithContext(t.Context(), tt.method, "/x", strings.NewReader(tt.reqBody))
			req.ProtoMajor = tt.proto

			rec := httptest.NewRecorder()
			maps.Copy(rec.Header(), tt.header)

			helper.WriteRefusal(rec, req, http.StatusUnauthorized, body)

			assert.Equal(t, http.StatusUnauthorized, rec.Code)
			assert.Equal(t, tt.wantBody, rec.Body.String())
			assert.Equal(t, tt.wantConnection, rec.Header().Get("Connection"))
			assert.Equal(t, tt.wantType, rec.Header().Get("Content-Type"))
			assert.Empty(t, rec.Header().Get("Content-Encoding"))
			assert.Empty(t, rec.Header().Get("Content-Length"))
			assert.Empty(t, rec.Header().Get("Content-Disposition"))
		})
	}
}

func TestHasBody(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name             string
		contentLength    string
		transferEncoding string
		want             bool
	}{
		{name: "none"},
		{name: "zero length", contentLength: "0"},
		{name: "a length", contentLength: "12", want: true},
		{name: "chunked", transferEncoding: "chunked", want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, helper.HasBody(tt.contentLength, tt.transferEncoding))
		})
	}
}

// The key of a stream is what [url.ParseQuery] gives for the parameter, whatever the query holds: escapes, plus signs,
// repeated and empty parameters, pairs that do not parse.
func FuzzQueryValue(f *testing.F) {
	for _, seed := range []string{
		"apiKey=k", "apiKey=a%20b+c", "apiKey=&apiKey=k", "apiKey=%zz&apiKey=k", "x=1;apiKey=bad&apiKey=k",
		"api%4Bey=k", "apiKey", "&&apiKey=k&&", "apiKey=a=b", "apiKey=%", "apiKey=%4", "a%zz=1&apiKey=k", "=apiKey",
		"apiKey=k&apiKey=j", "apiKey==", "apiKey=%00%ff", "apiKey=\x00", "apiKey=é", "\xff=1&apiKey=k",
	} {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, query string) {
		parsed, _ := url.ParseQuery(query)

		assert.Equal(t, parsed.Get("apiKey"), helper.QueryValue(query, "apiKey"), "query %q", query)
	})
}
