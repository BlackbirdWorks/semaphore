package boundedio_test

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
)

// wrappingWriter is a middleware writer that hides the methods of the server writer and only offers Unwrap, like the
// writers of the logging, tracing and metrics middleware.
type wrappingWriter struct {
	http.ResponseWriter
}

func (w wrappingWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// A body cut at the limit closes the connection, also when the handler gets a wrapped writer: the next request of the
// client uses a new connection. The body is only a little over the limit, so a server that does not close drains the
// rest and reuses the connection.
func TestLimitBody_ClosesConnectionBehindWrappedWriter(t *testing.T) {
	t.Parallel()

	const limit = 16

	tests := []struct {
		read func(w http.ResponseWriter, r *http.Request) error
		name string
		wrap bool
	}{
		{name: "LimitBody, plain writer", wrap: false, read: readWithLimitBody},
		{name: "LimitBody, wrapped writer", wrap: true, read: readWithLimitBody},
		{name: "ReadBody, plain writer", wrap: false, read: readWithReadBody},
		{name: "ReadBody, wrapped writer", wrap: true, read: readWithReadBody},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tt.wrap {
					w = wrappingWriter{ResponseWriter: w}
				}

				err := tt.read(w, r)
				if err != nil {
					w.WriteHeader(http.StatusRequestEntityTooLarge)
				}
			}))
			t.Cleanup(server.Close)

			var reused []bool

			for range 2 {
				trace := &httptrace.ClientTrace{
					GotConn: func(info httptrace.GotConnInfo) { reused = append(reused, info.Reused) },
				}
				ctx := httptrace.WithClientTrace(t.Context(), trace)
				// a reader that is not a known type sends the body chunked
				body := io.NopCloser(strings.NewReader(strings.Repeat("x", limit*2)))

				req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL, body)
				require.NoError(t, err)

				resp, err := server.Client().Do(req)
				require.NoError(t, err)
				_, err = io.Copy(io.Discard, resp.Body)
				require.NoError(t, err)
				require.NoError(t, resp.Body.Close())
				assert.Equal(t, http.StatusRequestEntityTooLarge, resp.StatusCode)
			}

			assert.Equal(t, []bool{false, false}, reused, "the second request is on a new connection")
		})
	}
}

func readWithLimitBody(w http.ResponseWriter, r *http.Request) error {
	boundedio.LimitBody(w, r, 16)

	_, err := io.ReadAll(r.Body)
	if err != nil {
		return fmt.Errorf("read limited body: %w", err)
	}

	return nil
}

func readWithReadBody(w http.ResponseWriter, r *http.Request) error {
	_, err := boundedio.ReadBody(w, r.Body, 16)
	if err != nil {
		return fmt.Errorf("read body: %w", err)
	}

	return nil
}
