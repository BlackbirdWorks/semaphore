package httpstore_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/httpstore"
)

// rawServer answers every connection with the bytes of reply and closes it. The listener is open from the start.
func rawServer(t *testing.T, reply string) string {
	t.Helper()

	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = lis.Close() })

	go func() {
		for {
			conn, acceptErr := lis.Accept()
			if acceptErr != nil {
				return
			}

			go func() {
				defer func() { _ = conn.Close() }()

				buf := make([]byte, 4096)
				_, _ = conn.Read(buf)
				_, _ = conn.Write([]byte(reply))
			}()
		}
	}()

	return "http://" + lis.Addr().String()
}

// TestHTTPStore_BodyEnd: a body is complete only when the protocol says so. One that only the close of the connection
// delimits cannot be told from a cut one, and the flag set file has no checksum of its own, so it is refused.
func TestHTTPStore_BodyEnd(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		reply string
		want  httpWant
	}{
		{
			name:  "delimited by the close of the connection (HTTP/1.1)",
			reply: "HTTP/1.1 200 OK\r\nConnection: close\r\nETag: \"v1\"\r\n\r\n{\"generation\": 1, \"obj",
			want: httpWant{
				fetchError: true, reason: objectstore.ReasonDenied, cause: httpstore.ErrHTTPUnboundedBody,
			},
		},
		{
			name:  "delimited by the close of the connection (HTTP/1.0)",
			reply: "HTTP/1.0 200 OK\r\n\r\n{\"generation\": 1, \"obj",
			want: httpWant{
				fetchError: true, reason: objectstore.ReasonDenied, cause: httpstore.ErrHTTPUnboundedBody,
			},
		},
		{
			name:  "chunked, cut before the last chunk",
			reply: "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n",
			want:  httpWant{fetchError: true, reason: objectstore.ReasonError, retryable: true},
		},
		{
			name:  "chunked, complete",
			reply: "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\n\r\n",
			want:  httpWant{body: helloBody},
		},
		{
			name:  "announced length, complete",
			reply: "HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello",
			want:  httpWant{body: helloBody},
		},
		{
			name:  "announced length, cut",
			reply: "HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\nhello",
			want:  httpWant{fetchError: true, reason: objectstore.ReasonError, retryable: true},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := storeOn(t, rawServer(t, tt.reply), nil)

			obj, err := getHTTP(t.Context(), store, "a", "")

			assertHTTP(t, &tt.want, obj, err)
		})
	}
}

// TestHTTPStore_ConcurrentUse: one store serves many readers at once (run with -race).
func TestHTTPStore_ConcurrentUse(t *testing.T) {
	t.Parallel()

	srv, log := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"`+r.URL.Path+`"`)

		if r.Header.Get("If-None-Match") == `"`+r.URL.Path+`"` {
			w.WriteHeader(http.StatusNotModified)

			return
		}

		_, _ = w.Write([]byte(r.URL.Path))
	}))
	store := storeOn(t, srv.URL, nil)

	const workers = 16

	var wg sync.WaitGroup

	for i := range workers {
		wg.Go(func() {
			key := "k" + strconv.Itoa(i%4)

			for range 20 {
				obj, err := getHTTP(t.Context(), store, key, "")
				if assert.NoError(t, err) {
					assert.Equal(t, "/"+key, string(obj.Bytes))
				}

				_, err = getHTTP(t.Context(), store, key, obj.ETag)
				assert.ErrorIs(t, err, objectstore.ErrNotModified)
			}
		})
	}

	wg.Wait()
	assert.Equal(t, workers*20*2, log.count())
}

// TestHTTPStoreConfig_PrintsNoHeaderValue: the setting that holds the resolved secrets shows none in any format.
func TestHTTPStoreConfig_PrintsNoHeaderValue(t *testing.T) {
	t.Parallel()

	cfg := &httpstore.Config{
		BaseURL: "https://example.test", Headers: map[string]string{headerAuth: secretAuth},
	}

	var logged bytes.Buffer

	slog.New(slog.NewJSONHandler(&logged, nil)).LogAttrs(t.Context(), slog.LevelInfo, "setting", slog.Any("cfg", cfg))

	encoded, err := json.Marshal(cfg.Headers)
	require.NoError(t, err)

	yamlHeaders, err := yaml.Marshal(cfg.Headers)
	require.NoError(t, err)

	for name, out := range map[string]string{
		"%v":      fmt.Sprintf("%v", cfg),
		verbPlus:  fmt.Sprintf(verbPlus, *cfg),
		verbSharp: fmt.Sprintf(verbSharp, *cfg),
		"%s":      fmt.Sprintf("%s", cfg.Headers),
		"json":    string(encoded),
		"yaml":    string(yamlHeaders),
		"slog":    logged.String(),
	} {
		assert.NotContains(t, out, "CANARY", name)
		assert.Contains(t, out, "redacted", name)
	}
}
