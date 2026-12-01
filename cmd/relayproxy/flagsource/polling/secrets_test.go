package polling_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/polling"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

// The failure of an HTTP store that the flag set names holds neither the value of its header nor the path of the
// request: not the events, not the status, not the log.
func TestSource_Poll_ErrorsOfAnHTTPStoreHoldNoSecret(t *testing.T) {
	t.Parallel()

	const (
		marker     = "tok-3a9f-do-not-print"
		markerPath = "private-9c41-path"
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "down "+marker, http.StatusServiceUnavailable)
	}))
	t.Cleanup(srv.Close)

	store, err := manifestreader.NewHTTPStore(&manifestreader.HTTPStoreConfig{
		BaseURL: srv.URL + "/" + markerPath, Headers: map[string]string{"Authorization": "Bearer " + marker},
	})
	require.NoError(t, err)

	t.Cleanup(func() { _ = store.Close() })

	var logged bytes.Buffer

	src, err := polling.New(&polling.Config{
		Backends: map[string]polling.Backend{"web": {Store: store}},
		Default:  &flagsource.SetFile{APIKeys: []string{"k"}, Flags: []flagsource.Entry{{Connection: "web", Key: "flags/a.yaml"}}},
		Logger:   slog.New(slog.NewJSONHandler(&logged, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	require.NoError(t, err)

	events, passErr := pass(t, src)
	require.ErrorIs(t, passErr, polling.ErrPass)

	dump, err := json.Marshal(events)
	require.NoError(t, err)

	status, err := json.Marshal(src.Stats())
	require.NoError(t, err)

	assert.NotEmpty(t, logged.String(), "the failure is logged")

	for name, out := range map[string]string{
		"events": string(dump), "status": string(status), "log": logged.String(),
		"error": passErr.Error(), "verb": fmt.Sprintf("%+v", src.Stats()),
	} {
		assert.NotContains(t, out, marker, name)
		assert.NotContains(t, out, markerPath, name)
	}
}
