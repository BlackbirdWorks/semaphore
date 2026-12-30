package corehttp_test

import (
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
)

// TestCollector_AnswerBytes pins the status and the exact bytes of the answer of the data collector for the batches
// that the hand-off to the exporters can refuse in part: the values are those of the relay before the batch hand-off.
func TestCollector_AnswerBytes(t *testing.T) {
	t.Parallel()

	event := func(key, source string) string {
		return `{"kind":"feature","contextKind":"user","userKey":"u","creationDate":1680246000,` +
			`"key":"` + key + `","variation":"v","value":true,"default":false,"version":"1","source":"` + source + `"}`
	}

	normal := event("bool-flag", "SERVER")
	oversized := event("bool-flag", strings.Repeat("k", 4096))

	tests := []struct {
		name       string
		batch      string
		wantBody   string
		budget     int
		wantStatus int
		capped     bool
	}{
		{name: "accepted batch", batch: normal + "," + normal, wantStatus: http.StatusOK,
			wantBody: `{"ingestedContentCount":2}` + "\n"},
		{name: "batch partly over the bound", batch: normal + "," + normal + "," + normal, capped: true, budget: 2,
			wantStatus: http.StatusOK, wantBody: `{"ingestedContentCount":2}` + "\n"},
		{name: "oversized event in the batch", batch: oversized + "," + normal, wantStatus: http.StatusOK,
			wantBody: `{"ingestedContentCount":1}` + "\n"},
		{name: "queue full", batch: normal + "," + normal, capped: true, budget: 0, wantStatus: http.StatusOK,
			wantBody: `{"ingestedContentCount":0}` + "\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newV2(t)
			url := rig.url

			if tt.capped {
				source := &capped{Core: rig.core, budget: tt.budget}
				srv, err := corehttp.New(
					source,
					&corehttp.Config{Settings: &api.Settings{InProcessEvaluation: true}, Streams: rig.streams},
				)
				require.NoError(t, err)

				url = serve(t, &srv)
			}

			status, _, answer := do(t, http.MethodPost, url+pathCollector, `{"events":[`+tt.batch+`]}`,
				keyHeader(tenantKey))
			assert.Equal(t, tt.wantStatus, status)
			assert.Equal(t, tt.wantBody, string(answer))
		})
	}
}
