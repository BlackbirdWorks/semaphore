package corehttp_test

import (
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The data collector takes every field of an event from the client, so the route bounds them: an event with a variation
// or a source over the bound is dropped and counted as oversized, the other events of the request are exported, and the
// answer is the one of an accepted request.
func TestCollector_ClientBounds(t *testing.T) {
	t.Parallel()

	long := strings.Repeat("k", 4096)

	feature := `{"kind":"feature","contextKind":"user","userKey":"u","creationDate":1680246000,` +
		`"key":%q,"variation":"v","value":true,"default":false,"version":"1","source":%q}`
	variation := `{"kind":"feature","contextKind":"user","userKey":"u","creationDate":1680246000,` +
		`"key":"big-variation","variation":%q,"value":true,"default":false,"version":"1","source":"SERVER"}`

	tests := []struct {
		name          string
		oversized     string
		wantKey       string
		wantBody      string
		wantStatus    int
		wantOversized uint64
	}{
		{
			name:          "source of 4096 bytes",
			oversized:     fmt.Sprintf(feature, "big-source", long),
			wantKey:       "normal",
			wantBody:      `{"ingestedContentCount":1}`,
			wantStatus:    http.StatusOK,
			wantOversized: 1,
		},
		{
			name:          "variation of 4096 bytes",
			oversized:     fmt.Sprintf(variation, long),
			wantKey:       "normal",
			wantBody:      `{"ingestedContentCount":1}`,
			wantStatus:    http.StatusOK,
			wantOversized: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newV2(t)

			normal := fmt.Sprintf(feature, "normal", "SERVER")
			body := `{"events":[` + tt.oversized + `,` + normal + `]}`

			status, _, answer := do(t, http.MethodPost, rig.url+pathCollector, body, keyHeader(tenantKey))
			require.Equal(t, tt.wantStatus, status)
			assert.JSONEq(t, tt.wantBody, string(answer))

			assert.Equal(t, tt.wantKey, awaitEvent(t, rig).Key, "the normal event is exported")

			dropped := rig.core.Status().Events.Queue.Dropped
			assert.Equal(t, tt.wantOversized, dropped.Oversized, "the oversized event is counted")
			assert.Equal(t, uint64(1), rig.core.Status().Events.Queue.Accepted, "only the normal event is queued")

			assert.Empty(t, rig.events.got, "the oversized event is not exported")
		})
	}
}
