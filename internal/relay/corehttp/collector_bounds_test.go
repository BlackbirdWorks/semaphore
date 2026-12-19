package corehttp_test

import (
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	keyNormal = "bool-flag"
	bodyOne   = `{"ingestedContentCount":1}`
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
		`"key":"string-flag","variation":%q,"value":true,"default":false,"version":"1","source":"SERVER"}`

	valueEvent := func(value string) string {
		return `{"kind":"feature","contextKind":"user","userKey":"u","creationDate":1680246000,` +
			`"key":"json-flag","variation":"v","value":` + value + `,"default":false,"version":"1","source":"SERVER"}`
	}

	nested := func(levels int) string {
		return strings.Repeat(`{"a":`, levels) + `"d"` + strings.Repeat("}", levels)
	}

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
			oversized:     fmt.Sprintf(feature, "number-flag", long),
			wantKey:       keyNormal,
			wantBody:      bodyOne,
			wantStatus:    http.StatusOK,
			wantOversized: 1,
		},
		{name: "value of 100 KiB", oversized: valueEvent(`"` + strings.Repeat("x", 100<<10) + `"`),
			wantKey: keyNormal, wantBody: bodyOne, wantStatus: http.StatusOK, wantOversized: 1},
		{name: "value nested 65 levels", oversized: valueEvent(nested(65)),
			wantKey: keyNormal, wantBody: bodyOne, wantStatus: http.StatusOK, wantOversized: 1},
		{
			name:          "variation of 4096 bytes",
			oversized:     fmt.Sprintf(variation, long),
			wantKey:       keyNormal,
			wantBody:      bodyOne,
			wantStatus:    http.StatusOK,
			wantOversized: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newV2(t)

			normal := fmt.Sprintf(feature, keyNormal, "SERVER")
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

// The value of a collector event is a copy of the flag value of the operator, so a realistic JSON value is kept
// whatever its shape: only its total size is bounded.
func TestCollector_ClientValueKept(t *testing.T) {
	t.Parallel()

	flatItems := make([]string, 100)
	listItems := make([]string, 100)

	for i := range 100 {
		flatItems[i] = fmt.Sprintf(`"key-%d":"value-%d"`, i, i)
		listItems[i] = fmt.Sprintf(`"item-%d"`, i)
	}

	flat := "{" + strings.Join(flatItems, ",") + "}"
	list := "[" + strings.Join(listItems, ",") + "]"

	tests := []struct {
		name  string
		value string
	}{
		{name: "flat object of 100 keys", value: flat},
		{name: "configuration of 100 keys and 6 levels",
			value: strings.Repeat(`{"n":`, 5) + flat + strings.Repeat("}", 5)},
		{name: "list of 100 strings", value: list},
		{name: "string of 2000 characters", value: `"` + strings.Repeat("x", 2000) + `"`},
		{name: "object nested 9 levels", value: strings.Repeat(`{"a":`, 9) + `"d"` + strings.Repeat("}", 9)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newV2(t)

			event := `{"kind":"feature","contextKind":"user","userKey":"u","creationDate":1680246000,` +
				`"key":"json-flag","variation":"v","value":` + tt.value + `,"default":false,"version":"1","source":"SERVER"}`

			status, _, answer := do(t, http.MethodPost, rig.url+pathCollector, `{"events":[`+event+`]}`,
				keyHeader(tenantKey))
			require.Equal(t, http.StatusOK, status)
			assert.JSONEq(t, bodyOne, string(answer))

			assert.Equal(t, "json-flag", awaitEvent(t, rig).Key, "the event is exported")
			assert.Zero(t, rig.core.Status().Events.Queue.Dropped.Oversized, "nothing is counted as oversized")
		})
	}
}
