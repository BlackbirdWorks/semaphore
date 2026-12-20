package corehttp_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
)

// unordered is a flag set that does not evaluate in key order: the all flags answer takes the path of the table of
// the states, the one that the ordered answer replaces.
type unordered struct{ service.FlagSet }

type unorderedResolver struct{ service.FlagSetResolver }

// Capabilities is the capabilities of the flag set without the ordered evaluation.
func (u unordered) Capabilities() service.FlagSetCapabilities {
	caps := u.FlagSet.Capabilities()
	caps.Ordered = nil

	return caps
}

// FlagSet is the flag set of the key, without the ordered evaluation.
//
//nolint:ireturn // implements service.FlagSetResolver
func (u unorderedResolver) FlagSet(key string) (service.FlagSet, error) {
	set, err := u.FlagSetResolver.FlagSet(key)
	if err != nil {
		return nil, fmt.Errorf("the flag set of the key: %w", err)
	}

	return unordered{set}, nil
}

func TestAllFlags_OrderedAnswerIsTheTableAnswer(t *testing.T) {
	t.Parallel()

	kinds := valueKinds()
	named := func(n int, kind, prefix string) string {
		return strings.ReplaceAll(valueFlagsYAML(n, kinds[kind]), "flag-", prefix)
	}
	mixed := valueFlagsYAML(3, kinds["object-small"]) + named(3, "array", "arr-") + named(3, "float", "flt-") +
		named(2, "string", "str-") + named(12, "boolean", "b-")

	tests := []struct {
		name      string
		yaml      string
		body      string
		wantFlags int
	}{
		{
			name: "every flag", yaml: mixed, wantFlags: 23,
			body: `{"evaluationContext":{"key":"user-1","custom":{"tier":"vip"}}}`,
		},
		{name: "default flags", yaml: "", body: `{"evaluationContext":{"key":"user-1"}}`, wantFlags: 9},
		{
			name: "a list with an unknown name and a duplicate", yaml: mixed,
			body: `{"evaluationContext":{"key":"user-1","custom":{"tier":"vip",` +
				`"semaphore":{"flagList":["str-0","b-3","nope","str-0","arr-1"]}}}}`,
			wantFlags: 3,
		},
		{
			name: "a list of unknown names", yaml: mixed,
			body: `{"evaluationContext":{"key":"user-1","custom":{"semaphore":{"flagList":["x","y"]}}}}`,
		},
		{
			name: "a thousand booleans", yaml: valueFlagsYAML(1000, kinds["boolean"]),
			body: `{"evaluationContext":{"key":"u"}}`, wantFlags: 1000,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newV2With(t, &v2Options{flags: tt.yaml})
			adapter := corehttp.NewAdapter(rig.source)

			answer := func(resolver service.FlagSetResolver) (int, string) {
				const target = "/v1/allflags"

				req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, target, strings.NewReader(tt.body))
				req.Header.Set(contentType, "application/json")
				req.Header.Set(xAPIKey, tenantKey)

				rec := httptest.NewRecorder()
				require.NoError(t, semaphore.NewAllFlags(resolver, &metric.Metrics{}).Handler(rec, req))

				return rec.Code, rec.Body.String()
			}

			wantCode, want := answer(unorderedResolver{adapter})
			gotCode, got := answer(adapter)

			assert.Equal(t, http.StatusOK, wantCode)
			assert.Equal(t, tt.wantFlags, strings.Count(got, `"variationType"`))
			assert.Equal(t, wantCode, gotCode)
			assert.Equal(t, want, got)
			assert.True(t, strings.HasSuffix(got, "\n"))
		})
	}
}
