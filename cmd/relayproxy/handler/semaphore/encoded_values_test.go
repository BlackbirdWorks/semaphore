package semaphore_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	controller "github.com/blackbirdworks/semaphore/cmd/relayproxy/handler/semaphore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/testdata/mock"
	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/internal/protocol"
)

const (
	arrayFlag    = "array-flag"
	arrayVariant = "Default"
	splicedValue = `["spliced"]`
	evalRequest  = `{"evaluationContext":{"key":"u","custom":{}},"defaultValue":false}`
)

// encodedSet is a flag set that stores the encoding of one variation: a value that the handlers can only have taken
// from the stored bytes (it is not what the flag holds).
type encodedSet struct {
	service.FlagSet

	stored flagstate.EncodedValue
}

func (e encodedSet) EncodedValue(flagKey, variation string) flagstate.EncodedValue {
	if flagKey == arrayFlag && variation == arrayVariant {
		return e.stored
	}

	return flagstate.EncodedValue{}
}

func encodedResolver(t *testing.T) *mock.Resolver {
	t.Helper()

	cfg := mock.FileConfig(configFlagsLocation)
	manager := mock.NewDefault(t, &cfg)

	set, err := manager.FlagSet("")
	require.NoError(t, err)

	stored, err := flagstate.EncodeValue([]any{"spliced"})
	require.NoError(t, err)

	return &mock.Resolver{Set: encodedSet{FlagSet: set, stored: stored}}
}

func TestEncodedValues(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		flag       string
		wantBody   string
		wantAbsent string
	}{
		{name: "flag eval takes the stored bytes", flag: arrayFlag, wantBody: `"value":` + splicedValue},
		{name: "flag eval of a flag with none stored encodes the value", flag: "number-flag", wantBody: `"value":`,
			wantAbsent: splicedValue},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctrl := controller.NewFlagEval(encodedResolver(t), &metric.Metrics{})
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/feature/"+tt.flag+"/eval",
				strings.NewReader(evalRequest))
			req.SetPathValue("flagKey", tt.flag)
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

			rec := httptest.NewRecorder()
			require.NoError(t, ctrl.Handler(rec, req))
			assert.Contains(t, rec.Body.String(), tt.wantBody)

			if tt.wantAbsent != "" {
				assert.NotContains(t, rec.Body.String(), tt.wantAbsent)
			}
		})
	}

	t.Run("all flags takes the stored bytes of the flag that has them", func(t *testing.T) {
		t.Parallel()

		ctrl := controller.NewAllFlags(encodedResolver(t), &metric.Metrics{})
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/allflags",
			strings.NewReader(`{"evaluationContext":{"key":"u","custom":{}}}`))
		req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

		rec := httptest.NewRecorder()
		require.NoError(t, ctrl.Handler(rec, req))
		assert.Equal(t, 1, strings.Count(rec.Body.String(), splicedValue), "the stored bytes, once")
		assert.Contains(t, rec.Body.String(), `"number-flag":{"value":`)
	})
}

// Capabilities states what the stub has: nothing of the flag set it wraps.
func (s encodedSet) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{Values: s}
}
