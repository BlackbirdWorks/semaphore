package ofrep_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/handler/ofrep"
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
	ofrepContext = `{"context":{"targetingKey":"u"}}`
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

func TestEncodedValues(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		flag       string
		wantBody   string
		wantAbsent string
		bulk       bool
	}{
		{name: "single takes the stored bytes", flag: arrayFlag, wantBody: `"value":` + splicedValue},
		{name: "single of a flag with none stored encodes the value", flag: numberFlag, wantBody: `"value":`,
			wantAbsent: splicedValue},
		{name: "bulk takes the stored bytes of the flag that has them", bulk: true,
			wantBody: `{"key":"array-flag","value":` + splicedValue},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := mock.FileConfig(configFlagsLocation)
			set, err := mock.NewDefault(t, &cfg).FlagSet("")
			require.NoError(t, err)

			stored, err := flagstate.EncodeValue([]any{"spliced"})
			require.NoError(t, err)

			ctrl := ofrep.NewOFREPEvaluate(&mock.Resolver{Set: encodedSet{FlagSet: set, stored: stored}},
				&metric.Metrics{}, ofrep.EventStream{})

			path := ofrepEvaluatePrefix + tt.flag
			if tt.bulk {
				path = "/ofrep/v1/evaluate/flags"
			}

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(ofrepContext))
			req.SetPathValue("flagKey", tt.flag)
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

			rec := httptest.NewRecorder()

			if tt.bulk {
				require.NoError(t, ctrl.BulkEvaluate(rec, req))
			} else {
				require.NoError(t, ctrl.Evaluate(rec, req))
			}

			assert.Equal(t, http.StatusOK, rec.Code)
			assert.Contains(t, rec.Body.String(), tt.wantBody)

			if tt.wantAbsent != "" {
				assert.NotContains(t, rec.Body.String(), tt.wantAbsent)
			}
		})
	}
}

// Capabilities states what the stub has: nothing of the flag set it wraps.
func (s encodedSet) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{Values: s}
}
