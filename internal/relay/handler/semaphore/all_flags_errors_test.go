package semaphore_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

const bucketingText = "bucketing key at user.address.id is not a string"

// failingStates is a flag set whose answer for all flags holds a general evaluation error that names a bucketing key
// path, and a missing targeting key error.
type failingStates struct{ service.FlagSet }

func (failingStates) AllFlagsState(context.Context, ffcontext.Context) flagstate.AllFlags {
	all := flagstate.NewAllFlags()
	all.AddFlag("general", &flagstate.FlagState{
		Value: nil, VariationType: "SdkDefault", Timestamp: 0, TrackEvents: false, Failed: true,
		ErrorCode: flagdef.ErrorCodeGeneral, ErrorDetails: bucketingText, Reason: flagdef.ReasonError,
		Metadata: nil, SegmentStatus: segment.Status(0),
	})
	all.AddFlag("nokey", &flagstate.FlagState{
		Value:         nil,
		VariationType: "SdkDefault",
		Timestamp:     0,
		TrackEvents:   false,
		Failed:        true,
		ErrorCode:     flagdef.ErrorCodeTargetingKeyMissing,
		ErrorDetails:  "Error: Empty targeting key",
		Reason:        flagdef.ReasonError,
		Metadata:      nil,
		SegmentStatus: segment.Status(0),
	})

	return all
}

func (failingStates) Capabilities() service.FlagSetCapabilities { return service.FlagSetCapabilities{} }

// The all flags answer carries the fixed text of the single evaluation for a general error, not the text that names a
// bucketing key path, unless the server is at the debug level; the other codes keep the protocol text.
func TestAllFlags_GeneralErrorDetails(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		wantGeneral string
		options     []semaphore.Option
	}{
		{name: "not exposed", wantGeneral: `"errorDetails":"Error while evaluating the flag: general"`},
		{
			name: "exposed", options: []semaphore.Option{semaphore.WithExposeErrors(true)},
			wantGeneral: `"errorDetails":"` + bucketingText + `"`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := relaymock.LogFileConfig(testdataDir + configFlagsYaml)
			sets := relaymock.NewDefault(t, &cfg).WithWrap(func(engine relaymock.Engine) service.FlagSet {
				return failingStates{FlagSet: engine}
			})
			ctrl := semaphore.NewAllFlags(sets, &metric.Metrics{}, tt.options...)

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/allflags",
				strings.NewReader(`{"evaluationContext":{"key":"u"}}`))
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

			rec := httptest.NewRecorder()
			require.NoError(t, ctrl.Handler(rec, req))

			assert.Contains(t, rec.Body.String(), tt.wantGeneral)
			assert.Contains(t, rec.Body.String(), `"errorDetails":"Error: Empty targeting key"`)
		})
	}
}
