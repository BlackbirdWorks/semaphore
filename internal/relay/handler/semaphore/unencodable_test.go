package semaphore_test

import (
	"context"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
	controller "github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testdata/mock"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

// nanStates is a flag set whose answer for all flags holds a value that has no JSON encoding.
type nanStates struct{ service.FlagSet }

func (nanStates) AllFlagsState(context.Context, ffcontext.Context) flagstate.AllFlags {
	all := flagstate.NewAllFlags()
	all.AddFlag("f", &flagstate.FlagState{
		Value: math.NaN(), VariationType: "on", Timestamp: 0, TrackEvents: false, Failed: false, ErrorCode: "",
		ErrorDetails: "", Reason: flagdef.ReasonStatic, Metadata: nil, SegmentStatus: segment.Status(0),
	})

	return all
}

func (nanStates) Capabilities() service.FlagSetCapabilities { return service.FlagSetCapabilities{} }

// An answer that cannot be encoded is an error: no 200 is sent before the body is built, so the client never reads a
// 200 with an error body.
func TestAllFlags_UnencodableValueIsNotAnOKAnswer(t *testing.T) {
	t.Parallel()

	cfg := mock.LogExporter(mock.FileConfig(testdataDir + configFlagsYaml))
	sets := mock.NewDefault(t, &cfg).WithWrap(func(engine mock.Engine) service.FlagSet {
		return nanStates{FlagSet: engine}
	})
	ctrl := controller.NewAllFlags(sets, &metric.Metrics{})

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/allflags",
		strings.NewReader(`{"evaluationContext":{"key":"u"}}`))
	req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

	rec := httptest.NewRecorder()
	err := ctrl.Handler(rec, req)

	require.ErrorContains(t, err, "writing the response of all flags")
	assert.Empty(t, rec.Header().Get(protocol.HeaderContentType), "no status or type was sent")
	assert.Empty(t, rec.Body.String())
}

// A configuration that cannot be encoded is a 500 with the error body, not a failure inside the response writer.
func TestFlagConfiguration_UnencodableFlagIsAnErrorAnswer(t *testing.T) {
	t.Parallel()

	set := &stubSet{flags: map[string]flagdef.Flag{"bad": stubFlag{}}}
	ctrl := controller.NewAPIFlagConfiguration(&mock.Resolver{Set: set}, &metric.Metrics{})

	out, err := ctrl.Handle(t.Context(), &controller.FlagConfigurationInput{
		Request: controller.NewRequest("", protocol.MIMEApplicationJSON),
		RawBody: []byte(`{}`),
	})
	require.NoError(t, err)
	assert.Equal(t, http.StatusInternalServerError, out.Status)
	assert.Equal(t, controller.FlagConfigErrorRetrievingFlags, out.Body.ErrorCode)
	assert.Nil(t, out.Body.Flags)
}
