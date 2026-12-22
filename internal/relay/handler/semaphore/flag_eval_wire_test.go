package semaphore_test

import (
	"context"
	"encoding/json/jsontext"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/model"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

// answerSet is a flag set whose evaluation is a fixed result.
type answerSet struct {
	service.FlagSet

	result model.RawVarResult
}

func (a *answerSet) RawVariation(context.Context, string, ffcontext.Context, any) (model.RawVarResult, error) {
	return a.result, nil
}

func (*answerSet) Capabilities() service.FlagSetCapabilities { return service.FlagSetCapabilities{} }

// The answer of /v1/feature/{flagKey}/eval is byte for byte what the stock encoder writes for the result, for every
// kind of value.
func TestFlagEval_AnswerEqualsStockEncoding(t *testing.T) {
	t.Parallel()

	const big = int64(9007199254740993)

	tests := []struct {
		name     string
		value    any
		metadata map[string]any
		details  string
		// wantDetails is what the handler writes for the details (it hides the text of the engine)
		wantDetails string
		wantErr     bool
	}{
		{name: "bool", value: true},
		{name: "string", value: "a <b> & \"c\"   é"},
		{name: "empty string", value: ""},
		{name: "int", value: 42},
		{name: "negative int", value: -7},
		{name: "large int64 keeps its spelling", value: big},
		{name: "large uint64 keeps its spelling", value: uint64(math.MaxUint64)},
		{name: "float", value: 1.5},
		{name: "float whole", value: float64(3)},
		{name: "float exponent", value: 1e21},
		{name: "float small", value: 1e-7},
		{name: "float negative zero", value: math.Copysign(0, -1)},
		{name: "float32", value: float32(0.1)},
		{name: "number text", value: jsontext.Value(`1.10`)},
		{name: "object", value: map[string]any{"b": 1, "a": []any{1.5, "x", nil, map[string]any{"z": true}}}},
		{name: "empty object", value: map[string]any{}},
		{name: "nil object", value: map[string]any(nil)},
		{name: "array", value: []any{true, "s", 2, 2.5, nil, big}},
		{name: "empty array", value: []any{}},
		{name: "nil array", value: []any(nil)},
		{name: "nil", value: nil},
		{name: "not a number", value: math.NaN(), wantErr: true},
		{name: "metadata and details", value: "v", details: "why <x>",
			wantDetails: "Error while evaluating the flag: any", metadata: map[string]any{
				"z": "s", "a": 1, "m": map[string]any{"k": []any{big, 1.25}}, "n": nil, "b": false, "u": uint64(5)}},
		{name: "empty metadata is left out", value: "v", metadata: map[string]any{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			result := model.RawVarResult{
				TrackEvents: true, VariationType: "on", Failed: false, Version: "v1",
				Reason: flagdef.ReasonTargetingMatch, ErrorCode: "", ErrorDetails: tt.details, Value: tt.value,
				Cacheable: true, Metadata: tt.metadata, SegmentStatus: segment.Status(0), MetadataOwned: false,
			}

			cfg := relaymock.FileConfig(configFlagsLocation)
			manager := relaymock.NewDefault(t, &cfg)
			set, err := manager.FlagSet("")
			require.NoError(t, err)

			ctrl := semaphore.NewFlagEval(
				&relaymock.Resolver{Set: &answerSet{FlagSet: set, result: result}},
				&metric.Metrics{},
			)
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/feature/any/eval",
				strings.NewReader(evalRequest))
			req.SetPathValue("flagKey", "any")
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

			rec := httptest.NewRecorder()
			err = ctrl.Handler(rec, req)

			if tt.wantErr {
				require.Error(t, err)

				return
			}

			require.NoError(t, err)

			want := result
			want.ErrorDetails = tt.wantDetails

			wantBody, err := jsonkit.MarshalWireLine(&want)
			require.NoError(t, err)

			assert.Equal(t, string(wantBody), rec.Body.String())
		})
	}
}
