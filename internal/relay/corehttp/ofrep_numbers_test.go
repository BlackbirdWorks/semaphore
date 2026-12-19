package corehttp_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	ofrephandler "github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
)

const ruleFlags = `
f-gt:
  variations: {A: "yes", B: "no"}
  targeting:
    - query: age gt 17
      variation: A
  defaultRule:
    variation: B
f-eq:
  variations: {A: "yes", B: "no"}
  targeting:
    - query: age eq 18
      variation: A
  defaultRule:
    variation: B
f-in:
  variations: {A: "yes", B: "no"}
  targeting:
    - query: age in [18, 19]
      variation: A
  defaultRule:
    variation: B
f-float:
  variations: {A: "yes", B: "no"}
  targeting:
    - query: age gt 17.2
      variation: A
  defaultRule:
    variation: B
f-lt:
  variations: {A: "yes", B: "no"}
  targeting:
    - query: age lt 20
      variation: A
  defaultRule:
    variation: B
`

// TestOFREP_NumbersInTheContext holds the rules of the flags to the same answers for a context that the relay reads
// itself and for the same context read by the standard decoder (a member with a non-ASCII value sends the body to
// it): a whole number is an int in both, a number the relay does not read is left to the decoder.
func TestOFREP_NumbersInTheContext(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		age  string
		// want is the answer of f-eq, f-float, f-gt, f-in and f-lt: y for yes, n for no.
		want string
	}{
		{name: "int", age: "18", want: "yyyyy"},
		{name: "whole float", age: "18.0", want: "yyyyy"},
		{name: "fraction", age: "17.5", want: "nynny"},
		{name: "below", age: "16", want: "nnnny"},
		{name: "above 2^53", age: "9007199254740993", want: "nyynn"},
		{name: "above int64", age: "18446744073709551616", want: "nynny"},
		{name: "negative zero", age: "-0", want: "nnnny"},
	}

	rig := newV2With(t, &v2Options{flags: ruleFlags})
	adapter := corehttp.NewAdapter(rig.source)
	ctrl := ofrephandler.NewOFREPEvaluate(adapter, &metric.Metrics{}, ofrephandler.EventStream{})

	answer := func(body string) string {
		const target = "/ofrep/v1/evaluate/flags"

		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, target, strings.NewReader(body))
		req.Header.Set(contentType, "application/json")
		req.Header.Set(xAPIKey, tenantKey)

		rec := httptest.NewRecorder()
		require.NoError(t, ctrl.BulkEvaluate(rec, req))
		require.Equal(t, http.StatusOK, rec.Code)

		return rec.Body.String()
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fast := answer(`{"context":{"targetingKey":"u","age":` + tt.age + `}}`)
			standard := answer(`{"context":{"targetingKey":"u","age":` + tt.age + `,"zz":"é"}}`)

			assert.Equal(t, standard, fast)

			got := make([]byte, 0, len(tt.want))

			for _, key := range []string{"f-eq", "f-float", "f-gt", "f-in", "f-lt"} {
				at := strings.Index(fast, `"key":"`+key+`"`)
				require.NotEqual(t, -1, at, key)

				value := strings.SplitN(fast[at:], `"value":"`, 2)[1]
				got = append(got, value[0])
			}

			assert.Equal(t, tt.want, string(got))
		})
	}
}
