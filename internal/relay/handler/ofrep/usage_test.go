package ofrep_test

import (
	"cmp"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/blackbirdworks/semaphore/internal/testsecret"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testdata/mock"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

const (
	adminOnlyFlag = "flag-only-for-admin"
	boolFlag      = "bool-flag"
	caseEveryFlag = "every flag"
)

// An answer that holds a flag counts it as used, once; the flag set decides which names are flags. A bulk answer counts
// the flags of its list, or every flag when it has none. A request that ended counts nothing.
func Test_Evaluate_CountsUsage(t *testing.T) {
	t.Parallel()

	bulkList := `{"context":{"targetingKey":"u","semaphore":{"flagList":["number-flag","other-flag"]}}}`

	tests := []struct {
		name      string
		path      string
		body      string
		bodyFile  string
		wantUsage []string
		cancelled bool
	}{
		{
			name:      "a single evaluation of a held flag",
			path:      ofrepEvaluatePrefix + numberFlag,
			wantUsage: []string{numberFlag},
		},
		{name: "a single evaluation of a flag that is not held", path: ofrepEvaluatePrefix + targetingKeyRule},
		{name: "a single evaluation of a flag that does not exist", path: ofrepEvaluatePrefix + unknownFlag},
		{
			// the feature event of such an answer is made too (GO Feature Flag and the relay both make it
			// when the flag tracks events, whatever the reason), so the answer is usage of the flag
			name: "a single evaluation of a held flag that answers an error", path: ofrepEvaluatePrefix + adminOnlyFlag,
			bodyFile: ofrepNoTargetingKey, wantUsage: []string{adminOnlyFlag},
		},
		{name: "a single evaluation with a malformed body", path: ofrepEvaluatePrefix + numberFlag, body: "{"},
		{name: "a single evaluation with no context", path: ofrepEvaluatePrefix + numberFlag, body: "{}"},
		{name: "a bulk request with a malformed body", path: bulkPath, body: "{"},
		{name: "a single evaluation of a request that ended", path: ofrepEvaluatePrefix + numberFlag, cancelled: true},
		{name: "a bulk answer of every flag", path: bulkPath, wantUsage: []string{mock.UsageAll}},
		{
			name:      "a bulk answer of a list",
			path:      bulkPath,
			body:      bulkList,
			wantUsage: []string{numberFlag, "other-flag"},
		},
		{name: "a bulk request that ended", path: bulkPath, cancelled: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			served, sets := mock.NewCountedSets(t, configFlagsLocation, numberFlag, adminOnlyFlag)
			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			ctrl := ofrep.NewOFREPEvaluate(sets, metrics, ofrep.EventStream{})
			mux := http.NewServeMux()
			mux.Handle(postOfrepVOneEvaluate, helper.Handle(ctrl.Evaluate, false))
			mux.Handle("POST "+bulkPath, helper.Handle(ctrl.BulkEvaluate, false))

			body := tt.body
			if body == "" {
				raw, readErr := os.ReadFile(testdataDir + cmp.Or(tt.bodyFile, ofrepValidRequestJSON))
				require.NoError(t, readErr)

				body = string(raw)
			}

			ctx := t.Context()

			if tt.cancelled {
				var cancel context.CancelFunc

				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}

			req := httptest.NewRequestWithContext(ctx, http.MethodPost, tt.path, strings.NewReader(body))
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
			mux.ServeHTTP(httptest.NewRecorder(), req)

			counted := served()
			if counted == nil {
				// refused before a flag set was served
				assert.Empty(t, tt.wantUsage)

				return
			}

			assert.Equal(t, tt.wantUsage, counted.Usage())
		})
	}
}

// usageRecorder is the usage counter of a flag set of the tests: it records what the answers counted.
type usageRecorder struct {
	counted []string
	mu      sync.Mutex
}

func (u *usageRecorder) CountUsage(flagKey string) bool {
	u.mu.Lock()
	defer u.mu.Unlock()

	u.counted = append(u.counted, flagKey)

	return true
}

func (u *usageRecorder) CountUsageList(flagKeys []string) {
	u.mu.Lock()
	defer u.mu.Unlock()

	if len(flagKeys) == 0 {
		u.counted = append(u.counted, mock.UsageAll)

		return
	}

	u.counted = append(u.counted, flagKeys...)
}

func (u *usageRecorder) all() []string {
	u.mu.Lock()
	defer u.mu.Unlock()

	return slices.Clone(u.counted)
}

// A bulk request answered 304 on the short path (no evaluation at all) counts the flags it names, as the 200 it
// replaces: the client holds the answer and uses its flags. A request that is not answered 304 counts once, and a
// refused request counts nothing.
func TestEvaluateCtrl_BulkEvaluate_CountsUsageOfNotModified(t *testing.T) {
	t.Parallel()

	listed := `{"context":{"targetingKey":"user-1","tier":"vip","semaphore":{"flagList":["number-flag","bool-flag"]}}}`

	tests := []struct {
		name       string
		body       string
		wantFirst  []string
		wantSecond []string
	}{
		{
			name: caseEveryFlag, body: vipBody,
			wantFirst: []string{mock.UsageAll}, wantSecond: []string{mock.UsageAll, mock.UsageAll},
		},
		{
			name: "a list of flags", body: listed,
			wantFirst:  []string{numberFlag, boolFlag},
			wantSecond: []string{numberFlag, boolFlag, numberFlag, boolFlag},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			subject := newRelay(t, relayConfig{})

			first := subject.send(t, baseRequest().with(withBody(tt.body)))
			require.Equal(t, http.StatusOK, first.status)
			assert.Equal(t, tt.wantFirst, subject.usage.all())

			held := baseRequest().with(withBody(tt.body), withMatch(first.header.Get("ETag")))
			got, evaluations := subject.evaluationsOf(t, held)

			assert.Equal(t, http.StatusNotModified, got.status)
			assert.Zero(t, evaluations, "the short path evaluates nothing")
			assert.Equal(t, tt.wantSecond, subject.usage.all())
		})
	}
}

// A request that the relay refuses (an admin key, an unknown key, no key) is answered with no flag of any flag set, so
// nothing is counted; a request of a flag set key is.
func TestEvaluate_RefusedRequestsCountNothing(t *testing.T) {
	t.Parallel()

	const setKey = "set-key"

	tests := []struct {
		name       string
		path       string
		apiKey     string
		wantUsage  []string
		wantStatus int
	}{
		{
			name: "single, admin key", path: ofrepEvaluatePrefix + numberFlag, apiKey: adminAPIKey(),
			wantStatus: http.StatusForbidden,
		},
		{name: "bulk, admin key", path: bulkPath, apiKey: adminAPIKey(), wantStatus: http.StatusForbidden},
		{
			name: "single, unknown key", path: ofrepEvaluatePrefix + numberFlag, apiKey: unknownAPIKey(),
			wantStatus: http.StatusBadRequest,
		},
		{name: "bulk, unknown key", path: bulkPath, apiKey: unknownAPIKey(), wantStatus: http.StatusBadRequest},
		{name: "single, no key", path: ofrepEvaluatePrefix + numberFlag, wantStatus: http.StatusBadRequest},
		{
			name: "single, flag set key", path: ofrepEvaluatePrefix + numberFlag, apiKey: setKey,
			wantStatus: http.StatusOK, wantUsage: []string{numberFlag},
		},
		{
			name: "bulk, flag set key", path: bulkPath, apiKey: setKey, wantStatus: http.StatusOK,
			wantUsage: []string{mock.UsageAll},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				mu   sync.Mutex
				made *mock.Counted
			)

			manager := mock.NewNamed(t, mock.Named{
				Name: "set", APIKeys: []string{setKey}, Config: mock.FileConfig(configFlagsLocation),
			}).WithAdminKeys(adminAPIKey()).WithWrap(func(engine mock.Engine) service.FlagSet {
				mu.Lock()
				defer mu.Unlock()

				made = mock.NewCounted(engine, numberFlag)

				return made
			})

			defer manager.Close()

			ctrl := ofrep.NewOFREPEvaluate(manager, &metric.Metrics{}, ofrep.EventStream{})
			mux := http.NewServeMux()
			mux.Handle(postOfrepVOneEvaluate, helper.Handle(ctrl.Evaluate, false))
			mux.Handle("POST "+bulkPath, helper.Handle(ctrl.BulkEvaluate, false))

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, tt.path,
				strings.NewReader(`{"context":{"targetingKey":"u"}}`))
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

			if tt.apiKey != "" {
				req.Header.Set(helper.XAPIKeyHeader, tt.apiKey)
			}

			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)

			assert.Equal(t, tt.wantStatus, rec.Code, rec.Body.String())

			mu.Lock()
			defer mu.Unlock()

			if tt.wantUsage == nil {
				assert.Nil(t, made, "no flag set was served")

				return
			}

			assert.Equal(t, tt.wantUsage, made.Usage())
		})
	}
}

func adminAPIKey() string {
	return testsecret.Decode("YWRtaW4=")
}

func unknownAPIKey() string {
	return testsecret.Decode("dW5rbm93bg==")
}
