package ofrep_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/configsync"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/handler/ofrep"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/helper"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/testdata/mock"
	"github.com/blackbirdworks/semaphore/internal/protocol"
)

const (
	servedETag   = "etag-served"
	loadedETag   = "etag-loaded"
	valueOld     = "old"
	valueFresh   = "fresh"
	oldFlagYAML  = "f:\n  variations: {a: old}\n  defaultRule: {variation: a}\n"
	newFlagYAML  = "f:\n  variations: {a: fresh}\n  defaultRule: {variation: a}\n"
	nextFlagYAML = "f:\n  variations: {a: newest}\n  defaultRule: {variation: a}\n"
	nextETag     = "etag-next"
	valueNext    = "newest"
)

var errKeyRemoved = errors.New("flagset not found for API key")

// versionedSet is a flag set that knows the configuration it serves.
type versionedSet struct {
	service.FlagSet

	etag string
}

func (v versionedSet) ConfigETag() string { return v.etag }

func (versionedSet) ConfigModified() time.Time { return time.Unix(1000, 0) }

// behindResolver is a replica that serves the old flags until its control plane check loads the new ones.
type behindResolver struct {
	*mock.Resolver

	fresh     service.FlagSet
	next      service.FlagSet
	refreshes atomic.Int64
	// removed makes the check load a generation that grants no flag set to the key
	removed bool
}

func (b *behindResolver) Refresh(ctx context.Context) (service.RefreshOutcome, error) {
	b.refreshes.Add(1)
	b.Set = b.fresh

	if b.removed {
		b.Set, b.Err = nil, errKeyRemoved
	}

	return service.RefreshOutcome{Changed: true, Applied: true}, ctx.Err()
}

func newBehindResolver(t *testing.T) *behindResolver {
	t.Helper()

	write := func(content string) string {
		path := filepath.Join(t.TempDir(), "flags.yaml")
		require.NoError(t, os.WriteFile(path, []byte(content), 0o600))

		return path
	}

	oldCfg, freshCfg := mock.FileConfig(write(oldFlagYAML)), mock.FileConfig(write(newFlagYAML))
	oldSet := mock.Engine{GoFeatureFlag: mock.NewClient(t, &oldCfg)}
	freshSet := mock.Engine{GoFeatureFlag: mock.NewClient(t, &freshCfg)}
	nextCfg := mock.FileConfig(write(nextFlagYAML))
	nextSet := mock.Engine{GoFeatureFlag: mock.NewClient(t, &nextCfg)}

	return &behindResolver{
		Resolver: &mock.Resolver{Set: versionedSet{FlagSet: oldSet, etag: servedETag}, Default: true},
		fresh:    versionedSet{FlagSet: freshSet, etag: loadedETag},
		next:     versionedSet{FlagSet: nextSet, etag: nextETag},
	}
}

func TestBulkEvaluationNamesAConfiguration(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		query       string
		wantValue   string
		wantRefresh int64
	}{
		{name: "no parameter", wantValue: valueOld},
		{name: "the configuration that is served", query: "?flagConfigEtag=" + servedETag, wantValue: valueOld},
		{name: "a configuration the replica has not loaded", query: "?flagConfigEtag=" + loadedETag,
			wantValue: valueFresh, wantRefresh: 1},
		{name: "a date after the build", query: "?flagConfigLastModified=2000", wantValue: valueFresh,
			wantRefresh: 1},
		{name: "a date before the build", query: "?flagConfigLastModified=5", wantValue: valueOld},
		{name: "a value that is not a date", query: "?flagConfigLastModified=soon", wantValue: valueOld},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			resolver := newBehindResolver(t)
			ctrl := ofrep.NewOFREPEvaluate(resolver, &metric.Metrics{}, ofrep.EventStream{})

			rec := httptest.NewRecorder()
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost,
				"/ofrep/v1/evaluate/flags"+tt.query, strings.NewReader(`{"context":{"targetingKey":"u"}}`))
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

			require.NoError(t, ctrl.BulkEvaluate(rec, req))
			require.Equal(t, http.StatusOK, rec.Code)

			var body struct {
				Flags []struct {
					Value string `json:"value"`
				} `json:"flags"`
			}

			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
			require.Len(t, body.Flags, 1)
			assert.Equal(t, tt.wantValue, body.Flags[0].Value)
			assert.Equal(t, tt.wantRefresh, resolver.refreshes.Load())
		})
	}
}

// simulatedGate is a gate whose clock moves when a request waits for its slot: the slot comes at once.
func simulatedGate() (*configsync.Gate, func() time.Duration) {
	var nanos atomic.Int64

	now := func() time.Time { return time.Unix(0, nanos.Load()) }
	gate := configsync.NewGateWith(now, func(d time.Duration) <-chan time.Time {
		nanos.Add(int64(d))

		ch := make(chan time.Time, 1)
		ch <- time.Time{}

		return ch
	})

	return gate, func() time.Duration { return time.Duration(nanos.Load()) }
}

func bulkRequest(t *testing.T, ctrl *ofrep.EvaluateCtrl, query string) (*httptest.ResponseRecorder, error) {
	t.Helper()

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/ofrep/v1/evaluate/flags"+query,
		strings.NewReader(`{"context":{"targetingKey":"u"}}`))
	req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

	rec := httptest.NewRecorder()
	err := ctrl.BulkEvaluate(rec, req)

	return rec, err
}

// A client that names a configuration that never comes costs the control plane at most one check per interval, and
// every request is answered.
func TestBulkEvaluationHostileClientBudget(t *testing.T) {
	t.Parallel()

	const requests = 40

	resolver := newBehindResolver(t)
	gate, elapsed := simulatedGate()
	ctrl := ofrep.NewOFREPEvaluate(resolver, &metric.Metrics{}, ofrep.EventStream{}, ofrep.WithConfigGate(gate))

	for range requests {
		rec, err := bulkRequest(t, &ctrl, "?flagConfigEtag=made-up")
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, rec.Code)
	}

	assert.LessOrEqual(t, resolver.refreshes.Load(), int64(elapsed()/configsync.MinInterval)+1,
		"checks <= elapsed / interval + 1")
}

// The second of two behind requests, 100 ms apart, with a publish between them, is answered with the new values: it
// waits for a check that starts after it arrived, it is not answered from the state the first check left.
func TestBulkEvaluationAfterAPublishBetweenTwoRequests(t *testing.T) {
	t.Parallel()

	resolver := newBehindResolver(t)
	gate, _ := simulatedGate()
	ctrl := ofrep.NewOFREPEvaluate(resolver, &metric.Metrics{}, ofrep.EventStream{}, ofrep.WithConfigGate(gate))

	first, err := bulkRequest(t, &ctrl, "?flagConfigEtag="+loadedETag)
	require.NoError(t, err)
	assert.Contains(t, first.Body.String(), valueFresh)

	// a newer generation is published
	resolver.fresh = resolver.next

	second, err := bulkRequest(t, &ctrl, "?flagConfigEtag="+nextETag)
	require.NoError(t, err)
	assert.Contains(t, second.Body.String(), valueNext)
	assert.EqualValues(t, 2, resolver.refreshes.Load())
}

// A key that the generation the check loads no longer grants gets the answer a new request gets.
func TestBulkEvaluationKeyRemovedByTheCheck(t *testing.T) {
	t.Parallel()

	resolver := newBehindResolver(t)
	resolver.removed = true
	ctrl := ofrep.NewOFREPEvaluate(resolver, &metric.Metrics{}, ofrep.EventStream{})

	_, fresh := bulkRequest(t, &ctrl, "")
	require.NoError(t, fresh, "the key is granted before the check")

	_, behind := bulkRequest(t, &ctrl, "?flagConfigEtag="+loadedETag)
	require.Error(t, behind)

	// what a new request gets from the same relay
	_, again := bulkRequest(t, &ctrl, "")
	require.Error(t, again)

	var wantErr, gotErr *helper.HTTPError

	require.ErrorAs(t, again, &wantErr)
	require.ErrorAs(t, behind, &gotErr)
	assert.Equal(t, wantErr.Code, gotErr.Code)
	assert.Equal(t, wantErr.Message, gotErr.Message)
}

// The single flag evaluation does not take part in the configuration check (the parameters are those of the bulk
// operation): a request that names another configuration, or a key that the next generation removes, is answered
// from what the relay serves, and no check starts.
func TestSingleEvaluationIgnoresTheConfigurationParameters(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		wantValue string
		removed   bool
	}{
		{name: "a configuration the replica has not loaded", wantValue: valueOld},
		{name: "a key the next generation removes", removed: true, wantValue: valueOld},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			resolver := newBehindResolver(t)
			resolver.removed = tt.removed
			ctrl := ofrep.NewOFREPEvaluate(resolver, &metric.Metrics{}, ofrep.EventStream{})

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost,
				"/ofrep/v1/evaluate/flags/f?flagConfigEtag="+loadedETag,
				strings.NewReader(`{"context":{"targetingKey":"u"}}`))
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
			req.SetPathValue("flagKey", "f")

			rec := httptest.NewRecorder()

			require.NoError(t, ctrl.Evaluate(rec, req))
			require.Equal(t, http.StatusOK, rec.Code)

			var body struct {
				Value string `json:"value"`
			}

			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
			assert.Equal(t, tt.wantValue, body.Value)
			assert.EqualValues(t, 0, resolver.refreshes.Load(), "no check starts")
		})
	}
}

// Capabilities states what the stub has: nothing of the flag set it wraps.
func (v versionedSet) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{Versioned: v}
}

// Capabilities states that the replica polls its control plane on request.
func (b *behindResolver) Capabilities() service.ResolverCapabilities {
	return service.ResolverCapabilities{Refresher: b}
}
