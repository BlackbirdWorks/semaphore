package ofrep_test

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

// bulkMetaSet answers a bulk evaluation with one state per flag, all of them sharing the metadata map of their flag
// as the compiled flags do.
type bulkMetaSet struct {
	service.FlagSet

	metadata map[string]map[string]any
	reason   flagdef.ResolutionReason
	status   segment.Status
}

// Capabilities states that the stub has no optional behaviour.
func (*bulkMetaSet) Capabilities() service.FlagSetCapabilities { return service.FlagSetCapabilities{} }

func (s *bulkMetaSet) AllFlagsState(_ context.Context, _ ffcontext.Context) flagstate.AllFlags {
	all := flagstate.NewAllFlags()

	for key, metadata := range s.metadata {
		all.AddFlag(key, &flagstate.FlagState{
			Value: true, VariationType: "on", Reason: s.reason, ErrorCode: "", Timestamp: 0, TrackEvents: false,
			Failed: false, ErrorDetails: "", Metadata: metadata, SegmentStatus: s.status,
		})
	}

	return all
}

func bulkMetaBody(t *testing.T, set *bulkMetaSet) string {
	t.Helper()

	resolver := &relaymock.Resolver{Keyed: map[string]relaymock.KeyedAnswer{"": {Set: set}}}
	ctrl := ofrep.NewOFREPEvaluate(resolver, &metric.Metrics{}, ofrep.EventStream{})

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/ofrep/v1/evaluate/flags",
		strings.NewReader(goldenBody))
	req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

	rec := httptest.NewRecorder()
	require.NoError(t, ctrl.BulkEvaluate(rec, req))
	require.Equal(t, http.StatusOK, rec.Code)

	return rec.Body.String()
}

// The body of a bulk answer for flags that carry metadata of their own is the same, byte for byte, as it was when the
// keys of the relay were written in separate copies; the fixture was recorded before the change.
func TestBulkEvaluate_CustomMetadataGolden(t *testing.T) {
	t.Parallel()

	tests := []struct {
		reason flagdef.ResolutionReason
		name   string
		status segment.Status
	}{
		{name: "plain", reason: flagdef.ReasonStatic, status: segment.StatusNone},
		{name: "default-rule", reason: flagdef.ReasonDefault, status: segment.StatusNone},
		{name: "status", reason: flagdef.ReasonStatic, status: segment.StatusStale},
		{name: "default-rule-and-status", reason: flagdef.ReasonDefault, status: segment.StatusStale},
	}

	var out strings.Builder

	for _, tt := range tests {
		set := &bulkMetaSet{
			reason: tt.reason, status: tt.status,
			metadata: map[string]map[string]any{
				"three":   {metaTeam: metaCore, "tier": 3, betaFlag: true},
				"named":   {"evaluatedRuleName": "vip", metaTeam: metaCore},
				"invalid": {metaTeam: metaCore, "nested": map[string]any{"a": 1}},
				"empty":   {},
			},
		}

		fmt.Fprintf(&out, "## %s\n%s\n", tt.name, bulkMetaBody(t, set))
	}

	fixture.Assert(t, goldenFixtures, "bulk_custom_metadata.txt", out.String())
}

// Many bulk requests that evaluate the same flags at once, with metadata of their own and every key of the relay to
// add, never write into the metadata that the flags share.
func TestBulkEvaluate_SharedMetadataNotWritten(t *testing.T) {
	t.Parallel()

	const (
		flags    = 20
		requests = 16
	)

	shared := make(map[string]map[string]any, flags)
	before := make(map[string]map[string]any, flags)

	for i := range flags {
		metadata := map[string]any{metaTeam: metaCore, "index": i, betaFlag: true, "bad": []string{"x"}}
		shared["flag-"+strconv.Itoa(i)] = metadata
		before["flag-"+strconv.Itoa(i)] = maps.Clone(metadata)
	}

	set := &bulkMetaSet{metadata: shared, reason: flagdef.ReasonDefault, status: segment.StatusStale}

	var wg sync.WaitGroup

	bodies := make([]string, requests)

	for i := range requests {
		wg.Go(func() { bodies[i] = bulkMetaBody(t, set) })
	}

	wg.Wait()

	for _, body := range bodies {
		assert.JSONEq(t, bodies[0], body)
	}

	assert.Equal(t, before, shared)
}
