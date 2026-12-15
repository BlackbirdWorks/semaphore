package corehttp_test

import (
	"fmt"
	"maps"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	routeOFREPSingle  = "ofrep single"
	routeOFREPBulk    = "ofrep bulk"
	routeV1Evaluation = "v1 evaluation"
	routeV1AllFlags   = "v1 all flags"
	parityDynFlag     = "dyn-flag"
	statusStoreError  = "STORE_ERROR"
)

// metaOf is the metadata object of one answer.
type metaOf struct {
	Metadata map[string]any `json:"metadata"`
}

// metadataOfFlag reads the metadata of the flag from the body of each route: the OFREP single and bulk answers, the
// evaluation of the flag and the list of all flags of the legacy API.
func metadataOfFlag(t *testing.T, ends *endpoints, flag string) map[string]map[string]any {
	t.Helper()

	ctx := metaContext{name: "any", key: "u1", tier: "x"}
	got := map[string]map[string]any{}

	req := postBody(t, pathOFREPOne+flag, ctx.ofrep())
	req.SetPathValue("flagKey", flag)

	rec := httptest.NewRecorder()
	require.NoError(t, ends.one.Evaluate(rec, req))

	var one metaOf
	require.NoError(t, jsonkit.Unmarshal(rec.Body.Bytes(), &one))

	got[routeOFREPSingle] = one.Metadata

	rec = httptest.NewRecorder()
	ends.bulk.ServeHTTP(rec, postBody(t, pathOFREPBulk, ctx.ofrep()))

	var bulk struct {
		Flags []struct {
			metaOf

			Key string `json:"key"`
		} `json:"flags"`
	}

	require.NoError(t, jsonkit.Unmarshal(rec.Body.Bytes(), &bulk))

	for _, entry := range bulk.Flags {
		if entry.Key == flag {
			got[routeOFREPBulk] = entry.Metadata
		}
	}

	req = postBody(t, fmt.Sprintf(pathEval, flag), ctx.v1())
	req.SetPathValue("flagKey", flag)

	rec = httptest.NewRecorder()
	require.NoError(t, ends.eval.Handler(rec, req))

	var eval metaOf
	require.NoError(t, jsonkit.Unmarshal(rec.Body.Bytes(), &eval))

	got[routeV1Evaluation] = eval.Metadata

	rec = httptest.NewRecorder()
	require.NoError(t, ends.all.Handler(rec, postBody(t, pathAllFlags, ctx.v1())))

	var all struct {
		Flags map[string]metaOf `json:"flags"`
	}

	require.NoError(t, jsonkit.Unmarshal(rec.Body.Bytes(), &all))

	got[routeV1AllFlags] = all.Flags[flag].Metadata

	return got
}

// A flag whose rule uses a dynamic segment whose store cannot be reached answers by the failure policy (not a member)
// with the segment status STORE_ERROR in the metadata, and the legacy routes and the OFREP routes report the same
// metadata. (The STALE status, a snapshot that was loaded and then could not be refreshed, is in
// [TestMetadataParity_SegmentStale].)
func TestMetadataParity_SegmentStoreError(t *testing.T) {
	t.Parallel()

	// the connection of the rig is an address that nothing listens on
	rig := newV2With(t, &v2Options{connections: deadConnection(t), cold: true, flags: metaFlagsYAML})
	rig.segments = map[string][]byte{segObjectName: []byte(segDocGood)}
	rig.sets = []flagspec.FlagSet{{
		Name: setName, Sources: []string{flagsObject}, SegmentSources: []string{segObjectName},
		APIKeys: []string{tenantKey},
	}}

	rig.publish(t)
	rig.poll(t)

	ends := newEndpoints(corehttp.NewAdapter(rig.source))

	tests := []struct {
		wantMetadata map[string]any
		name         string
		flag         string
	}{
		{
			name: "own metadata is kept next to the status", flag: parityDynFlag,
			wantMetadata: map[string]any{flagruntime.MetadataSegmentStatus: statusStoreError, "team": spanCore},
		},
		{
			name: "no own metadata", flag: "dyn-no-meta",
			wantMetadata: map[string]any{flagruntime.MetadataSegmentStatus: statusStoreError},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// the same expectation on every route: a route that differs fails under its own name
			// the OFREP routes also say that the default rule answered (the rule on the store failed)
			ofrep := maps.Clone(tt.wantMetadata)
			ofrep["semaphore_defaultRule"] = true

			want := map[string]map[string]any{
				routeOFREPSingle: ofrep, routeOFREPBulk: ofrep,
				routeV1Evaluation: tt.wantMetadata, routeV1AllFlags: tt.wantMetadata,
			}

			assert.Equal(t, want, metadataOfFlag(t, ends, tt.flag))
		})
	}
}
