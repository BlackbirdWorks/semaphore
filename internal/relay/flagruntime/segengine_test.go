package flagruntime_test

import (
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

// The engine logs the definitions that the connections cannot serve once, with the reason, when the generation that
// met them is built, and does not log them again for the generations that carry the same content.
func TestEngineLogsRejectedDefinitionsOnce(t *testing.T) {
	t.Parallel()

	handler := newRecordingHandler()
	stores := segmentruntime.StoreTable{connAudiences: {Kind: kindRedis, Capabilities: bothStore()}}
	harness := newRigLogger(t, slog.New(handler), flagruntime.Hooks{}, flagruntime.WithSegmentStores(stores))
	harness.start()

	all := objs{
		"f1":      obj(flagruntime.KindFlags, []byte(betaFlagYAML)),
		"f2":      flagsObj(1, "z"),
		segObject: segObj(audienceDoc(connAudiences, "")),
		setsName:  withSegmentSources(t),
	}

	harness.feed(content(1, all))

	bad := all.with(objs{segObject: segObj(audienceDoc("nowhere", ""))})
	harness.feed(content(2, bad))
	harness.feed(content(3, bad.with(objs{"f2": flagsObj(2, "z")})))

	rejected := 0

	for record := range strings.SplitSeq(handler.text(), "\n") {
		if !strings.HasPrefix(record, "dynamic segment definitions rejected") {
			continue
		}

		rejected++

		assert.Contains(t, record, "object="+segObject)
		assert.Contains(t, record, "generation=2")
		assert.Contains(t, record, "definitions=1")
		assert.Contains(t, record, `segments[1].connection: "nowhere" is not a connection of the bootstrap file`)
	}

	assert.Equal(t, 1, rejected, "one record for the content, not one for each generation")
}

// The engine takes the settings of the dynamic segments with its options: a generation that it applies serves them, and
// the runtime says which segments, connections and bindings that is.
func TestEngineServesDynamicSegments(t *testing.T) {
	t.Parallel()

	stores := segmentruntime.StoreTable{connAudiences: {Kind: kindRedis, Capabilities: bothStore()}}
	env := &segmentruntime.Env{Binder: &memBinder{source: segmenttest.NewMemorySource(nil)}}
	harness := newRigLogger(t, nil, flagruntime.Hooks{},
		flagruntime.WithSegmentStores(stores), flagruntime.WithSegments(env))
	harness.start()
	harness.feed(viewContent(t, audienceDoc(connAudiences, "lookup")))

	runtime := harness.holder.Load()

	assert.Equal(t, []string{audienceSegmentName}, runtime.DynamicSegmentNames())
	assert.Equal(t, []string{connAudiences}, runtime.SegmentConnections())
	assert.Equal(t, 1, runtime.SegmentBindings().Live)
}

// A segments object that is stale, missing or still pending keeps the last good content, and says why in its status;
// the same state again is the same status.
func TestSegmentsObjectKeepsItsLastGoodContent(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		state flagruntime.ObjectState
	}{
		{name: "stale", state: flagruntime.ObjectStale},
		{name: "missing", state: flagruntime.ObjectMissing},
		{name: "pending", state: flagruntime.ObjectPending},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			builder := viewBuilder(t, &memBinder{source: segmenttest.NewMemorySource(nil)})
			good := viewContent(t, audienceDoc(connAudiences, "lookup"))
			buildAndCommit(t, builder, good)

			held := obj(flagruntime.KindSegments, nil)
			held.State, held.Reason = tt.state, "the store does not answer"

			for gen := uint64(2); gen <= 3; gen++ {
				next := content(gen, objs(good.Objects).with(objs{segObject: held}))
				built := buildAndCommit(t, builder, next)

				status := built.Runtime.Status.Objects[segObject]
				assert.Equal(t, tt.state, status.State)
				assert.Equal(t, held.Reason, status.Reason)
				assert.True(t, built.Runtime.FlagSets["a"].Segments.Catalog.Has(audienceSegmentName),
					"the last good content stays")
			}
		})
	}
}

// A definition of a segments object carries its version into the catalog, with the interval as a duration.
func TestCatalogCarriesTheVersionOfADefinition(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantVersion *segment.VersionSpec
		name        string
		version     string
	}{
		{name: "no version", version: ""},
		{
			name: "key and interval", version: "    version: {key: v1, interval: 30s}\n",
			wantVersion: &segment.VersionSpec{Key: "v1", Interval: 30 * time.Second},
		},
		{name: "a fixed value", version: "    version: {value: v7}\n", wantVersion: &segment.VersionSpec{Value: "v7"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set := viewSet(t, &memBinder{source: segmenttest.NewMemorySource(nil)}, lookupDoc+tt.version)

			def, found := set.Segments.Catalog.Lookup(audienceSegmentName)
			require.True(t, found)
			assert.Equal(t, tt.wantVersion, def.Version)
		})
	}
}

// A segments object that is read from the place of one that ran, under another name, takes over what the old one held:
// the set of a snapshot segment stays loaded across the rename. An object with no known place starts empty.
func TestSegmentsObjectAtTheSamePlaceTakesOverTheHeldSet(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		nextOrigin uint64
		wantState  segment.State
	}{
		{name: "the same place", nextOrigin: 7, wantState: segment.Member},
		{name: "another place", nextOrigin: 8, wantState: segment.Unknown},
		{name: "no place", nextOrigin: 0, wantState: segment.Unknown},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			const doc = segHeader + "  - name: audience\n    connection: audiences\n    mode: snapshot\n"

			source := segmenttest.NewMemorySource(map[string][]string{audienceSegmentName: {memberAlice}})
			builder := viewBuilder(t, &memBinder{source: source})

			named := func(gen uint64, name string, origin uint64) *flagruntime.Content {
				segments := segObj(doc)
				segments.Origin = origin

				return content(gen, objs{
					"f1": obj(flagruntime.KindFlags, []byte(viewFlagsYAML)),
					name: segments,
					setsName: setsObj(t, flagspec.FlagSet{
						Name: "a", Sources: src("f1"), SegmentSources: []string{name}, APIKeys: []string{keyA},
					}),
				})
			}

			first := buildAndCommit(t, builder, named(1, "people-a", 7))
			require.NoError(
				t,
				first.Runtime.FlagSets["a"].Segments.View.RefreshVersions(t.Context(), time.Unix(100, 0)),
			)

			state, _, found := first.Runtime.FlagSets["a"].Segments.Catalog.Answer(audienceSegmentName, memberAlice)
			require.True(t, found)
			require.Equal(t, segment.Member, state, "the first generation loaded the set")

			second := buildAndCommit(t, builder, named(2, "people-b", tt.nextOrigin))

			state, _, found = second.Runtime.FlagSets["a"].Segments.Catalog.Answer(audienceSegmentName, memberAlice)
			require.True(t, found)
			assert.Equal(t, tt.wantState, state)
		})
	}
}
