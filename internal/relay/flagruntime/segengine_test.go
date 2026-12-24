package flagruntime_test

import (
	"context"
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
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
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
// the set of a snapshot segment stays loaded across the rename. An object with no known place starts empty, and so does
// an object that a flag set without API keys lists when the running one was built for keyed flag sets only.
func TestSegmentsObjectAtTheSamePlaceTakesOverTheHeldSet(t *testing.T) {
	t.Parallel()

	type version struct {
		name      string
		origin    uint64
		keyedOnly bool
		// shared adds a flag set without keys that lists the object too
		shared bool
		// turned takes the keys off the first flag set and adds a keyed one that lists the object
		turned bool
	}

	const (
		named   = "people-a"
		renamed = "people-b"
	)

	first := version{name: named, origin: 7}
	keyed := version{name: named, origin: 7, keyedOnly: true}
	tests := []struct {
		name      string
		versions  []version
		wantState segment.State
	}{
		{name: "the same place", versions: []version{first, {name: renamed, origin: 7}}, wantState: segment.Member},
		{name: "another place", versions: []version{first, {name: renamed, origin: 8}}, wantState: segment.Unknown},
		{name: "no place", versions: []version{first, {name: renamed}}, wantState: segment.Unknown},
		{
			name:      "keyed stays keyed",
			versions:  []version{keyed, {name: renamed, origin: 7, keyedOnly: true}},
			wantState: segment.Member,
		},
		{name: "public goes behind keys", versions: []version{first, keyed}, wantState: segment.Member},
		{
			name:      "keyed goes public under another name",
			versions:  []version{keyed, {name: renamed, origin: 7}},
			wantState: segment.Unknown,
		},
		{name: "keyed goes public under the same name", versions: []version{keyed, first}, wantState: segment.Unknown},
		{
			name:      "intended: a public set listing the same segments file answers from loaded members",
			versions:  []version{keyed, {name: named, origin: 7, shared: true}},
			wantState: segment.Member,
		},
		{
			name:      "intended: the same when the object has another name",
			versions:  []version{keyed, {name: renamed, origin: 7, shared: true}},
			wantState: segment.Member,
		},
		{
			name:      "intended: a set turns public as a keyed one starts to list the file",
			versions:  []version{keyed, {name: named, origin: 7, turned: true}},
			wantState: segment.Member,
		},
		{name: "public, keyed, public", versions: []version{first, keyed, first}, wantState: segment.Unknown},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			const doc = segHeader + "  - name: audience\n    connection: audiences\n    mode: snapshot\n"

			source := segmenttest.NewMemorySource(map[string][]string{audienceSegmentName: {memberAlice}})
			builder := viewBuilder(t, &memBinder{source: source})

			var built *flagruntime.Built

			for idx, ver := range tt.versions {
				segments := segObj(doc)
				segments.Origin, segments.KeyedOnly = ver.origin, ver.keyedOnly
				segments.KeyedToo = ver.shared || ver.turned
				sets := []flagspec.FlagSet{{
					Name: "a", Sources: src("f1"), SegmentSources: []string{ver.name}, APIKeys: []string{keyA},
				}}

				if ver.shared {
					sets = append(sets, flagspec.FlagSet{
						Name: "b", Sources: src("f1"), SegmentSources: []string{ver.name},
					})
				}

				if ver.turned {
					sets[0].APIKeys = nil
					sets = append(sets, flagspec.FlagSet{
						Name: "b", Sources: src("f1"), SegmentSources: []string{ver.name}, APIKeys: []string{keyA},
					})
				}

				built = buildAndCommit(t, builder, content(uint64(idx+1), objs{
					"f1":     obj(flagruntime.KindFlags, []byte(viewFlagsYAML)),
					ver.name: segments,
					setsName: setsObj(t, sets...),
				}))

				if idx == 0 {
					require.NoError(
						t,
						built.Runtime.FlagSets["a"].Segments.View.RefreshVersions(t.Context(), time.Unix(100, 0)),
					)

					catalog := built.Runtime.FlagSets["a"].Segments.Catalog
					loaded, _, found := catalog.Answer(audienceSegmentName, memberAlice)
					require.True(t, found)
					require.Equal(t, segment.Member, loaded, "the first generation loaded the set")
				}
			}

			// every flag set of the last generation, so the public one of a shared file is asked too
			for name, set := range built.Runtime.FlagSets {
				state, _, found := set.Segments.Catalog.Answer(audienceSegmentName, memberAlice)
				require.True(t, found, name)
				assert.Equal(t, tt.wantState, state, name)
			}
		})
	}
}

// The builder commits segment bindings before the new runtime is published (to Holder and AfterSwap), and does not
// commit when BeforeSwap rejects the candidate.
func TestEngineCommitsBeforeSwapStoreAndAfterSwap(t *testing.T) {
	t.Parallel()

	const secondLookup = "audience-two"

	source := segmenttest.NewMemorySource(map[string][]string{
		audienceSegmentName: {memberAlice},
		secondLookup:        {memberAlice},
	})
	stores := segmentruntime.StoreTable{connAudiences: {Kind: kindRedis, Capabilities: bothStore()}}
	env := &segmentruntime.Env{Binder: &memBinder{source: source}}

	type seen struct {
		status map[string]resolver.SegmentStatus
		state  segment.State
	}

	var (
		veto      = true
		afterSeen []seen
	)

	harness := newRigLogger(t, nil, flagruntime.Hooks{
		BeforeSwap: func(candidate *flagruntime.Runtime) error {
			if veto && candidate.Generation >= 2 {
				return assert.AnError
			}

			return nil
		},
		AfterSwap: func(ctx context.Context, candidate *flagruntime.Runtime) {
			view := candidate.FlagSets["a"].Segments.View

			target := audienceSegmentName
			if candidate.Generation >= 3 {
				target = secondLookup
			}

			lookups := []segment.Lookup{{Segment: target, ID: memberAlice}}
			//nolint:errcheck // test checks error path or returned state directly
			_ = view.Contains(ctx, lookups)
			afterSeen = append(afterSeen, seen{
				status: view.LookupStatus(),
				state:  lookups[0].State,
			})
		},
	}, flagruntime.WithSegmentStores(stores), flagruntime.WithSegments(env))
	harness.start()

	gen1 := viewContent(t, audienceDoc(connAudiences, "lookup"))
	res := harness.feed(gen1)
	require.Equal(t, flagruntime.OutcomeApplied, res.Outcome)
	require.Len(t, afterSeen, 1)
	require.Contains(t, afterSeen[0].status, audienceSegmentName, "AfterSwap sees the committed lookup segment")
	assert.Equal(t, segment.Member, afterSeen[0].state, "AfterSwap lookup resolves against committed resolver")

	// Gen 2 removes the dynamic audience segment, but is vetoed by BeforeSwap: the committed gen 1 binding stays live.
	gen2Doc := segHeader + "  - name: beta\n    members: [alice]\n"
	gen2 := content(2, objs(gen1.Objects).with(objs{segObject: segObj(gen2Doc)}))
	vetoRes := harness.feed(gen2)
	require.Equal(t, flagruntime.OutcomeRejected, vetoRes.Outcome)

	liveStatus := harness.holder.Load().FlagSets["a"].Segments.View.LookupStatus()
	assert.Contains(t, liveStatus, audienceSegmentName, "vetoed swap did not commit")

	// Allow gen 3 with a replaced lookup segment definition: AfterSwap immediately sees the committed replacement.
	veto = false
	gen3Doc := segHeader + "  - name: beta\n    members: [alice]\n" +
		"  - name: " + secondLookup + "\n    connection: " + connAudiences + "\n    mode: lookup\n"
	gen3 := content(3, objs(gen1.Objects).with(objs{segObject: segObj(gen3Doc)}))
	res3 := harness.feed(gen3)
	require.Equal(t, flagruntime.OutcomeApplied, res3.Outcome)
	require.Len(t, afterSeen, 2)
	assert.NotContains(t, afterSeen[1].status, audienceSegmentName)
	assert.Contains(t, afterSeen[1].status, secondLookup)
	assert.Equal(t, segment.Member, afterSeen[1].state)
}
