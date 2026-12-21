package corehttp_test

import (
	"bufio"
	"context"
	jsonv2 "encoding/json/v2"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"weak"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	pendingKey  = "pending-key"
	pendingName = "pending"
	userCtx     = `{"context":{"targetingKey":"user-1","tier":"vip"}}`
)

func TestAdapter_Resolver(t *testing.T) {
	t.Parallel()

	rig := newV2(t)
	adapter := corehttp.NewAdapter(rig.core)

	tests := []struct {
		name         string
		key          string
		wantName     string
		wantErr      string
		wantKey      bool
		wantAdminKey bool
	}{
		{name: "a flag set key", key: tenantKey, wantName: setName, wantKey: true},
		{name: "an admin key has no flag set", key: adminKey, wantErr: "flagset not found for API key",
			wantKey: true, wantAdminKey: true},
		{name: "an unknown key", key: "unknown-key", wantErr: "flagset not found for API key"},
		{name: "an empty key", key: "", wantErr: "no API key provided"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			name, nameErr := adapter.FlagSetName(tt.key)
			flagSet, setErr := adapter.FlagSet(tt.key)

			assert.Equal(t, tt.wantName, name)
			assert.Equal(t, tt.wantKey, adapter.KeyExists(tt.key))
			assert.Equal(t, tt.wantAdminKey, adapter.AdminKeyExists(tt.key))

			if tt.wantErr != "" {
				require.EqualError(t, nameErr, tt.wantErr)
				require.EqualError(t, setErr, tt.wantErr)
				assert.Nil(t, flagSet, "no typed nil in the interface")

				return
			}

			require.NoError(t, nameErr)
			require.NoError(t, setErr)
			assert.NotNil(t, flagSet)
		})
	}

	assert.False(t, adapter.IsDefaultFlagSet())
	assert.True(t, adapter.AuthenticationEnabled())
	assert.Equal(t, max(len(tenantKey), len(adminKey)), adapter.MaxKeyLen())
}

func TestAdapter_FlagSetView(t *testing.T) {
	t.Parallel()

	rig := newV2(t)
	adapter := corehttp.NewAdapter(rig.core)

	flagSet, err := adapter.FlagSet(tenantKey)
	require.NoError(t, err)

	again, err := adapter.FlagSet(tenantKey)
	require.NoError(t, err)
	assert.Same(t, flagSet, again, "a flag set has one view per runtime")

	set := rig.core.Holder().Load().FlagSets[setName]
	assert.Equal(t, set.ModifiedAt, flagSet.GetCacheRefreshDate())
	assert.Empty(t, flagSet.GetEvaluationContextEnrichment())
	assert.False(t, flagSet.ForceRefresh())

	flags, err := flagSet.GetFlagsFromCache()
	require.NoError(t, err)
	assert.Len(t, flags, len(set.Flags))

	flagsCtx, err := flagSet.GetFlagsFromCacheWithContext(t.Context())
	require.NoError(t, err)
	assert.Len(t, flagsCtx, len(flags))

	res, err := flagSet.RawVariation(t.Context(), "string-flag", ffcontext.NewEvaluationContext("u"), nil)
	require.NoError(t, err)
	assert.Equal(t, "alpha", res.Value)

	_, err = flagSet.RawVariation(t.Context(), "no-such-flag", ffcontext.NewEvaluationContext("u"), "fallback")
	require.Error(t, err)

	states := flagSet.GetFlagStates(t.Context(), ffcontext.NewEvaluationContext("u"), []string{"string-flag"})
	assert.Len(t, states.GetFlags(), 1)

	all := flagSet.AllFlagsState(t.Context(), ffcontext.NewEvaluationContext("u"))
	assert.Len(t, all.GetFlags(), len(set.Flags))

	// the exporters take feature events only: a tracking event is dropped. The two raw evaluations above each hand
	// a feature event to the exporters, asynchronously, so the queue is drained first (Shutdown returns when the
	// exporters have delivered everything they hold) and the delivered events are then exactly those two.
	flagSet.CollectTrackingEventData(&exporter.TrackingEvent{
		Kind:              "",
		ContextKind:       "",
		UserKey:           "",
		CreationDate:      0,
		Key:               "",
		EvaluationContext: nil,
		TrackingDetails:   nil,
	})

	drain, cancel := context.WithTimeout(t.Context(), waitBound)
	defer cancel()

	require.NoError(t, rig.core.Shutdown(drain))
	close(rig.events.got)

	var delivered []string
	for event := range rig.events.got {
		delivered = append(delivered, event.Key)
	}

	assert.ElementsMatch(t, []string{"string-flag", "no-such-flag"}, delivered)
}

func TestServer_Events(t *testing.T) {
	t.Parallel()

	rig := newV2(t)

	// the evaluation of a flag that tracks its events reaches the exporters through the evaluator
	status, _, _ := do(t, http.MethodPost, rig.url+pathOFREPOne+"bool-flag", userCtx, keyHeader(tenantKey))
	require.Equal(t, http.StatusOK, status)
	assert.Equal(t, "bool-flag", awaitEvent(t, rig).Key)

	// an event that a client collects goes to the exporters of the core
	event := `{"events":[{"kind":"feature","contextKind":"user","userKey":"client","creationDate":1680246000,` +
		`"key":"string-flag","variation":"v","value":true,"default":false,"version":"1","source":"PROVIDER_CACHE"}]}`
	status, _, body := do(t, http.MethodPost, rig.url+pathCollector, event, keyHeader(tenantKey))
	require.Equal(t, http.StatusOK, status)
	assert.JSONEq(t, `{"ingestedContentCount":1}`, string(body))
	assert.Equal(t, "string-flag", awaitEvent(t, rig).Key)
}

// TestServer_CollectorHoldsEventsToTheFlagsOfTheKey: a caller exports events for the flags of its own flag set only: an
// event for a flag that the flag set does not hold (the flag of another tenant) is dropped and not counted as ingested.
func TestServer_CollectorHoldsEventsToTheFlagsOfTheKey(t *testing.T) {
	t.Parallel()

	rig := newV2(t)

	event := func(key string) string {
		return `{"kind":"feature","contextKind":"user","userKey":"client","creationDate":1680246000,` +
			`"key":"` + key + `","variation":"v","value":true,"default":false,"version":"1","source":"PROVIDER_CACHE"}`
	}

	body := `{"events":[` + event("other-tenant-flag") + `,` + event("string-flag") + `]}`

	status, _, answer := do(t, http.MethodPost, rig.url+pathCollector, body, keyHeader(tenantKey))
	require.Equal(t, http.StatusOK, status)
	assert.JSONEq(t, `{"ingestedContentCount":1}`, string(answer))
	assert.Equal(t, "string-flag", awaitEvent(t, rig).Key)
	assert.Empty(t, rig.events.got, "the event of the flag that is not the tenant's is not exported")
}

func awaitEvent(t *testing.T, rig *v2) *exporter.FeatureEvent {
	t.Helper()

	select {
	case event := <-rig.events.got:
		return event
	case <-time.After(waitBound):
		require.FailNow(t, "no event reached the exporters")
	}

	return nil
}

func TestServer_Monitoring(t *testing.T) {
	t.Parallel()

	rig := newV2(t)

	status, _, body := do(t, http.MethodGet, rig.opsURL+"/health", "", nil)
	assert.Equal(t, http.StatusOK, status)
	assert.JSONEq(t, `{"initialized":true}`, string(body))

	status, _, body = do(t, http.MethodGet, rig.opsURL+"/info", "", nil)
	require.Equal(t, http.StatusOK, status)

	var info struct {
		Flagsets map[string]string `json:"flagsets"`
	}

	require.NoError(t, jsonv2.Unmarshal(body, &info, jsonkit.Lenient()))
	assert.Contains(t, info.Flagsets, setName)
}

// TestServer_FlagSetLifecycle follows a flag set through the states the handlers answer: unavailable (known, never
// loaded), serving, removed.
func TestServer_FlagSetLifecycle(t *testing.T) {
	t.Parallel()

	rig := newV2(t)

	// a flag set file that names a flag file that does not exist: the flag set is not served (the file is named in
	// /info), its key is unknown, the others keep serving. The pass makes no new generation.
	rig.sets = append(rig.sets, flagspec.FlagSet{Name: pendingName, Sources: []string{"not-published"},
		APIKeys: []string{pendingKey}})
	rig.refreshWithoutChange(t)

	status, _, body := do(t, http.MethodPost, rig.url+pathOFREPOne+"bool-flag", userCtx, keyHeader(pendingKey))
	assert.Equal(t, http.StatusUnauthorized, status, "a flag set that is not served: its key is unknown")
	assert.JSONEq(t, `{"message":"Unauthorized"}`, string(body))

	status, _, _ = do(t, http.MethodPost, rig.url+pathOFREPOne+"bool-flag", userCtx, keyHeader(tenantKey))
	assert.Equal(t, http.StatusOK, status)

	// a removed flag set: its key is unknown, the others keep serving
	rig.sets = rig.sets[1:]
	rig.publish(t)
	rig.poll(t)

	status, _, body = do(t, http.MethodPost, rig.url+pathOFREPOne+"bool-flag", userCtx, keyHeader(tenantKey))
	assert.Equal(t, http.StatusUnauthorized, status, "a removed flag set answers 401")
	assert.JSONEq(t, `{"message":"Unauthorized"}`, string(body))

	status, _, _ = do(t, http.MethodPost, rig.url+pathOFREPBulk, userCtx, keyHeader(tenantKey))
	assert.Equal(t, http.StatusUnauthorized, status)

	status, _, _ = do(t, http.MethodPost, rig.url+pathOFREPOne+"bool-flag", userCtx, keyHeader(pendingKey))
	assert.Equal(t, http.StatusUnauthorized, status)
}

// TestServer_HandlersDoNotChangeResults: the results of the evaluations are shared, the handlers only read them.
func TestServer_HandlersDoNotChangeResults(t *testing.T) {
	t.Parallel()

	rig := newV2(t)
	set := rig.core.Holder().Load().FlagSets[setName]

	tableBefore, err := jsonv2.Marshal(set.Flags, jsonkit.Wire())
	require.NoError(t, err)

	cases := allCases()

	first := make([][]byte, len(cases))

	for idx, tt := range cases {
		_, _, first[idx] = do(t, tt.method, rig.url+tt.path, tt.body, tt.headers)
	}

	for idx, tt := range cases {
		_, _, again := do(t, tt.method, rig.url+tt.path, tt.body, tt.headers)
		assert.Equal(t, string(first[idx]), string(again), tt.name)
	}

	tableAfter, err := jsonv2.Marshal(set.Flags, jsonkit.Wire())
	require.NoError(t, err)
	assert.JSONEq(t, string(tableBefore), string(tableAfter), "the shared table is unchanged")
	assert.Same(t, set, rig.core.Holder().Load().FlagSets[setName], "no new runtime was needed")

	// the value of an evaluation, evaluated again after the handlers added their keys to its metadata
	flagSet, err := corehttp.NewAdapter(rig.core).FlagSet(tenantKey)
	require.NoError(t, err)

	for key := range set.Flags {
		one, oneErr := flagSet.RawVariation(t.Context(), key, ffcontext.NewEvaluationContext("u"), nil)
		two, twoErr := flagSet.RawVariation(t.Context(), key, ffcontext.NewEvaluationContext("u"), nil)
		assert.Equal(t, oneErr, twoErr, key)
		assert.Equal(t, one, two, key)
	}
}

// TestE2E_ChangeAfterOnePoll serves the evaluation API over HTTP from a core on a file store: an object changes and
// the new value is served after one poll, without a restart.
func TestE2E_ChangeAfterOnePoll(t *testing.T) {
	t.Parallel()

	rig := newV2(t)

	value := func() string {
		status, _, body := do(t, http.MethodPost, rig.url+pathOFREPOne+"string-flag", userCtx, bearer(tenantKey))
		require.Equal(t, http.StatusOK, status)

		var res struct {
			Value string `json:"value"`
		}

		require.NoError(t, jsonv2.Unmarshal(body, &res, jsonkit.Lenient()))

		return res.Value
	}

	assert.Equal(t, "alpha", value())

	// a client of the change stream is told about the change
	ctx, cancel := context.WithTimeout(t.Context(), waitBound)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		rig.url+"/stream/v1/sse/flag/change?apiKey="+tenantKey, http.NoBody)
	require.NoError(t, err)

	resp, err := rig.client.Do(req)
	require.NoError(t, err)

	defer func() { require.NoError(t, resp.Body.Close()) }()

	require.Equal(t, http.StatusOK, resp.StatusCode)

	lines := bufio.NewScanner(resp.Body)
	// the server flushes its first comment once the client is registered
	require.True(t, lines.Scan(), "the stream did not open")

	rig.flags[flagsObject] = []byte(strings.Replace(flagsYAML, "a: alpha", "a: gamma", 1))
	rig.publish(t)
	rig.poll(t)

	assert.Equal(t, "gamma", value())

	var data string

	for lines.Scan() {
		if after, ok := strings.CutPrefix(lines.Text(), "data:"); ok {
			data = after

			break
		}
	}

	assert.Contains(t, data, "refetchEvaluation")
	// the bytes of the event are the same on every replica: the etag and the store time of the configuration
	assert.Regexp(t, `^ ?\{"type":"refetchEvaluation","etag":"[^"]+","lastModified":\d+\}$`, data)
	cancel()
}

// currentRuntime is the runtime the core serves, held weakly: a test that wants to know whether something keeps a
// runtime alive must not keep it alive itself.
func currentRuntime(rig *v2) weak.Pointer[flagruntime.Runtime] {
	return weak.Make(rig.core.Holder().Load())
}

// released reports whether the garbage collector has reclaimed the runtime: nothing holds it any more. A runtime that
// is held stays held through every collection, so a few of them settle the question without waiting.
func released(runtimePtr weak.Pointer[flagruntime.Runtime]) bool {
	const collections = 5

	for range collections {
		runtime.GC()

		if runtimePtr.Value() == nil {
			return true
		}
	}

	return false
}

// The adapter holds the views of the runtime that is served and nothing of the one before it: right after a swap, with
// no request in between, the previous runtime (its flag sets, flags and tables, about 10 MB at the size of a large
// fleet) is garbage. A flag set that the swap did not change keeps its view, and one that it changed gets a new view.
func TestNewAdapter_ReleasesThePreviousRuntimeAtTheSwap(t *testing.T) {
	t.Parallel()

	tests := []struct {
		reload       func(rig *v2)
		name         string
		served       bool
		wantSameView bool
	}{
		{
			name: "a request was served before the swap, another flag set changed", served: true, wantSameView: true,
			reload: func(rig *v2) {
				rig.flags[otherSetName] = []byte(addedFlagYAML)
				rig.sets = append(rig.sets, flagspec.FlagSet{
					Name: otherSetName, Sources: []string{otherSetName}, APIKeys: []string{otherKey},
				})
			},
		},
		{
			name: "a request was served before the swap, the flag set changed", served: true,
			reload: func(rig *v2) {
				rig.flags[flagsObject] = []byte(strings.Replace(flagsYAML, "a: alpha", stringFlagEdited, 1))
			},
		},
		{
			name: "no request was served before the swap, the flag set changed",
			reload: func(rig *v2) {
				rig.flags[flagsObject] = []byte(strings.Replace(flagsYAML, "a: alpha", stringFlagEdited, 1))
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newV2(t)
			adapter := corehttp.NewAdapter(rig.core)
			previous := currentRuntime(rig)

			var before service.FlagSet

			if tt.served {
				served, err := adapter.FlagSet(tenantKey)
				require.NoError(t, err)

				before = served
			}

			tt.reload(rig)
			rig.publish(t)
			rig.poll(t)

			// no request since the swap: the table of the adapter was made when the runtime was stored
			assert.True(t, released(previous), "the previous runtime is garbage right after the swap")

			if !tt.served {
				return
			}

			after, err := adapter.FlagSet(tenantKey)
			require.NoError(t, err)

			if tt.wantSameView {
				assert.Same(t, before, after, "a flag set the swap did not change keeps its view")
			} else {
				assert.NotSame(t, before, after, "a flag set the swap changed has a new view")
			}
		})
	}
}

// The table of an adapter is made from the runtime that is current when the adapter is created, whatever stored
// runtimes came before, and a store that races the creation is never missed: once the swap has ended, the runtime
// before it is garbage although no request was served and no later swap came.
func TestNewAdapter_TableOfTheRuntimeCurrentAtCreation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// swapsBefore are the swaps made before the adapter is created.
		swapsBefore int
		// racing is the number of adapters created while a swap is made, each in its own goroutine.
		racing int
		// wantReleased is whether the runtime that was current before the last swap is garbage after it.
		wantReleased bool
	}{
		{name: "no swap before the adapter was created", wantReleased: true},
		{name: "a store happened before the adapter was created", swapsBefore: 1, wantReleased: true},
		{name: "several stores happened before the adapter was created", swapsBefore: 3, wantReleased: true},
		{name: "a store races the registration", racing: 4, wantReleased: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newV2(t)
			generation := 0

			swap := func() {
				generation++
				edited := strings.Replace(flagsYAML, "a: alpha", "a: gen"+strconv.Itoa(generation), 1)
				rig.flags[flagsObject] = []byte(edited)
				rig.publish(t)
				rig.poll(t)
			}

			for range tt.swapsBefore {
				swap()
			}

			adapters := make([]*corehttp.Adapter, 1+tt.racing)
			previous := currentRuntime(rig)

			var group sync.WaitGroup

			if tt.racing == 0 {
				adapters[0] = corehttp.NewAdapter(rig.core)
			}

			for i := range tt.racing {
				group.Go(func() { adapters[i] = corehttp.NewAdapter(rig.core) })
			}

			swap()
			group.Wait()

			assert.Equal(t, tt.wantReleased, released(previous), "the runtime before the swap is garbage")

			for _, adapter := range adapters {
				if adapter == nil {
					continue
				}

				got, err := adapter.FlagSet(tenantKey)
				require.NoError(t, err)
				assert.NotNil(t, got)
			}
		})
	}
}

// The flag set of the runtime states every optional behaviour of a flag set, and the adapter states that it polls the
// flag sources on request.
func TestAdapter_CapabilitiesAreStated(t *testing.T) {
	t.Parallel()

	rig := newV2(t)
	adapter := corehttp.NewAdapter(rig.core)

	flagSet, err := adapter.FlagSet(tenantKey)
	require.NoError(t, err)

	caps := flagSet.Capabilities()

	assert.NotNil(t, caps.Public)
	assert.NotNil(t, caps.Segments)
	assert.NotNil(t, caps.Versioned)
	assert.NotNil(t, caps.Events)
	assert.NotNil(t, caps.Changes)
	assert.NotNil(t, caps.ChangeTags)
	assert.NotNil(t, caps.ChangeBodies)
	assert.NotNil(t, caps.ConfigTags)
	assert.NotNil(t, caps.ConfigBodies)
	assert.NotNil(t, caps.Tagger)
	assert.NotNil(t, caps.Values)
	assert.NotNil(t, caps.Ordered)
	assert.False(t, caps.Public.IsPublic(), "a tenant flag set is not the public one")

	resolver := adapter.Capabilities()

	assert.Same(t, adapter, resolver.Refresher)
	assert.Nil(t, resolver.RefreshUnsupported)
}

// The configuration of a flag set carries the number of the swap that produced it: it grows when the flag set changes
// and stays when only another flag set does, which is the order the change streams keep events by.
func TestAdapter_ConfigSnapshotIsTheSwapThatRebuiltTheFlagSet(t *testing.T) {
	t.Parallel()

	rig := newV2(t)
	adapter := corehttp.NewAdapter(rig.core)

	snapshot := func() uint64 {
		flagSet, err := adapter.FlagSet(tenantKey)
		require.NoError(t, err)

		return flagSet.Capabilities().Versioned.ConfigSnapshot()
	}

	first := snapshot()
	assert.Positive(t, first)

	rig.flags[flagsObject] = []byte(strings.Replace(flagsYAML, "a: alpha", stringFlagEdited, 1))
	rig.publish(t)
	rig.poll(t)

	assert.Greater(t, snapshot(), first, "a rebuilt flag set has the newer snapshot")
}
