package flagruntime_test

import (
	"maps"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/modules/core/dto"
)

func TestFrozenFlagSetDoesNotFollowItsSourcesUntilTheEntryIsValidAgain(t *testing.T) {
	t.Parallel()

	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})
	good := objs{"f1": flagsObj(1, "x"), setsName: setsObj(t, fset("a", src("f1"), keyA))}
	invalid := setsObj(t, fset("a", nil, keyA))

	first := buildAndCommit(t, builder, content(1, good))
	frozen := buildAndCommit(t, builder, content(2, good.with(objs{setsName: invalid})))

	assert.Equal(t, flagruntime.StateDegraded, frozen.Runtime.FlagSets["a"].State)
	assert.Same(t, first.Runtime.FlagSets["a"].Flags["x"], frozen.Runtime.FlagSets["a"].Flags["x"])

	// the source changes while the entry is invalid: the flag set is not rebuilt and does not serve new flags
	later := buildAndCommit(t, builder, content(3, good.with(objs{setsName: invalid, "f1": flagsObj(9, "x")})))

	assert.Empty(t, later.Rebuilt)
	assert.Same(t, frozen.Runtime.FlagSets["a"], later.Runtime.FlagSets["a"])
	assert.EqualValues(t, 1, value(later.Runtime.FlagSets["a"], "x"))

	// the entry is valid again: the flag set follows its sources
	valid := buildAndCommit(t, builder, content(4, good.with(objs{"f1": flagsObj(9, "x")})))

	assert.Equal(t, flagruntime.StateServing, valid.Runtime.FlagSets["a"].State)
	assert.EqualValues(t, 9, value(valid.Runtime.FlagSets["a"], "x"))
	assert.Equal(t, []string{"a"}, rebuiltNames(valid))
}

func TestPlaceholderRoutesItsKeysAndBecomesRealWhenTheEntryIsValid(t *testing.T) {
	t.Parallel()

	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})
	files := objs{"f1": flagsObj(1, "x")}

	holder := buildAndCommit(t, builder, content(1, files.with(objs{setsName: setsObj(t, fset("a", nil, keyA))})))

	set, ok := routedSet(holder.Runtime, keyA)
	require.True(t, ok, "a valid key of an invalid entry reaches the flag set")
	assert.Equal(t, flagruntime.StatePending, set.State)
	assert.Empty(t, set.Flags)
	assert.Equal(t, 1, set.APIKeys)

	// still invalid in the next generation: the placeholder is reused
	again := buildAndCommit(t, builder, content(2, files.with(objs{setsName: setsObj(t, fset("a", nil, keyA))})))

	assert.Same(t, set, again.Runtime.FlagSets["a"])
	assert.Empty(t, again.Rebuilt)

	fixed := buildAndCommit(t, builder, content(3, files.with(objs{setsName: setsObj(t, fset("a", src("f1"), keyA))})))

	assert.Equal(t, flagruntime.StateServing, fixed.Runtime.FlagSets["a"].State)
	assert.Equal(t, []string{"x"}, flagNames(fixed.Runtime.FlagSets["a"]))
}

func TestDocumentsParseOncePerChecksumAndInvalidDocumentsAreRemembered(t *testing.T) {
	t.Parallel()

	var parsed int

	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{
		OnParse: func(event flagruntime.ParseEvent) {
			if event.Kind == flagruntime.KindFlagSets {
				parsed++
			}
		},
	})
	doc := setsObj(t, fset("a", src("f1"), keyA))
	files := objs{"f1": flagsObj(1, "x")}

	// the same bytes under two names: parsed once, the second name is served from the cache
	buildAndCommit(t, builder, content(1, files.with(objs{docs1: doc, docs2: doc})))
	assert.Equal(t, 1, parsed)

	bad := obj(flagruntime.KindFlagSets, []byte("flagSets: [unterminated"))

	// an undecodable document keeps the previous flag sets; the same bad bytes again are not parsed again
	buildAndCommit(t, builder, content(2, files.with(objs{docs1: bad, docs2: doc})))
	again := buildAndCommit(t, builder, content(3, files.with(objs{docs1: bad, docs2: doc})))

	assert.Equal(t, 2, parsed)
	assert.Equal(t, flagruntime.ObjectInvalid, again.Runtime.Status.Objects[docs1].State)

	// back to the good bytes: the table of the held document is still right, no flag set is rebuilt
	back := buildAndCommit(t, builder, content(4, files.with(objs{docs1: doc, docs2: doc})))

	assert.Equal(t, flagruntime.ObjectOK, back.Runtime.Status.Objects[docs1].State)
	assert.Empty(t, back.Rebuilt)
	assert.Equal(t, 2, parsed, "the good bytes were still cached")
}

func TestRepeatedFailuresAreRemembered(t *testing.T) {
	t.Parallel()

	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})
	files := objs{"f1": flagsObj(1, "x"), setsName: setsObj(t, fset("a", src("f1"), keyA))}

	buildAndCommit(t, builder, content(1, files))

	badFlags := obj(flagruntime.KindFlags, []byte("x: [unterminated"))
	staleDoc := flagruntime.Object{Kind: flagruntime.KindFlagSets, State: flagruntime.ObjectStale, Reason: "etag"}

	first := buildAndCommit(t, builder, content(2, files.with(objs{"f1": badFlags, setsName: staleDoc})))
	second := buildAndCommit(t, builder, content(3, files.with(objs{"f1": badFlags, setsName: staleDoc})))

	assert.Equal(t, flagruntime.ObjectInvalid, second.Runtime.Status.Objects["f1"].State)
	assert.Equal(t, flagruntime.ObjectStale, second.Runtime.Status.Objects[setsName].State)
	assert.Same(t, first.Runtime.Status.Objects["f1"], second.Runtime.Status.Objects["f1"], "nothing is rebuilt")
	assert.Same(t, first.Runtime.Status.Objects[setsName], second.Runtime.Status.Objects[setsName])
	assert.Empty(t, second.Rebuilt)
}

func TestUndecodableDocumentOnColdStartDefinesNothing(t *testing.T) {
	t.Parallel()

	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})
	built := buildAndCommit(t, builder, content(1, objs{
		"f1":     flagsObj(1, "x"),
		setsName: obj(flagruntime.KindFlagSets, []byte("flagSets: [unterminated")),
	}))

	assert.Empty(t, built.Runtime.FlagSets)
	assert.Equal(t, flagruntime.ObjectInvalid, built.Runtime.Status.Objects[setsName].State)
}

func TestInvalidEntryWithAnAlreadyHeldNameIsReportedOnly(t *testing.T) {
	t.Parallel()

	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})
	built := buildAndCommit(t, builder, content(1, objs{
		"f1":  flagsObj(1, "x"),
		docs1: setsObj(t, fset("a", src("f1"), keyA)),
		docs2: setsObj(t, fset("a", nil, keyB)),
	}))

	assert.Len(t, built.Runtime.FlagSets, 1)
	assert.Equal(t, flagruntime.StateServing, built.Runtime.FlagSets["a"].State)
	assert.Equal(t, []string{"x"}, flagNames(built.Runtime.FlagSets["a"]))

	_, routed := routedSet(built.Runtime, keyB)
	assert.False(t, routed, "the key of the entry that lost the name does not route")
}

func TestFrozenAndPlaceholderSetsAreReusedByAFullPass(t *testing.T) {
	t.Parallel()

	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})
	good := objs{"f1": flagsObj(1, "x"), setsName: setsObj(t, fset("a", src("f1"), keyA))}
	invalid := setsObj(t, fset("a", nil, keyA), fset("b", nil, keyB))

	buildAndCommit(t, builder, content(1, good))

	first := buildAndCommit(t, builder, content(2, good.with(objs{setsName: invalid})))

	// an object is added: the entries are walked again, and both flag sets are carried over
	second := buildAndCommit(t, builder, content(3, good.with(objs{setsName: invalid, extraName: flagsObj(2, "z")})))

	assert.Empty(t, second.Rebuilt)
	assert.Same(t, first.Runtime.FlagSets["a"], second.Runtime.FlagSets["a"])
	assert.Same(t, first.Runtime.FlagSets["b"], second.Runtime.FlagSets["b"])
	assert.Equal(t, flagruntime.StateDegraded, second.Runtime.FlagSets["a"].State)
	assert.Equal(t, flagruntime.StatePending, second.Runtime.FlagSets["b"].State)
}

func TestEngineHashesObjectsThatHaveNoChecksumWithoutChangingTheContent(t *testing.T) {
	t.Parallel()

	harness := newRig(t, flagruntime.Hooks{})
	harness.start()

	files := objs{
		"f1":     {Kind: flagruntime.KindFlags, Format: controlplane.FormatYAML, Bytes: flagsYAML(1, "x")},
		setsName: {Kind: flagruntime.KindFlagSets, Bytes: setsObj(t, fset("a", src("f1"), keyA)).Bytes},
	}

	res := harness.feed(content(1, files))

	require.Equal(t, flagruntime.OutcomeApplied, res.Outcome)
	assert.Empty(t, files["f1"].Checksum, "the content of the caller is not changed")
	assert.NotEmpty(t, harness.holder.Load().Status.Objects["f1"].Checksum)

	again := harness.feed(content(1, files))

	assert.Equal(t, flagruntime.CodeDuplicate, again.Code, "the same bytes are the same content")
}

// stale marks an object stale, keeping its bytes (the reader serves the last good bytes of a stale name).
func stale(in *flagruntime.Object) flagruntime.Object {
	out := *in
	out.State, out.Reason = flagruntime.ObjectStale, "error"

	return out
}

// A stale object that carries bytes is the last good content of the reader (restored from its cache directory
// after a restart). A runtime that never loaded the name serves it, and reports the object stale; a runtime that
// holds content of the name keeps what it has. Without this a restart would lose the last-known-good content.
func TestStaleObject_AdoptedOnlyWhenNeverLoaded(t *testing.T) {
	t.Parallel()

	good := flagsObj(7, "f")
	other := flagsObj(8, "f")
	broken := obj(flagruntime.KindFlags, []byte("{{ not yaml"))
	doc := setsObj(t, fset("s", src(flagsName), keyA))

	tests := []struct {
		wantValue        any
		first            objs
		second           objs
		name             string
		wantState        flagruntime.ObjectState
		wantSetState     flagruntime.SetState
		wantFlags        []string
		wantFirst        inputClaim
		wantSecond       inputClaim
		wantParsed       int
		wantDecodes      bool
		wantSameChecksum bool
	}{
		{
			name:      "stale with bytes, never loaded",
			wantFirst: inputClaim{flagruntime.ObjectStale, true}, wantDecodes: true,
			first:     objs{flagsName: stale(&good), setsName: doc},
			wantValue: 7, wantState: flagruntime.ObjectStale, wantSetState: flagruntime.StateDegraded,
			wantParsed: 2, wantFlags: []string{"f"},
		},
		{
			name:      "stale without bytes, never loaded",
			wantFirst: inputClaim{flagruntime.ObjectStale, false},
			first: objs{
				flagsName: {Kind: flagruntime.KindFlags, Format: "yaml", Checksum: "x", State: flagruntime.ObjectStale},
				setsName:  doc,
			},
			wantValue:    nil,
			wantState:    flagruntime.ObjectStale,
			wantSetState: flagruntime.StatePending,
			wantParsed:   1,
			wantFlags:    []string{},
		},
		{
			name:      "stale with bytes that do not decode",
			wantFirst: inputClaim{flagruntime.ObjectStale, true}, wantDecodes: false,
			first:     objs{flagsName: stale(&broken), setsName: doc},
			wantValue: nil, wantState: flagruntime.ObjectInvalid, wantSetState: flagruntime.StatePending,
			wantParsed: 2, wantFlags: []string{},
		},
		{
			name:      "stale with other bytes after a good load keeps the loaded content",
			wantFirst: inputClaim{flagruntime.ObjectOK, true}, wantSecond: inputClaim{flagruntime.ObjectStale, true},
			wantDecodes: true, wantSameChecksum: false,
			first:     objs{flagsName: good, setsName: doc},
			second:    objs{flagsName: stale(&other), setsName: doc},
			wantValue: 7, wantState: flagruntime.ObjectStale, wantSetState: flagruntime.StateDegraded,
			wantParsed: 2, wantFlags: []string{"f"},
		},
		{
			name:      "recovery to the same checksum is not parsed again",
			wantFirst: inputClaim{flagruntime.ObjectStale, true}, wantSecond: inputClaim{flagruntime.ObjectOK, true},
			wantDecodes: true, wantSameChecksum: true,
			first:     objs{flagsName: stale(&good), setsName: doc},
			second:    objs{flagsName: good, setsName: doc},
			wantValue: 7, wantState: flagruntime.ObjectOK, wantSetState: flagruntime.StateServing,
			wantParsed: 2, wantFlags: []string{"f"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			first := tt.first[flagsName]
			assertInput(t, "first", &first, tt.wantFirst)

			if tt.wantFirst.bytes {
				_, decodeErr := dto.ConvertToFlagStruct(tt.first[flagsName].Bytes, tt.first[flagsName].Format)
				assert.Equal(t, tt.wantDecodes, decodeErr == nil, "the bytes of the first input decode")
			}

			if tt.second != nil {
				second := tt.second[flagsName]
				assertInput(t, "second", &second, tt.wantSecond)
				assert.Equal(
					t,
					tt.wantSameChecksum,
					tt.first[flagsName].Checksum == tt.second[flagsName].Checksum,
					"the two inputs have the same checksum",
				)
			}

			parsed := 0
			harness := newRig(t, flagruntime.Hooks{OnParse: func(flagruntime.ParseEvent) { parsed++ }})
			harness.start()

			res := harness.feed(content(1, tt.first))
			require.Equal(t, flagruntime.OutcomeApplied, res.Outcome, res.Detail)

			if tt.second != nil {
				res = harness.feed(content(1, tt.second))
				require.Equal(t, flagruntime.OutcomeApplied, res.Outcome, res.Detail)
			}

			run := harness.holder.Load()
			set := run.FlagSets["s"]
			require.NotNil(t, set)

			assert.Equal(t, tt.wantValue, value(set, "f"))
			assert.ElementsMatch(t, tt.wantFlags, flagNames(set))
			assert.Equal(t, tt.wantSetState, set.State)
			assert.Equal(t, tt.wantState, run.Status.Objects["flags"].State)
			assert.Equal(t, tt.wantParsed, parsed)
		})
	}
}

// A stale flag-set document follows the same rule as a stale flags object: read when never loaded, otherwise the
// loaded one stays; bytes that do not decode leave the document invalid; recovery to the same bytes is not parsed
// again.
func TestStaleDocument_AdoptedOnlyWhenNeverLoaded(t *testing.T) {
	t.Parallel()

	doc := setsObj(t, fset("s", src(flagsName), keyA))
	other := setsObj(t, fset("other", src(flagsName), keyB))
	broken := obj(flagruntime.KindFlagSets, []byte("flagSets: [[["))
	flags := flagsObj(1, "f")

	tests := []struct {
		first            objs
		second           objs
		name             string
		wantDoc          flagruntime.ObjectState
		wantSets         []string
		wantFirst        inputClaim
		wantSecond       inputClaim
		wantParsed       int
		wantDecodes      bool
		wantSameChecksum bool
	}{
		{
			name: "never loaded, readable", first: objs{flagsName: flags, setsName: stale(&doc)},
			wantFirst: inputClaim{flagruntime.ObjectStale, true}, wantDecodes: true,
			wantDoc: flagruntime.ObjectStale, wantParsed: 2, wantSets: []string{"s"},
		},
		{
			name: "never loaded, not decodable", first: objs{flagsName: flags, setsName: stale(&broken)},
			wantFirst: inputClaim{flagruntime.ObjectStale, true}, wantDecodes: false,
			wantDoc: flagruntime.ObjectInvalid, wantParsed: 2, wantSets: []string{},
		},
		{
			name: "loaded: the other bytes are not read", first: objs{flagsName: flags, setsName: doc},
			wantFirst: inputClaim{flagruntime.ObjectOK, true}, wantSecond: inputClaim{flagruntime.ObjectStale, true},
			wantDecodes: true, wantSameChecksum: false,
			second:  objs{flagsName: flags, setsName: stale(&other)},
			wantDoc: flagruntime.ObjectStale, wantParsed: 2, wantSets: []string{"s"},
		},
		{
			name: "back to ok with the same bytes", first: objs{flagsName: flags, setsName: stale(&doc)},
			wantFirst: inputClaim{flagruntime.ObjectStale, true}, wantSecond: inputClaim{flagruntime.ObjectOK, true},
			wantDecodes: true, wantSameChecksum: true,
			second:  objs{flagsName: flags, setsName: doc},
			wantDoc: flagruntime.ObjectOK, wantParsed: 2, wantSets: []string{"s"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			first := tt.first[setsName]
			assertInput(t, "first", &first, tt.wantFirst)

			_, _, decodeErr := controlplane.UnmarshalFlagSet(tt.first[setsName].Bytes)
			assert.Equal(t, tt.wantDecodes, decodeErr == nil, "the bytes of the first input decode")

			if tt.second != nil {
				second := tt.second[setsName]
				assertInput(t, "second", &second, tt.wantSecond)
				assert.Equal(
					t,
					tt.wantSameChecksum,
					tt.first[setsName].Checksum == tt.second[setsName].Checksum,
					"the two inputs have the same checksum",
				)
			}

			parsed := 0
			harness := newRig(t, flagruntime.Hooks{OnParse: func(flagruntime.ParseEvent) { parsed++ }})
			harness.start()

			res := harness.feed(content(1, tt.first))
			require.Equal(t, flagruntime.OutcomeApplied, res.Outcome, res.Detail)

			if tt.second != nil {
				res = harness.feed(content(1, tt.second))
				require.Equal(t, flagruntime.OutcomeApplied, res.Outcome, res.Detail)
			}

			run := harness.holder.Load()

			assert.ElementsMatch(t, tt.wantSets, slices.Collect(maps.Keys(run.FlagSets)))
			assert.Equal(t, tt.wantDoc, run.Status.Objects[setsName].State)
			assert.Equal(t, tt.wantParsed, parsed)
		})
	}
}

// The last known good definition of a single flag lives in the memory of the running engine only. A restart that
// adopts stale bytes holding a flag that fails validation has no earlier definition of it: the flag is absent and
// counted as rejected (not kept), the other flags of the object are served. This pins that limit (see the docs).
func TestStaleObject_RejectedFlagHasNoEarlierDefinitionAfterARestart(t *testing.T) {
	t.Parallel()

	harness := newRig(t, flagruntime.Hooks{})
	harness.start()

	bytes := obj(flagruntime.KindFlags, join(flagsYAML(7, "f"), badYAML()))
	doc := setsObj(t, fset("s", src(flagsName), keyA))

	res := harness.feed(content(1, objs{flagsName: stale(&bytes), setsName: doc}))
	require.Equal(t, flagruntime.OutcomeApplied, res.Outcome, res.Detail)

	run := harness.holder.Load()

	assert.Equal(t, []string{"f"}, flagNames(run.FlagSets["s"]))
	assert.Equal(t, flagruntime.StateDegraded, run.FlagSets["s"].State)

	rejected := run.Status.Objects[flagsName].Rejected
	require.Len(t, rejected, 1)
	assert.Equal(t, "y", rejected[0].Flag)
	assert.False(t, rejected[0].Kept)
}

// inputClaim is what a row says about the input object of one of its steps: the state it is fed in and whether it
// carries bytes, asserted on the fixture so that a row cannot pass with another input than its name says.
type inputClaim struct {
	state flagruntime.ObjectState
	bytes bool
}

// assertInput asserts the claim of a row on an input object. An empty state of an object is ok.
func assertInput(t *testing.T, name string, input *flagruntime.Object, claim inputClaim) {
	t.Helper()

	state := input.State
	if state == "" {
		state = flagruntime.ObjectOK
	}

	assert.Equal(t, claim.state, state, "%s: the state of the input", name)
	assert.Equal(t, claim.bytes, len(input.Bytes) > 0, "%s: the input carries bytes", name)
}
