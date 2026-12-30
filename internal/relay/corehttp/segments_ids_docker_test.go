//go:build docker

package corehttp_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/valkeystore"
)

const (
	idsAlice      = "alice"
	idsBob        = "bob"
	idsAliceCap   = "Alice"
	idsSpaces     = "   "
	idsSpacedUp   = " Alice "
	idsCarol      = "carol"
	idsBobCap     = "BOB"
	idsSpacedBob  = " Bob "
	onErrMember   = "member"
	onErrNot      = "notMember"
	flagDyn       = "dyn-flag"
	flagMatch     = "match-flag"
	layoutSet     = "set"
	layoutKeys    = "keys"
	singleClient  = "forceSingleClient: true, "
	raisedMaxLine = "    maxIdBytes: 1024\n"
)

// idRig is a relay with one dynamic segment "audience" on a real store of the kind; resolver is the content of
// segments.resolver (indented by two spaces for each line) and definition the rest of the segment definition.
func idRig(tb testing.TB, store *valkeyStore, kind, resolver, definition, flags string) *v2 {
	tb.Helper()

	single := ""
	if kind == kindValkey {
		single = singleClient
	}

	rig := newV2With(tb, &v2Options{
		connections: "  audiences: {type: " + kind + ", addresses: [\"" + store.address + "\"], " + single +
			"lookupTimeout: 2s, timeouts: {connect: 2s}}\n",
		extra: "segments:\n  resolver:\n    callTimeout: 2s\n" + resolver,
		cold:  true,
	})
	rig.flags[dynFlagsObject] = []byte(flags)
	rig.segments = map[string][]byte{segObjectName: []byte(segHeaderYAML + "  - name: beta\n    members: [alice]\n" +
		"  - name: audience\n    connection: audiences\n" + definition)}
	rig.sets = valkeyRigSets()
	rig.publish(tb)
	rig.poll(tb)

	return rig
}

func (s *valkeyStore) mset(tb testing.TB, keys ...string) {
	tb.Helper()

	for _, key := range keys {
		require.NoError(tb, s.client.Do(tb.Context(), s.client.B().Set().Key(key).Value("1").Build()).Error())
	}
}

// An id that is empty after the normalisation is not a member and is not a store error: the store is healthy and was
// not asked, so neither the onError of the segment nor the onError of the rule applies.
func TestE2E_BlankIDIsNotAMemberOnAHealthyStore(t *testing.T) {
	t.Parallel()

	store := startValkey(t)

	tests := []struct {
		name      string
		onError   string
		flag      string
		id        string // the JSON text of the targeting key
		wantValue bool
	}{
		{name: "member, a member", onError: onErrMember, flag: flagDyn, id: idsAlice, wantValue: true},
		{name: "member, another spelling", onError: onErrMember, flag: flagDyn, id: " ALICE ", wantValue: true},
		{name: "member, not a member", onError: onErrMember, flag: flagDyn, id: idsBob},
		{name: "member, empty", onError: onErrMember, flag: flagDyn, id: ""},
		{name: "member, spaces", onError: onErrMember, flag: flagDyn, id: idsSpaces},
		{name: "member, tab", onError: onErrMember, flag: flagDyn, id: `\t`},
		{name: "member, no-break space", onError: onErrMember, flag: flagDyn, id: ` `},
		{name: "notMember, spaces", onError: onErrNot, flag: flagDyn, id: idsSpaces},
		{name: "notMember, tab", onError: onErrNot, flag: flagDyn, id: `\t`},
		{name: "notMember, no-break space", onError: onErrNot, flag: flagDyn, id: ` `},
		{name: "rule match, spaces", onError: onErrNot, flag: flagMatch, id: idsSpaces},
		{name: "rule match, no-break space", onError: onErrNot, flag: flagMatch, id: ` `},
	}

	for _, onError := range []string{onErrMember, onErrNot} {
		store.add(t, "blank:"+onError, idsAlice)
	}

	rigs := map[string]*v2{}

	for _, onError := range []string{onErrMember, onErrNot} {
		rigs[onError] = idRig(t, store, kindValkey, "    default: {breaker: {enabled: false}, normalize: trimLower}\n",
			"    mode: lookup\n    key: blank:"+onError+"\n    onError: "+onError+"\n    lru: {hold: false}\n",
			onErrorFlags)
		awaitEval(t, rigs[onError], idsAlice, isMember, "the store answers")
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := tryEval(rigs[tt.onError], tt.flag, tt.id)
			require.NoError(t, err)
			assert.Equal(t, tt.wantValue, got.Value)
			assert.Nil(t, got.Metadata[flagruntime.MetadataSegmentStatus], "no store error, the store is healthy")
		})
	}
}

// segments.resolver.maxIdBytes reaches the store provider: an id of 600 bytes is not a member (and the status is
// healthy) at the default of 512, and a member when the limit is raised to 1024, in both layouts and for both stores
// that speak the protocol.
func TestE2E_MaxIDBytesReachesTheStoreProvider(t *testing.T) {
	t.Parallel()

	store := startValkey(t)
	long := strings.Repeat("x", 600)

	type layout struct {
		seed       func(key string)
		definition string
	}

	layouts := map[string]layout{
		layoutSet: {
			definition: "    lru: {hold: false}\n",
			seed:       func(key string) { store.add(t, key, idsAlice); store.add(t, key, long) },
		},
		layoutKeys: {
			definition: "    layout: keys\n",
			seed:       func(key string) { store.mset(t, key+idsAlice, key+long) },
		},
	}

	tests := []struct {
		// wantStatus is the reported segment status: nil, as the key is absent, for a healthy answer
		wantStatus any
		name       string
		kind       string
		layout     string
		resolver   string
		wantValue  bool
	}{
		{name: "valkey set default", kind: kindValkey, layout: layoutSet, wantValue: false, wantStatus: nil},
		{name: "valkey set raised", kind: kindValkey, layout: layoutSet, resolver: raisedMaxLine, wantValue: true},
		{name: "valkey keys default", kind: kindValkey, layout: layoutKeys, wantValue: false, wantStatus: nil},
		{name: "valkey keys raised", kind: kindValkey, layout: layoutKeys, resolver: raisedMaxLine, wantValue: true},
		{name: "redis set default", kind: kindRedis, layout: layoutSet, wantValue: false, wantStatus: nil},
		{name: "redis set raised", kind: kindRedis, layout: layoutSet, resolver: raisedMaxLine, wantValue: true},
		{name: "redis keys default", kind: kindRedis, layout: layoutKeys, wantValue: false, wantStatus: nil},
		{name: "redis keys raised", kind: kindRedis, layout: layoutKeys, resolver: raisedMaxLine, wantValue: true},
	}

	for i, tt := range tests {
		key := fmt.Sprintf("maxid:%d:", i)
		if tt.layout == layoutSet {
			key = strings.TrimSuffix(key, ":")
		}

		layouts[tt.layout].seed(key)

		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := idRig(t, store, tt.kind, tt.resolver+"    default: {breaker: {enabled: false}}\n",
				"    mode: lookup\n    key: '"+key+"'\n"+layouts[tt.layout].definition, dynFlagsYAML)
			awaitEval(t, rig, idsAlice, isMember, "the store answers")

			got, err := tryEval(rig, flagDyn, long)
			require.NoError(t, err)
			assert.Equal(t, tt.wantValue, got.Value)
			assert.Equal(t, tt.wantStatus, got.Metadata[flagruntime.MetadataSegmentStatus])
		})
	}
}

// A segment that the writer filled with normalised ids is read the same way in both modes: the relay normalises the id
// of a snapshot segment as it normalises a lookup, so the id that was given to the writer is a member.
func TestE2E_SegmentWrittenWithNormalizeIsReadTheSameWay(t *testing.T) {
	t.Parallel()

	store := startValkey(t)

	backend, err := valkeystore.New(store.client)
	require.NoError(t, err)

	type spelling struct {
		id     string
		member bool
	}

	// what the writer stored is Alice and bob, normalised as the segment says
	trimmed := []spelling{
		{idsBob, true}, {idsAlice, true}, {idsAliceCap, true}, {idsSpacedUp, true}, {idsBobCap, true}, {"carol", false},
	}

	tests := []struct {
		name      string
		mode      segments.Mode
		normalize segments.Normalization
		spellings []spelling
	}{
		{
			name:      "lookup trimLower",
			mode:      segments.ModeLookup,
			normalize: segments.NormalizeTrimLower,
			spellings: trimmed,
		},
		{
			name:      "snapshot trimLower",
			mode:      segments.ModeSnapshot,
			normalize: segments.NormalizeTrimLower,
			spellings: trimmed,
		},
		{
			name: "snapshot none", mode: segments.ModeSnapshot, normalize: segments.NormalizeNone,
			spellings: []spelling{
				{idsBob, true},
				{idsAliceCap, true},
				{idsAlice, false},
				{idsSpacedUp, false},
				{idsBobCap, false},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			key := "norm:" + strings.ReplaceAll(tt.name, " ", "-")
			prefix := key + ":p:"

			writer, newErr := segments.New(backend,
				[]segments.Definition{{Name: staleSegment, Key: key, Mode: tt.mode}},
				segments.WithNormalize(tt.normalize), segments.WithKeyPrefix(prefix))
			require.NoError(t, newErr)

			_, setErr := writer.Set(t.Context(), staleSegment, []string{idsAliceCap, idsBob})
			require.NoError(t, setErr)

			rig := newV2With(t, &v2Options{
				connections: "  audiences: {type: valkey, addresses: [\"" + store.address + "\"], " + singleClient +
					"keyPrefix: '" + prefix + "', lookupTimeout: 2s, timeouts: {connect: 2s}}\n",
				extra: "segments:\n  resolver:\n    callTimeout: 2s\n    default: {breaker: {enabled: false}, normalize: " + string(
					tt.normalize,
				) + "}\n",
				cold: true,
			})
			rig.flags[dynFlagsObject] = []byte(dynFlagsYAML)
			rig.segments = map[string][]byte{
				segObjectName: []byte(segHeaderYAML + "  - name: beta\n    members: [alice]\n" +
					"  - name: audience\n    connection: audiences\n    mode: " + string(tt.mode) + "\n    key: " + key + "\n"),
			}
			rig.sets = valkeyRigSets()
			rig.publish(t)
			rig.poll(t)

			awaitEval(t, rig, idsBob, isMember, "the segment is loaded")

			for _, sp := range tt.spellings {
				assert.EventuallyWithT(t, func(collect *assert.CollectT) {
					got, evalErr := tryEval(rig, flagDyn, sp.id)
					if assert.NoError(collect, evalErr) {
						assert.Equal(collect, sp.member, isMember(got), "%q: %+v", sp.id, got)
					}
				}, 3*time.Second, 50*time.Millisecond)
			}
		})
	}
}

// A snapshot segment serves both kinds of data: members the writer SDK stored in the normalised form, and members that
// were loaded by hand exactly as the callers send the ids. A member under either form is a member; the id is never
// answered from a form that neither stored.
func TestE2E_SnapshotServesNormalisedAndRawMembers(t *testing.T) {
	t.Parallel()

	store := startValkey(t)

	backend, err := valkeystore.New(store.client)
	require.NoError(t, err)

	type spelling struct {
		id     string
		member bool
	}

	tests := []struct {
		name      string
		normalize segments.Normalization
		members   []string
		spellings []spelling
		// written is true for members that the writer SDK stored, false for members added by hand
		written bool
	}{
		{
			name: "raw trimLower", normalize: segments.NormalizeTrimLower,
			members: []string{idsAliceCap, idsSpacedBob, idsCarol, idsSpaces},
			spellings: []spelling{
				{idsAliceCap, true}, {idsSpacedBob, true}, {idsCarol, true}, {"Carol", true},
				{idsAlice, false}, {idsBob, false}, {idsBobCap, false}, {idsSpaces, false}, {"", false},
			},
		},
		{
			name: "writer trimLower", normalize: segments.NormalizeTrimLower, written: true,
			members: []string{idsAliceCap, idsBob},
			spellings: []spelling{
				{idsAliceCap, true}, {idsAlice, true}, {" ALICE ", true}, {idsBobCap, true},
				{idsCarol, false}, {idsSpaces, false},
			},
		},
		{
			name: "raw none", normalize: segments.NormalizeNone,
			members: []string{idsAliceCap, idsSpacedBob, idsSpaces},
			spellings: []spelling{
				{idsAliceCap, true}, {idsSpacedBob, true}, {idsSpaces, true}, {idsAlice, false}, {idsBob, false},
			},
		},
		{
			name: "writer none", normalize: segments.NormalizeNone, written: true,
			members: []string{idsAliceCap, idsBob},
			spellings: []spelling{
				{idsAliceCap, true}, {idsBob, true}, {idsAlice, false}, {idsSpacedBob, false}, {idsBobCap, false},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			key := "both:" + strings.ReplaceAll(tt.name, " ", "-")
			prefix := key + ":p:"

			if tt.written {
				writer, newErr := segments.New(backend,
					[]segments.Definition{{Name: staleSegment, Key: key, Mode: segments.ModeSnapshot}},
					segments.WithNormalize(tt.normalize), segments.WithKeyPrefix(prefix))
				require.NoError(t, newErr)

				_, setErr := writer.Set(t.Context(), staleSegment, tt.members)
				require.NoError(t, setErr)
			} else {
				// an explicit key is used as it is; the relay may or may not put the prefix before the version key
				for _, versionKey := range []string{key + ":v", prefix + key + ":v"} {
					version := store.client.B().Set().Key(versionKey).Value("1").Build()
					require.NoError(t, store.client.Do(t.Context(), version).Error())
				}

				add := store.client.B().Sadd().Key(key).Member(tt.members...).Build()
				require.NoError(t, store.client.Do(t.Context(), add).Error())
			}

			rig := newV2With(t, &v2Options{
				connections: "  audiences: {type: valkey, addresses: [\"" + store.address + "\"], " + singleClient +
					"keyPrefix: '" + prefix + "', lookupTimeout: 2s, timeouts: {connect: 2s}}\n",
				extra: "segments:\n  resolver:\n    callTimeout: 2s\n    default: {breaker: {enabled: false}, normalize: " + string(
					tt.normalize,
				) + "}\n",
				cold: true,
			})
			rig.flags[dynFlagsObject] = []byte(dynFlagsYAML)

			versioned := ""
			if !tt.written {
				versioned = "    version: {key: " + key + ":v, interval: 100ms}\n"
			}

			rig.segments = map[string][]byte{
				segObjectName: []byte(segHeaderYAML + "  - name: beta\n    members: [alice]\n" +
					"  - name: audience\n    connection: audiences\n    mode: snapshot\n    key: " + key + "\n" + versioned),
			}
			rig.sets = valkeyRigSets()
			rig.publish(t)
			rig.poll(t)

			awaitEval(t, rig, tt.spellings[0].id, isMember, "the segment is loaded")

			for _, sp := range tt.spellings {
				assert.EventuallyWithT(t, func(collect *assert.CollectT) {
					got, evalErr := tryEval(rig, flagDyn, sp.id)
					if assert.NoError(collect, evalErr) {
						assert.Equal(collect, sp.member, isMember(got), "%q: %+v", sp.id, got)
					}
				}, 3*time.Second, 50*time.Millisecond)
			}
		})
	}
}
