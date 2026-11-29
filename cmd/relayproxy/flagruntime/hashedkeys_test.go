package flagruntime_test

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// Keys of the tests. uuidKey is a plain key with the shape of a UUID: any plain string works, this shape is one case.
const (
	uuidKey      = "3f2b8c1e-9a4d-4e7b-b1c6-0d5a2e8f7c93"
	hashedKey    = "k-7c1d9e52a0b84f3d8e6a21b5c4d3f9a8"
	otherHashed  = "k-0a1b2c3d4e5f60718293a4b5c6d7e8f9"
	absentKey    = "k-never-published"
	hashedKeyID  = "web-2026"
	otherKeyID   = "web-2027"
	flagsSource  = "f1"
	firstSetName = "a"
	nextSetName  = "b"
)

func entry(id, key string, expires *time.Time) controlplane.APIKey {
	return controlplane.APIKey{ID: id, SHA256: controlplane.HashKeyHex(key), Expires: expires}
}

// flipDigit returns the digest with the digit at pos replaced by another one.
func flipDigit(digest string, pos int) string {
	out := []byte(digest)
	if out[pos] == '0' {
		out[pos] = '1'
	} else {
		out[pos] = '0'
	}

	return string(out)
}

func at(offset time.Duration) *time.Time {
	when := clocktest.Instant().Add(offset)

	return &when
}

// utc is the first instant of a year, as an expires.
func utc(year int) *time.Time {
	when := time.Date(year, time.January, 1, 0, 0, 0, 0, time.UTC)

	return &when
}

func buildSets(t *testing.T, sets ...controlplane.FlagSet) *flagruntime.Runtime {
	t.Helper()

	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})

	return buildAndCommit(t, builder, content(1, objs{
		flagsSource: flagsObj(1, "x"),
		setsName:    setsObj(t, sets...),
	})).Runtime
}

func setWith(name string, keys ...controlplane.APIKey) controlplane.FlagSet {
	return controlplane.FlagSet{Name: name, Sources: src(flagsSource), APIKeys: keys}
}

func TestRuntime_Lookup(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		probe       string
		wantKeyID   string
		wantSetName string
		keys        []controlplane.APIKey
		wantRoute   flagruntime.Route
	}{
		{
			name: "a plain UUID-shaped key alone", keys: controlplane.PlainKeys(uuidKey), probe: uuidKey,
			wantSetName: firstSetName, wantRoute: flagruntime.RouteFlagSet,
		},
		{
			name: "any plain string works", keys: controlplane.PlainKeys("not a uuid, with spaces"),
			probe: "not a uuid, with spaces", wantSetName: firstSetName, wantRoute: flagruntime.RouteFlagSet,
		},
		{
			name: "a plain key next to an entry", keys: append(controlplane.PlainKeys(uuidKey),
				entry(hashedKeyID, hashedKey, nil)),
			probe: uuidKey, wantSetName: firstSetName, wantRoute: flagruntime.RouteFlagSet,
		},
		{
			name: "an entry next to a plain key", keys: append(controlplane.PlainKeys(uuidKey),
				entry(hashedKeyID, hashedKey, nil)),
			probe: hashedKey, wantKeyID: hashedKeyID, wantSetName: firstSetName, wantRoute: flagruntime.RouteFlagSet,
		},
		{
			name: "an entry alone", keys: []controlplane.APIKey{entry(hashedKeyID, hashedKey, nil)},
			probe: hashedKey, wantKeyID: hashedKeyID, wantSetName: firstSetName, wantRoute: flagruntime.RouteFlagSet,
		},
		{
			name: "two active entries: the first", keys: []controlplane.APIKey{
				entry(hashedKeyID, hashedKey, nil), entry(otherKeyID, otherHashed, nil),
			},
			probe: hashedKey, wantKeyID: hashedKeyID, wantSetName: firstSetName, wantRoute: flagruntime.RouteFlagSet,
		},
		{
			name: "two active entries: the second", keys: []controlplane.APIKey{
				entry(hashedKeyID, hashedKey, nil), entry(otherKeyID, otherHashed, nil),
			},
			probe: otherHashed, wantKeyID: otherKeyID, wantSetName: firstSetName, wantRoute: flagruntime.RouteFlagSet,
		},
		{
			name:        "an entry that expires later",
			keys:        []controlplane.APIKey{entry(hashedKeyID, hashedKey, at(time.Second))},
			probe:       hashedKey,
			wantKeyID:   hashedKeyID,
			wantSetName: firstSetName,
			wantRoute:   flagruntime.RouteFlagSet,
		},
		{
			name:      "an entry that expires now is rejected",
			keys:      []controlplane.APIKey{entry(hashedKeyID, hashedKey, at(0))},
			probe:     hashedKey,
			wantRoute: flagruntime.RouteUnknown,
		},
		{
			name:      "an expired entry is rejected",
			keys:      []controlplane.APIKey{entry(hashedKeyID, hashedKey, at(-time.Hour))},
			probe:     hashedKey,
			wantRoute: flagruntime.RouteUnknown,
		},
		{
			name:      "an entry that expired in the year 1600 is rejected",
			keys:      []controlplane.APIKey{entry(hashedKeyID, hashedKey, utc(1600))},
			probe:     hashedKey,
			wantRoute: flagruntime.RouteUnknown,
		},
		{
			name:      "an entry that expired in the year 1 is rejected",
			keys:      []controlplane.APIKey{entry(hashedKeyID, hashedKey, utc(1))},
			probe:     hashedKey,
			wantRoute: flagruntime.RouteUnknown,
		},
		{
			name:      "an entry that expired at the Unix epoch is rejected",
			keys:      []controlplane.APIKey{entry(hashedKeyID, hashedKey, utc(1970))},
			probe:     hashedKey,
			wantRoute: flagruntime.RouteUnknown,
		},
		{
			name:        "an entry that expires in the year 9999 is accepted",
			keys:        []controlplane.APIKey{entry(hashedKeyID, hashedKey, utc(9999))},
			probe:       hashedKey,
			wantKeyID:   hashedKeyID,
			wantSetName: firstSetName,
			wantRoute:   flagruntime.RouteFlagSet,
		},
		{
			name: "an expired entry leaves the plain key working", keys: append(controlplane.PlainKeys(uuidKey),
				entry(hashedKeyID, hashedKey, at(-time.Hour))),
			probe: uuidKey, wantSetName: firstSetName, wantRoute: flagruntime.RouteFlagSet,
		},
		{
			name: "an expired entry leaves the other entry working", keys: []controlplane.APIKey{
				entry(hashedKeyID, hashedKey, at(-time.Hour)), entry(otherKeyID, otherHashed, nil),
			},
			probe: otherHashed, wantKeyID: otherKeyID, wantSetName: firstSetName, wantRoute: flagruntime.RouteFlagSet,
		},
		{
			name: "an upper case digest is the same digest", keys: []controlplane.APIKey{{
				ID: hashedKeyID, SHA256: strings.ToUpper(controlplane.HashKeyHex(hashedKey)),
			}},
			probe: hashedKey, wantKeyID: hashedKeyID, wantSetName: firstSetName, wantRoute: flagruntime.RouteFlagSet,
		},
		{
			name: "an unpublished key", keys: []controlplane.APIKey{entry(hashedKeyID, hashedKey, nil)},
			probe: absentKey, wantRoute: flagruntime.RouteUnknown,
		},
		{
			name: "the digest itself is not a key", keys: []controlplane.APIKey{entry(hashedKeyID, hashedKey, nil)},
			probe: controlplane.HashKeyHex(hashedKey), wantRoute: flagruntime.RouteUnknown,
		},
		{
			name: "a key whose digest differs by one digit", keys: []controlplane.APIKey{{
				ID: hashedKeyID, SHA256: flipDigit(controlplane.HashKeyHex(hashedKey), 0),
			}},
			probe: hashedKey, wantRoute: flagruntime.RouteUnknown,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			run := buildSets(t, setWith(firstSetName, tt.keys...))
			match := run.Lookup(tt.probe)

			assert.Equal(t, tt.wantRoute, match.Route)
			assert.Equal(t, tt.wantKeyID, match.KeyID)

			set, route := run.Route(tt.probe)
			assert.Equal(t, tt.wantRoute, route)

			if tt.wantSetName == "" {
				assert.Nil(t, set)

				return
			}

			require.NotNil(t, set)
			assert.Equal(t, tt.wantSetName, set.Name)
			assert.Same(t, set, match.Set)
		})
	}
}

// A flipped digest never matches, whichever of the 64 digits differs: the whole digest is compared.
func TestRuntime_Lookup_EveryDigitCounts(t *testing.T) {
	t.Parallel()

	good := controlplane.HashKeyHex(hashedKey)

	for pos := range good {
		run := buildSets(
			t,
			setWith(firstSetName, controlplane.APIKey{ID: hashedKeyID, SHA256: flipDigit(good, pos)}),
		)

		assert.Equal(t, flagruntime.RouteUnknown, run.Lookup(hashedKey).Route, "digit %d", pos)
	}
}

func TestRuntime_Lookup_Swap(t *testing.T) {
	t.Parallel()

	both := setWith(
		firstSetName,
		append(
			controlplane.PlainKeys(uuidKey),
			entry(hashedKeyID, hashedKey, nil),
			entry(otherKeyID, otherHashed, nil),
		)...)
	oneLeft := setWith(firstSetName,
		append(controlplane.PlainKeys(uuidKey), entry(otherKeyID, otherHashed, nil))...)

	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})
	objects := func(set controlplane.FlagSet) objs {
		return objs{flagsSource: flagsObj(1, "x"), setsName: setsObj(t, set)}
	}

	before := buildAndCommit(t, builder, content(1, objects(both))).Runtime
	after := buildAndCommit(t, builder, content(2, objects(oneLeft))).Runtime

	tests := []struct {
		name      string
		run       *flagruntime.Runtime
		probe     string
		wantRoute flagruntime.Route
		wantCount int
	}{
		{"before: the old entry", before, hashedKey, flagruntime.RouteFlagSet, 3},
		{"before: the new entry", before, otherHashed, flagruntime.RouteFlagSet, 3},
		{"after: the old entry is gone", after, hashedKey, flagruntime.RouteUnknown, 2},
		{"after: the other entry keeps working", after, otherHashed, flagruntime.RouteFlagSet, 2},
		{"after: the plain key keeps working", after, uuidKey, flagruntime.RouteFlagSet, 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.wantRoute, tt.run.Lookup(tt.probe).Route)
			assert.Equal(t, tt.wantCount, tt.run.FlagSets[firstSetName].APIKeys)
			assert.Equal(t, tt.wantCount, tt.run.Status.FlagSets[firstSetName].APIKeys)
		})
	}
}

func TestRuntime_Lookup_AdminKey(t *testing.T) {
	t.Parallel()

	run := buildSets(t, setWith(firstSetName, entry(hashedKeyID, hashedKey, nil)))
	withAdmin := *run
	withAdmin.AdminKeys = map[string]struct{}{hashedKey: {}}

	match := withAdmin.Lookup(hashedKey)

	assert.Equal(t, flagruntime.RouteAdmin, match.Route, "an entry never turns an admin key into a flag set key")
	assert.Nil(t, match.Set)
	assert.Empty(t, match.KeyID)
}

func TestBuilder_HashedKeyConflicts(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		probe         string
		wantRoutedTo  string
		wantLostBy    string
		wantEntryName string
		sets          []controlplane.FlagSet
	}{
		{
			name: "an entry that stands for a plain key of an earlier flag set is lost",
			sets: []controlplane.FlagSet{
				setWith(firstSetName, controlplane.PlainKeys(uuidKey)...),
				setWith(nextSetName, entry(hashedKeyID, uuidKey, nil)),
			},
			probe: uuidKey, wantRoutedTo: firstSetName, wantLostBy: nextSetName, wantEntryName: nextSetName,
		},
		{
			name: "a plain key that an earlier entry stands for is lost",
			sets: []controlplane.FlagSet{
				setWith(firstSetName, entry(hashedKeyID, uuidKey, nil)),
				setWith(nextSetName, controlplane.PlainKeys(uuidKey)...),
			},
			probe: uuidKey, wantRoutedTo: firstSetName, wantLostBy: nextSetName, wantEntryName: nextSetName,
		},
		{
			name: "two flag sets with one digest: the first keeps it",
			sets: []controlplane.FlagSet{
				setWith(firstSetName, entry(hashedKeyID, hashedKey, nil)),
				setWith(nextSetName, entry(otherKeyID, hashedKey, nil)),
			},
			probe: hashedKey, wantRoutedTo: firstSetName, wantLostBy: nextSetName, wantEntryName: nextSetName,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			run := buildSets(t, tt.sets...)

			set, route := run.Route(tt.probe)
			require.Equal(t, flagruntime.RouteFlagSet, route)
			assert.Equal(t, tt.wantRoutedTo, set.Name)
			assert.Equal(t, 0, run.FlagSets[tt.wantLostBy].APIKeys)
			assert.Equal(t, flagruntime.StateDegraded, run.FlagSets[tt.wantLostBy].State)

			require.Len(t, run.Status.Entries, 1)
			assert.Equal(t, controlplane.CodeDuplicateKey, run.Status.Entries[0].Code)
			assert.Equal(t, tt.wantEntryName, run.Status.Entries[0].Name)
		})
	}
}

// A running flag set keeps the digest that it holds when a new flag set claims it first in document order.
func TestBuilder_HashedKeyConflicts_HeldKeyStays(t *testing.T) {
	t.Parallel()

	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})
	objects := func(sets ...controlplane.FlagSet) objs {
		return objs{flagsSource: flagsObj(1, "x"), setsName: setsObj(t, sets...)}
	}

	buildAndCommit(t, builder, content(1, objects(setWith(nextSetName, entry(hashedKeyID, hashedKey, nil)))))

	run := buildAndCommit(t, builder, content(2, objects(
		setWith(firstSetName, entry(otherKeyID, hashedKey, nil)),
		setWith(nextSetName, entry(hashedKeyID, hashedKey, nil)),
	))).Runtime

	set, route := run.Route(hashedKey)
	require.Equal(t, flagruntime.RouteFlagSet, route)
	assert.Equal(t, nextSetName, set.Name)
	assert.Equal(t, 0, run.FlagSets[firstSetName].APIKeys)
}

func TestBuilder_HashedKeyEntries(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		wantEntry  controlplane.Code
		keys       []controlplane.APIKey
		wantCount  int
		wantRoute  flagruntime.Route
		wantRouted bool
	}{
		{
			name: "a digest listed twice is one route",
			keys: []controlplane.APIKey{
				entry(hashedKeyID, hashedKey, nil), entry(otherKeyID, hashedKey, nil),
			},
			wantRoute:  flagruntime.RouteFlagSet,
			wantEntry:  controlplane.CodeDuplicateKey,
			wantCount:  1,
			wantRouted: true,
		},
		{
			name: "a malformed digest makes the entry invalid", keys: []controlplane.APIKey{
				{ID: hashedKeyID, SHA256: "abc"},
			},
			wantRoute: flagruntime.RouteUnknown, wantEntry: controlplane.CodeInvalidValue,
		},
		{
			name: "a malformed id makes the entry invalid", keys: []controlplane.APIKey{
				{ID: "bad id", SHA256: controlplane.HashKeyHex(hashedKey)},
			},
			wantRoute: flagruntime.RouteUnknown, wantEntry: controlplane.CodeInvalidValue,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			run := buildSets(t, setWith(firstSetName, tt.keys...))

			assert.Equal(t, tt.wantRoute, run.Lookup(hashedKey).Route)

			require.Len(t, run.Status.Entries, 1)
			assert.Equal(t, tt.wantEntry, run.Status.Entries[0].Code)

			if tt.wantRouted {
				assert.Equal(t, tt.wantCount, run.FlagSets[firstSetName].APIKeys)
			}
		})
	}
}

// Nothing of a key, and no digest of a plain key, is in the status that the relay prints.
func TestRuntime_Status_HoldsNoKey(t *testing.T) {
	t.Parallel()

	run := buildSets(t,
		setWith(firstSetName, append(controlplane.PlainKeys(uuidKey), entry(hashedKeyID, hashedKey, nil))...),
		setWith(nextSetName, entry(otherKeyID, uuidKey, nil)),
	)

	raw, err := json.Marshal(run.Status)
	require.NoError(t, err)

	text := string(raw)

	secrets := []string{uuidKey, hashedKey, controlplane.HashKeyHex(uuidKey), controlplane.HashKeyHex(hashedKey)}

	for _, secret := range secrets {
		assert.NotContains(t, text, secret)
	}
}

func TestKeyEntry_Expired(t *testing.T) {
	t.Parallel()

	now := clocktest.Instant()
	yearOne := time.Date(1, time.January, 1, 0, 0, 0, 0, time.UTC)
	epoch := time.Unix(0, 0).UTC()
	yearMax := time.Date(9999, time.December, 31, 0, 0, 0, 0, time.UTC)

	tests := []struct {
		expires     *time.Time
		name        string
		wantExpired bool
	}{
		{name: "never", expires: nil, wantExpired: false},
		{name: "later", expires: at(time.Nanosecond), wantExpired: false},
		{name: "at the instant", expires: at(0), wantExpired: true},
		{name: "earlier", expires: at(-time.Nanosecond), wantExpired: true},
		{name: "the year 1", expires: &yearOne, wantExpired: true},
		{name: "the epoch", expires: &epoch, wantExpired: true},
		{name: "the year 9999", expires: &yearMax, wantExpired: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			key := &flagruntime.KeyEntry{Expires: tt.expires}

			assert.Equal(t, tt.wantExpired, key.Expired(now))
		})
	}
}

// A flag set whose keys are all entries has keys: it never serves the requests without a key.
func TestRuntime_Route_EntriesAreNotPublic(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		keys       []controlplane.APIKey
		wantPublic bool
		wantRoute  flagruntime.Route
	}{
		{"only an entry", []controlplane.APIKey{entry(hashedKeyID, hashedKey, nil)}, false, flagruntime.RouteUnknown},
		{
			"an expired entry",
			[]controlplane.APIKey{entry(hashedKeyID, hashedKey, at(-time.Hour))},
			false,
			flagruntime.RouteUnknown,
		},
		{"no key at all", nil, true, flagruntime.RouteFlagSet},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			run := buildSets(t, setWith(firstSetName, tt.keys...))

			assert.Equal(t, tt.wantPublic, run.Public != nil)
			assert.Equal(t, tt.wantRoute, run.Lookup("").Route)
		})
	}
}

// An entry that breaks the rules makes the flag-set entry invalid: the last valid definition keeps serving.
func TestBuilder_InvalidEntryKeepsTheLastDefinition(t *testing.T) {
	t.Parallel()

	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})
	objects := func(set controlplane.FlagSet) objs {
		return objs{flagsSource: flagsObj(1, "x"), setsName: setsObj(t, set)}
	}

	buildAndCommit(t, builder, content(1, objects(setWith(firstSetName,
		append(controlplane.PlainKeys(uuidKey), entry(hashedKeyID, hashedKey, nil))...))))

	run := buildAndCommit(t, builder, content(2, objects(setWith(firstSetName,
		controlplane.APIKey{ID: hashedKeyID, SHA256: "short"}, controlplane.APIKey{Plain: otherHashed})))).Runtime

	assert.Equal(t, flagruntime.RouteFlagSet, run.Lookup(hashedKey).Route)
	assert.Equal(t, flagruntime.RouteFlagSet, run.Lookup(uuidKey).Route)
	assert.Equal(t, flagruntime.RouteUnknown, run.Lookup(otherHashed).Route)
	assert.Equal(t, hashedKeyID, run.Lookup(hashedKey).KeyID)
}
