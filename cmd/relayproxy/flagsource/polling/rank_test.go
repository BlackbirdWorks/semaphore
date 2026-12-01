package polling_test

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/polling"
)

const (
	connOther = "other"
	fileSetA  = "flagsets/a.yaml"
	fileSetB  = "flagsets/b.yaml"
	teamOne   = "teams/a/one.yaml"
	teamTwo   = "teams/b/two.yaml"
)

// newTwoSources is a source on two connections (or two prefixes), in the given order.
func newTwoSources(
	t *testing.T, first, second *memStore, specs []polling.SourceSpec,
) *polling.Source {
	t.Helper()

	src, err := polling.New(&polling.Config{
		Backends: map[string]polling.Backend{
			connSrc:   {Store: first, Lister: first},
			connOther: {Store: second, Lister: second},
		},
		Sources:     specs,
		Concurrency: 2,
	})
	require.NoError(t, err)

	return src
}

func setEventsOf(events []flagsource.Event) map[flagsource.Ref]flagsource.Event {
	out := map[flagsource.Ref]flagsource.Event{}

	for i := range events {
		if events[i].Kind == flagsource.KindSet {
			out[events[i].Set] = events[i]
		}
	}

	return out
}

// Every flag set file carries the precedence of its source: the position in the bootstrap file, from 1, and the
// flag set of the bootstrap file is 0. A file that two sources contain belongs to the earlier one.
func TestSource_Poll_Rank(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantRanks map[flagsource.Ref]int
		name      string
		specs     []polling.SourceSpec
	}{
		{
			name: "two connections in the order written",
			specs: []polling.SourceSpec{
				{Connection: connSrc, Prefix: setsPrefix},
				{Connection: connOther, Prefix: setsPrefix},
			},
			wantRanks: map[flagsource.Ref]int{
				{Connection: connSrc, Key: fileSetA}:   1,
				{Connection: connOther, Key: fileSetB}: 2,
			},
		},
		{
			name: "the other order",
			specs: []polling.SourceSpec{
				{Connection: connOther, Prefix: setsPrefix},
				{Connection: connSrc, Prefix: setsPrefix},
			},
			wantRanks: map[flagsource.Ref]int{
				{Connection: connSrc, Key: fileSetA}:   2,
				{Connection: connOther, Key: fileSetB}: 1,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			first := newMemStore(map[string]string{fileSetA: setA, fileA: flagFile(1)})
			second := newMemStore(map[string]string{fileSetB: setB, fileB: flagFile(2)})
			src := newTwoSources(t, first, second, tt.specs)

			events, err := pass(t, src)
			require.NoError(t, err)

			got := map[flagsource.Ref]int{}
			for ref, event := range setEventsOf(events) {
				got[ref] = event.Rank
			}

			assert.Equal(t, tt.wantRanks, got)
		})
	}
}

// A file that is under two overlapping sources belongs to the one listed first, whichever lists it.
func TestSource_Poll_RankOfOverlappingSources(t *testing.T) {
	t.Parallel()

	store := newMemStore(map[string]string{
		teamOne: "apiKeys: [key-a]\n", teamTwo: "apiKeys: [key-b]\n",
	})

	tests := []struct {
		want  map[string]int
		name  string
		specs []polling.SourceSpec
	}{
		{
			name:  "the whole connection first",
			specs: []polling.SourceSpec{{Connection: connSrc}, {Connection: connSrc, Prefix: "teams/a/"}},
			want:  map[string]int{teamOne: 1, teamTwo: 1},
		},
		{
			name:  "the inner prefix first",
			specs: []polling.SourceSpec{{Connection: connSrc, Prefix: "teams/a/"}, {Connection: connSrc}},
			want:  map[string]int{teamOne: 1, teamTwo: 2},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			src := newTwoSources(t, store, newMemStore(nil), tt.specs)

			events, err := pass(t, src)
			require.NoError(t, err)

			got := map[string]int{}

			for ref, event := range setEventsOf(events) {
				got[ref.Key] = event.Rank
			}

			assert.Equal(t, tt.want, got)
		})
	}
}

// The date of a flag file comes from its listing, also outside the prefix of every source, and a file that is written
// again with the same bytes is sent again with the new date.
func TestSource_Poll_DatesAreTheStoreDates(t *testing.T) {
	t.Parallel()

	first := time.Date(2025, 3, 1, 10, 0, 0, 0, time.UTC)
	later := first.Add(time.Hour)

	store := newMemStore(map[string]string{setsPrefix + "a.yaml": setA, fileA: flagFile(1)})
	store.modified[setsPrefix+"a.yaml"], store.modified[fileA] = first, first

	src := newSource(t, store, nil)

	events, err := pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(events))
	assert.Equal(t, first, events[0].Modified)
	assert.Equal(t, first, events[0].Files[0].Modified, "the flag file is outside the prefix of the source")

	// nothing changed: nothing is sent
	events, err = pass(t, src)
	require.NoError(t, err)
	assert.Equal(t, []flagsource.Kind{flagsource.KindPass}, kinds(events))

	// the flag file is written again with the same bytes
	store.mu.Lock()
	store.modified[fileA] = later
	store.mu.Unlock()

	events, err = pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(events))
	assert.Equal(t, later, events[0].Files[0].Modified)
	assert.Equal(t, 3, store.headsOf(fileA), "a folder with one wanted flag file costs one request for it in each pass")
	assert.Zero(t, store.listsOf(fileA), "no listing for one key: the store has a request for it")
	assert.Equal(t, first, events[0].Modified)
}

// The budgets are the ones of a source: a source that reads more than its budget is incomplete for itself, and the
// change // of another source is delivered in the same pass.
func TestSource_Poll_BudgetIsPerSource(t *testing.T) {
	t.Parallel()

	big := flagFile(1) + "# " + string(make([]byte, 4000))
	first := newMemStore(map[string]string{fileSetA: setA, fileA: flagFile(1)})
	second := newMemStore(map[string]string{fileSetB: setB, fileB: strings.ReplaceAll(big, "\x00", "x")})

	specs := []polling.SourceSpec{
		{Connection: connSrc, Prefix: setsPrefix},
		{Connection: connOther, Prefix: setsPrefix},
	}

	src, err := polling.New(&polling.Config{
		Backends: map[string]polling.Backend{
			connSrc:   {Store: first, Lister: first},
			connOther: {Store: second, Lister: second},
		},
		Sources: specs, Concurrency: 1, MaxTotalBytes: 3000,
	})
	require.NoError(t, err)

	events, err := pass(t, src)
	require.Error(t, err, "a source that could not be read in full is a partial failure of the pass")

	sets := setEventsOf(events)
	assert.Contains(t, sets, flagsource.Ref{Connection: connSrc, Key: fileSetA}, "the other source is served")
	assert.NotContains(t, sets, flagsource.Ref{Connection: connOther, Key: fileSetB})

	end := events[len(events)-1]
	require.Equal(t, flagsource.KindPass, end.Kind)
	require.Len(t, end.Incomplete, 1)
	assert.Equal(t, flagsource.Scope{Connection: connOther, Prefix: setsPrefix}, end.Incomplete[0].Scope)
	assert.Equal(t, flagsource.ReasonOverBudget, end.Incomplete[0].Reason)

	// the change of the source that is within its budget goes through while the other stays over
	first.put(fileA, flagFile(5))

	events, err = pass(t, src)
	require.Error(t, err)

	sets = setEventsOf(events)
	require.Contains(t, sets, flagsource.Ref{Connection: connSrc, Key: fileSetA})
	assert.Equal(
		t,
		flagFile(5),
		string(sets[flagsource.Ref{Connection: connSrc, Key: fileSetA}].Files[0].Bytes),
	)

	// the count of objects is the budget of a source too: two sources of two files each pass a limit of two objects
	// each, and neither stops the other
	small := newMemStore(map[string]string{fileSetA: setA, fileA: flagFile(1)})
	other := newMemStore(map[string]string{fileSetB: setB, fileB: flagFile(2)})

	counted, err := polling.New(&polling.Config{
		Backends: map[string]polling.Backend{
			connSrc:   {Store: small, Lister: small},
			connOther: {Store: other, Lister: other},
		},
		Sources: specs, Concurrency: 1, MaxObjects: 2,
	})
	require.NoError(t, err)

	events, err = pass(t, counted)
	require.NoError(t, err, "each source reads two objects: within its budget")
	assert.Len(t, setEventsOf(events), 2)
}

// A flag file outside the prefix of every source is asked for alone once in a pass, however many flag set files name it
// and whatever the answer is: a refused request is not made again for the next flag set file. A store without a request
// for one key is asked with a listing of the one key.
func TestSource_Poll_LoneKeyListIsAskedOncePerPass(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// failAfter makes every listing after this many fail; zero lets them all work
		failAfter int
		// noHead makes the store one without a request for one key; failHead makes that request fail
		noHead, failHead bool
		wantHeads        int
		wantKeyLists     int
	}{
		{name: "the request works", wantHeads: 1},
		{name: "the request fails", failHead: true, wantHeads: 1},
		{name: "no request for one key: the listing works", noHead: true, wantKeyLists: 1},
		{name: "no request for one key: the listing fails", noHead: true, failAfter: 1, wantKeyLists: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newMemStore(map[string]string{
				setsPrefix + "a.yaml": setA,
				setsPrefix + "b.yaml": "apiKeys: [key-b]\nflags:\n  - {key: flags/a.yaml}\n",
				setsPrefix + "c.yaml": "apiKeys: [key-c]\nflags:\n  - {key: flags/a.yaml}\n",
				fileA:                 flagFile(1),
			})
			store.failListAfter = tt.failAfter
			store.noHead, store.failHead = tt.noHead, tt.failHead
			store.failErr = &objectstore.FetchError{
				Err:       errDown,
				Reason:    objectstore.ReasonError,
				Retryable: true,
			}

			src := newSource(t, store, nil)

			events, err := pass(t, src)
			require.NoError(t, err)
			require.Equal(t, []flagsource.Kind{
				flagsource.KindSet, flagsource.KindSet, flagsource.KindSet, flagsource.KindPass,
			}, kinds(events))
			assert.Equal(t, tt.wantHeads, store.headsOf(fileA), "one request for the flag file in the pass")
			assert.Equal(t, tt.wantKeyLists, store.listsOf(fileA), "one listing of the one key in the pass")
			assert.Equal(t, 1, store.listsOf(setsPrefix))
		})
	}
}
