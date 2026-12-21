package flagdata_test

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// missingFlagSet is a flag set file whose flag file is not there.
const missingFlagSet = "apiKeys: [k]\nflags:\n  - {key: flags/missing.yaml}\n"

// chainStore is a bucket in memory: one page of keys, no request counting.
type chainStore struct {
	objectstore.NoLifecycle
	objectstore.NoHead

	objects  map[string][]byte
	modified map[string]time.Time
	mu       sync.Mutex
}

// chain is a change source on a store, joined to a consumer, with the passes run one at a time and no goroutine.
type chain struct {
	src  *polling.Source
	cons *flagdata.Consumer
	rec  *recorder
	clk  *fakeClock
	logs *bytes.Buffer
}

func newChainStore(files map[string]string) *chainStore {
	store := &chainStore{objects: map[string][]byte{}, modified: map[string]time.Time{}}
	for key, body := range files {
		store.objects[key] = []byte(body)
	}

	return store
}

func (s *chainStore) Get(_ context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	body, ok := s.objects[req.Key]

	switch {
	case !ok:
		return objectstore.Object{}, objectstore.ErrNotFound
	case int64(len(body)) > req.Limit:
		return objectstore.Object{}, objectstore.ErrTooLarge
	}

	return objectstore.Object{
		Bytes: slices.Clone(body), ETag: fmt.Sprintf(`"%x"`, body), Modified: s.modified[req.Key],
	}, nil
}

func (s *chainStore) List(_ context.Context, req objectstore.ListRequest) (objectstore.ListPage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var entries []objectstore.ListEntry

	for key, body := range s.objects {
		if strings.HasPrefix(key, req.Prefix) && key > req.Token {
			entries = append(entries, objectstore.ListEntry{
				Key: key, Marker: fmt.Sprintf("%x/%d", body, len(body)), Size: int64(len(body)),
				Modified: s.modified[key],
			})
		}
	}

	slices.SortFunc(entries, func(a, b objectstore.ListEntry) int { return strings.Compare(a.Key, b.Key) })

	page := objectstore.ListPage{Entries: entries}
	if len(entries) > objectstore.MaxPage {
		page.Entries = entries[:objectstore.MaxPage]
		page.Next = entries[objectstore.MaxPage-1].Key
	}

	return page, nil
}

func (s *chainStore) put(key, body string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.objects[key] = []byte(body)
}

// putAt writes an object and gives it the modification time that the store reports.
func (s *chainStore) putAt(key, body string, when time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.objects[key] = []byte(body)
	s.modified[key] = when
}

func (s *chainStore) remove(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.objects, key)
}

func newChain(t *testing.T, store *chainStore, tune func(*polling.Config)) *chain {
	t.Helper()

	return newChainOn(t, store, store, false, tune)
}

// newChainOn is a chain on any store that can read and list; readTwice is the setting of a file store.
func newChainOn(
	t *testing.T, store objectstore.ObjectStore, lister objectstore.Lister, readTwice bool,
	tune func(*polling.Config),
) *chain {
	t.Helper()

	logs := &bytes.Buffer{}
	clk := newFakeClock()
	logger := slog.New(slog.NewJSONHandler(logs, nil))

	cfg := &polling.Config{
		Backends: map[string]polling.Backend{connSrc: {Store: store, Lister: lister, ReadTwice: readTwice}},
		Sources:  []polling.SourceSpec{{Connection: connSrc, Prefix: dirSets}},
		Now:      clk.Now, Logger: logger, Concurrency: 4,
	}
	if tune != nil {
		tune(cfg)
	}

	src, err := polling.New(cfg)
	require.NoError(t, err)

	rec := &recorder{}

	return &chain{
		src: src, clk: clk, logs: logs, rec: rec,
		cons: flagdata.New(&flagdata.Config{Applier: rec, Now: clk.Now, Logger: logger}),
	}
}

// pass runs one pass of the source and hands its events to the consumer.
func (c *chain) pass(t *testing.T) error {
	t.Helper()

	out := make(chan flagsource.Event, 20_000)
	err := c.src.Poll(t.Context(), out)

	close(out)

	for event := range out {
		c.cons.Handle(t.Context(), &event)
	}

	if err != nil {
		return fmt.Errorf("pass: %w", err)
	}

	return nil
}

func TestChain_NoSecretIsShown(t *testing.T) {
	t.Parallel()

	secret := testsecret.Decode("aHVudGVyMi1TRUNSRVQtVkFMVUU=")

	store := newChainStore(map[string]string{
		"flagsets/one.yaml":   "apiKeys: [k]\nflags:\n  - {key: private/other.yaml}\n",
		"flagsets/two.yaml":   "apiKeys: " + secret + "\n",
		"flagsets/three.yaml": "apiKeys: [k3]\nflgas: " + secret + "\n",
		"flagsets/four.yaml":  "apiKeys: [k4]\nflags:\n  - {key: private/list.yaml}\n",
		"private/other.yaml":  secret + ": 1\n" + secret + "x:\n  variations: {" + secret + ": 1}\n",
		"private/list.yaml":   "- " + secret + "\n",
	})
	chain := newChain(t, store, nil)

	require.NoError(t, chain.pass(t))
	chain.clk.Advance(time.Hour)
	require.NoError(t, chain.pass(t))

	status := chain.cons.Status()
	require.Len(t, status.Invalid, 4)

	dump, err := jsonv2.Marshal(status, jsonkit.Wire())
	require.NoError(t, err)

	assert.NotContains(t, string(dump), secret)
	assert.NotContains(t, chain.logs.String(), secret)
	assert.Contains(t, chain.logs.String(), "not usable")
}

// A flag set whose flag set file was read but that never had servable content (its flag file is missing) is listed in
// the status that /info shows, with the file and the reason, and the log names the file and the reason once, however
// many passes follow.
func TestChain_NeverServableFlagSetIsShown(t *testing.T) {
	t.Parallel()

	store := newChainStore(
		map[string]string{"flagsets/a.yaml": missingFlagSet},
	)
	chain := newChain(t, store, nil)

	for range 3 {
		require.NoError(t, chain.pass(t))
		chain.clk.Advance(time.Hour)
	}

	status := chain.cons.Status()
	require.Len(t, status.Invalid, 1)
	assert.Contains(t, status.Invalid[0].File, "flagsets/a.yaml")
	assert.Contains(t, status.Invalid[0].Reason, "flags/missing.yaml")
	assert.False(t, status.Invalid[0].KeptPrevious, "there is no earlier version")

	logs := chain.logs.String()
	assert.Equal(t, 1, strings.Count(logs, "flag data: a flag set file is not usable"), "one line, not one per pass")
	assert.Contains(t, logs, "flagsets/a.yaml")
	assert.Contains(t, logs, "flags/missing.yaml")
	assert.Contains(t, logs, "WARN")
}

// A second flag set file that is not usable comes after the first (the places of a source report one after the other):
// the log names each file once, and does not name the first one again.
func TestChain_ANewUnusableFlagSetFileIsNamedOnceAndTheOldOneNotAgain(t *testing.T) {
	t.Parallel()

	first := "flagsets/first.yaml"
	store := newChainStore(
		map[string]string{first: missingFlagSet},
	)
	chain := newChain(t, store, nil)

	require.NoError(t, chain.pass(t))

	store.put("flagsets/b.yaml", "apiKeys: [j]\nflags:\n  - {key: flags/missing.yaml}\n")
	chain.clk.Advance(time.Hour)
	require.NoError(t, chain.pass(t))

	// a missing flag file settles for a second complete pass before it is told
	chain.clk.Advance(time.Hour)
	require.NoError(t, chain.pass(t))

	logs := chain.logs.String()
	assert.Equal(t, 2, strings.Count(logs, "flag data: a flag set file is not usable"), "one line for each file")
	assert.Equal(t, 1, strings.Count(logs, first), "the first file is not named again")
	assert.Equal(t, 1, strings.Count(logs, "flagsets/b.yaml"))
}

func TestChain_ShownTextIsBounded(t *testing.T) {
	t.Parallel()

	long := strings.Repeat("a", 200)

	tests := []struct {
		name      string
		connValue string
		wantNot   string
	}{
		{name: "control characters", connValue: `"x\u0001\u001b[31my"`, wantNot: "\x1b"},
		{name: "long", connValue: long, wantNot: long},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newChainStore(map[string]string{
				"flagsets/bad.yaml": "apiKeys: [k]\nflags:\n  - {connection: " + tt.connValue + ", key: flags/a.yaml}\n",
			})
			chain := newChain(t, store, nil)

			require.NoError(t, chain.pass(t))

			status := chain.cons.Status()
			require.Len(t, status.Invalid, 1)
			assert.NotContains(t, status.Invalid[0].Reason, tt.wantNot)
			assert.Contains(t, status.Invalid[0].Reason, "not one of the connections")
			assert.Less(t, len(status.Invalid[0].Reason), 200)
		})
	}
}

func TestChain_Hostile(t *testing.T) {
	t.Parallel()

	many := map[string]string{fileA: flagFile(1)}
	for i := range 10_000 {
		many[fmt.Sprintf("flagsets/set-%05d.yaml", i)] = fmt.Sprintf(
			"apiKeys: [key-%d]\nflags:\n  - {key: flags/a.yaml}\n",
			i,
		)
	}

	const okSet = "flagsets/ok.yaml"

	tests := []struct {
		files        map[string]string
		name         string
		wantPassErr  string
		wantFlagSets int
		wantInvalid  int
		maxObjects   int
	}{
		{name: "ten thousand flag set files", files: many, wantFlagSets: 10_000, maxObjects: 20_000},
		{
			name: "more keys under the prefix than the limit allows", files: many, maxObjects: 100,
			wantPassErr: "too many keys",
		},
		{
			name: "names that differ only by case", files: map[string]string{
				"flagsets/team.yaml": setNoName,
				"flagsets/Team.yaml": "apiKeys: [key-b]\nflags:\n  - {key: flags/a.yaml}\n",
				fileA:                flagFile(1),
			},
			wantFlagSets: 1, wantInvalid: 1,
		},
		{
			name: "objects that are not YAML",
			files: map[string]string{
				"flagsets/image.png": "\x89PNG",
				okSet:                setNoName,
				fileA:                flagFile(1),
			},
			wantFlagSets: 1,
		},
		{
			name: "a binary object with a YAML name",
			files: map[string]string{
				"flagsets/blob.yaml": "\x00\x01\x02\xff",
				okSet:                setNoName,
				fileA:                flagFile(1),
			},
			wantFlagSets: 1,
			wantInvalid:  1,
		},
		{
			name:        "a flag file that does not pass the checks is refused with its flag set",
			files:       map[string]string{okSet: setNoName, fileA: "f:\n  variations: {}\n"},
			wantInvalid: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			chain := newChain(t, newChainStore(tt.files), func(c *polling.Config) { c.MaxObjects = tt.maxObjects })

			err := chain.pass(t)
			if tt.wantPassErr != "" {
				require.ErrorContains(t, err, tt.wantPassErr)

				return
			}

			require.NoError(t, err)

			status := chain.cons.Status()
			assert.Equal(t, tt.wantFlagSets, status.FlagSets)
			assert.Len(t, status.Invalid, tt.wantInvalid)
		})
	}
}

func TestChain_ObjectLimit(t *testing.T) {
	t.Parallel()

	store := newChainStore(map[string]string{
		"flagsets/one.yaml": setNoName,
		fileA:               strings.Repeat("# "+strings.Repeat("x", 80)+"\n", 20) + flagFile(1),
	})
	chain := newChain(t, store, func(c *polling.Config) { c.MaxObjectBytes = 100 })

	require.NoError(t, chain.pass(t))

	status := chain.cons.Status()
	require.Len(t, status.Invalid, 1)
	assert.Contains(t, status.Invalid[0].Reason, "over 100 bytes")
}

// A flag set file that is gone leaves its claims to whoever claims them at once, and the file that comes first has them
// when it comes back: no clock and no history decides, only the order.
func TestChain_RivalTakesTheClaimsOfAFileThatIsGone(t *testing.T) {
	t.Parallel()

	const (
		prod  = "flagsets/prod.yaml"
		rival = "flagsets/rival.yaml"
	)

	prodSet := "apiKeys: [prod-key]\nflags:\n  - {key: flags/a.yaml}\n"
	rivalSet := "name: prod\napiKeys: [rival-key]\nflags:\n  - {key: flags/b.yaml}\n"
	store := newChainStore(map[string]string{fileA: flagFile(1), fileB: flagFile(2), prod: prodSet, rival: rivalSet})
	chain := newChain(t, store, nil)

	require.NoError(t, chain.pass(t))

	status := chain.cons.Status()
	assert.Equal(t, 1, status.FlagSets, "prod comes first by its object key")
	require.Len(t, status.Invalid, 1)
	assert.Contains(t, status.Invalid[0].Reason, "is claimed by src/"+prod)

	store.remove(prod)
	require.NoError(t, chain.pass(t))

	status = chain.cons.Status()
	assert.Equal(t, 1, status.FlagSets, "the rival has the name at once: nothing else claims it")
	assert.Empty(t, status.Invalid)

	store.put(prod, prodSet)
	require.NoError(t, chain.pass(t))

	status = chain.cons.Status()
	assert.Equal(t, 1, status.FlagSets, "prod is back and comes first")
	require.Len(t, status.Invalid, 1)
	assert.Contains(t, status.Invalid[0].File, "rival.yaml")
}

// A file that takes the name and the API key of another in one change is invalid, whatever its last good version says:
// ownership comes from what the files claim now, so every replica agrees on it.
func TestChain_TwoLostClaimsInvalid(t *testing.T) {
	t.Parallel()

	const (
		prod = "flagsets/prod.yaml"
		team = "flagsets/team.yaml"
	)

	store := newChainStore(map[string]string{
		fileA: flagFile(1), fileB: flagFile(2),
		prod: "apiKeys: [prod-key]\nflags:\n  - {key: flags/a.yaml}\n",
		team: "name: team\napiKeys: [team-key]\nflags:\n  - {key: flags/b.yaml}\n",
	})
	chain := newChain(t, store, nil)

	require.NoError(t, chain.pass(t))
	require.Equal(t, 2, chain.cons.Status().FlagSets)

	// the new version takes the name and the API key of prod
	store.put(team, "name: prod\napiKeys: [prod-key]\nflags:\n  - {key: flags/b.yaml}\n")
	require.NoError(t, chain.pass(t))

	status := chain.cons.Status()
	assert.Equal(t, 1, status.FlagSets, "prod is served, team lost its claims")
	require.Len(t, status.Invalid, 1)
	assert.Contains(t, status.Invalid[0].File, "team.yaml")
	assert.False(t, status.Invalid[0].KeptPrevious)
}

// Two files that claim one API key at a start: the one with the smaller object key has it, the other is invalid.
func TestChain_TwoFilesClaimOneKey(t *testing.T) {
	t.Parallel()

	store := newChainStore(map[string]string{
		fileA: flagFile(1), fileB: flagFile(2),
		"flagsets/a.yaml": "apiKeys: [shared-key]\nflags:\n  - {key: flags/a.yaml}\n",
		"flagsets/b.yaml": "apiKeys: [shared-key]\nflags:\n  - {key: flags/b.yaml}\n",
	})
	chain := newChain(t, store, nil)

	require.NoError(t, chain.pass(t))

	status := chain.cons.Status()
	assert.Equal(t, 1, status.FlagSets)
	require.Len(t, status.Invalid, 1)
	assert.Contains(t, status.Invalid[0].File, "flagsets/b.yaml")
	assert.Contains(t, status.Invalid[0].Reason, "is claimed by src/flagsets/a.yaml")
}

// A problem that goes away and comes back with the same file, reason and keptPrevious is named again; the status shows
// it at every moment it lasts.
func TestChain_AProblemThatComesBackIsNamedAgain(t *testing.T) {
	t.Parallel()

	const set = "flagsets/back.yaml"

	body := missingFlagSet
	store := newChainStore(map[string]string{set: body})
	chain := newChain(t, store, nil)

	require.NoError(t, chain.pass(t))
	require.Len(t, chain.cons.Status().Invalid, 1)

	// a missing flag file settles for a second complete pass before it is told
	chain.clk.Advance(time.Hour)
	require.NoError(t, chain.pass(t))

	store.remove(set)
	chain.clk.Advance(time.Hour)
	require.NoError(t, chain.pass(t))
	require.Empty(t, chain.cons.Status().Invalid, "the file is gone: no problem")

	store.put(set, body)
	chain.clk.Advance(time.Hour)
	require.NoError(t, chain.pass(t))
	require.Len(t, chain.cons.Status().Invalid, 1, "the status shows it at every moment")

	chain.clk.Advance(time.Hour)
	require.NoError(t, chain.pass(t))

	assert.Equal(t, 2, strings.Count(chain.logs.String(), "flag data: a flag set file is not usable"),
		"named once for each time it begins")
}
