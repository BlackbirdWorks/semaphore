package relaycore_test

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/testhelpers/httpfake"
	"github.com/blackbirdworks/semaphore/testhelpers/memhttp"
)

const unresolvedMsg = "no segments object of their flag set defines"

const (
	unknownMsg = "unknown fields in flag files and segments files"
	readyMsg   = "flag data: a flag set is ready"
)

const readyManyMsg = "flag data: flag sets are ready"

// pair is the relay of [hungPair] with what a test drives and reads.
type pair struct {
	*rig

	fast    *httpfake.Server
	logs    *syncBuffer
	release func()
}

// ghostFlag is a flag file whose rule names segments that nothing defines.
func ghostFlag(value int, names ...string) []byte {
	terms := make([]string, 0, len(names))
	for _, name := range names {
		terms = append(terms, fmt.Sprintf("targetingKey in segment(%q)", name))
	}

	return fmt.Appendf(nil, `
%s:
  variations: {on: %d, off: 0}
  targeting:
    - {name: m, query: '%s', variation: on}
  defaultRule: {name: default, variation: off}
`, flagName, value, strings.Join(terms, " or "))
}

// hungPair is a relay on two http sources over memory: the fast one answers, the slow one holds its answer until
// release is called. The fast flag set is served and the first pull is still open when it returns.
func hungPair(t *testing.T, fastFlag []byte, slowFiles bool) *pair {
	t.Helper()

	fast, slow := httpfake.New(httpfake.ETag), httpfake.New(httpfake.ETag)
	fast.Put("flags/a.yaml", fastFlag)
	fast.Put("sets/one.yaml", []byte(setFileOne))

	if slowFiles {
		slow.Put("flags/b.yaml", flagsYAML(2))
		slow.Put("sets/two.yaml", []byte(setTwo))
	}

	release := slow.Hang()

	network := memhttp.New()
	network.Handle("fast.test", fast)
	network.Handle("slow.test", slow)

	opts := secretOptions(map[string]string{httpTokenEnv: httpToken()})
	deps, harness := newBubbleDeps(t, opts)
	deps.HTTPTransport = network
	logs := &syncBuffer{}
	deps.Logger = slog.New(slog.NewJSONHandler(logs, nil))

	doc := "version: 2\nstartTimeout: 1m\nconnections:\n  fast:\n" + httpConn("https://fast.test", "") + "  slow:\n" +
		httpConn("https://slow.test", "") +
		quietTail(httpSources("fast", "sets/one.yaml")+httpSources("slow", "sets/two.yaml"), "")

	harness.start(t, parse(t, doc, opts), deps)
	harness.settle(t)

	// the fast source is served while the other has not answered (the ghost segment matches nothing: the default)
	harness.wantServes(t, "key-one", flagruntime.RouteFlagSet, 0)

	return &pair{rig: harness, fast: fast, logs: logs, release: release}
}

// Segment names that no segments object defines are told once the first pull is complete, not while another source
// has not answered yet (its segments object may be the one that defines them), and again only when the names change.
func TestUnresolvedSegments_AreToldOnceAfterTheFirstPull(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		run := hungPair(t, ghostFlag(1, "ghost"), true)
		harness, fast, logs, release := run.rig, run.fast, run.logs, run.release

		assert.False(t, harness.core.Status().FlagSources.Data.Ready, "the first pull is open")
		assert.Zero(t, strings.Count(logs.String(), unresolvedMsg), "nothing is told against a partial read")

		release()

		for range 5 {
			_, route := harness.value("key-two")
			if route == flagruntime.RouteFlagSet {
				break
			}

			harness.poll(t)
		}

		gen := harness.awaitFirstPull(t)

		assert.Equal(t, 1, strings.Count(logs.String(), unresolvedMsg), "told once the first pull is complete")

		// a round with the same names is not told again
		fast.Put("flags/a.yaml", ghostFlag(3, "ghost"))
		harness.poll(t)
		harness.awaitGeneration(t, gen+1)
		assert.Equal(t, 1, strings.Count(logs.String(), unresolvedMsg), "the same names")

		// other names are told
		fast.Put("flags/a.yaml", ghostFlag(4, "ghost", "phantom"))
		harness.poll(t)
		harness.awaitGeneration(t, gen+2)
		assert.Equal(t, 2, strings.Count(logs.String(), unresolvedMsg), "the names changed")
		assert.Contains(t, logs.String(), "one/phantom")
	})
}

// The first pull of the source that answers last ends with no change of the content: the content of the other source
// was applied while the read was open, and no round follows the end of the read. The names that nothing defines and the
// unknown fields are still told, once, when the read is complete; a round that follows tells nothing twice.
func TestLogs_TheEndOfTheFirstPullTellsWhatTheLastRoundHeld(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		// the slow source has nothing: its first look ends and the content does not change
		bogus := append(ghostFlag(1, "ghost"), []byte("  bogusField: 1\n")...)
		run := hungPair(t, bogus, false)
		harness, fast, logs, release := run.rig, run.fast, run.logs, run.release

		assert.Zero(t, strings.Count(logs.String(), unresolvedMsg), "nothing is told against a partial read")
		assert.Zero(t, strings.Count(logs.String(), unknownMsg), "nothing is told against a partial read")

		release()
		harness.settle(t)
		assert.Equal(t, 1, strings.Count(logs.String(), unresolvedMsg), "the names, at the end of the first pull")
		assert.Equal(t, 1, strings.Count(logs.String(), unknownMsg), "the unknown fields, at the end of the first pull")

		// the first pull is complete, and the applied generation is the one that holds the content of the fast source
		gen := generation(harness)

		// a round with the same content is not told again
		fast.Put("sets/one.yaml", []byte("name: one\napiKeys: [key-one, key-more]\nflags:\n  - {key: flags/a.yaml}\n"))
		harness.poll(t)
		harness.awaitGeneration(t, gen+1)

		assert.Equal(t, 1, strings.Count(logs.String(), unresolvedMsg), "the names, after a round")
		assert.Equal(t, 1, strings.Count(logs.String(), unknownMsg), "the unknown fields, after a round")
	})
}

// filesLogged starts a relay on the flag set files of dir, inside the bubble, with its log in the buffer.
func filesLogged(t *testing.T, dir string) (*rig, *syncBuffer) {
	t.Helper()

	opts := secretOptions(map[string]string{})
	deps, harness := newBubbleDeps(t, opts)
	logs := &syncBuffer{}
	deps.Logger = slog.New(slog.NewJSONHandler(logs, nil))

	harness.start(t, parse(t, fileDocQuiet(dir, ""), opts), deps)
	harness.settle(t)

	return harness, logs
}

// A flag set is told as ready when the runtime serves it: a request that follows the record finds it. A flag set that
// goes away and comes back is told again, and the log does not hold the names of flag sets that are gone.
func TestLogs_ReadyFollowsTheRuntimeAndForgetsRemovedFlagSets(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		put := filePut(t, dir)
		put("flags/a.yaml", flagsYAML(1))
		put("flagsets/one.yaml", []byte(setFileOne))
		put("flagsets/two.yaml", []byte(setTwo))
		put("flags/b.yaml", flagsYAML(2))

		harness, logs := filesLogged(t, dir)

		assert.Equal(t, 2, strings.Count(logs.String(), readyMsg))
		harness.wantServes(t, "key-one", flagruntime.RouteFlagSet, 1)
		harness.wantServes(t, "key-two", flagruntime.RouteFlagSet, 2)

		gen := generation(harness)

		require.NoError(t, os.Remove(filepath.Join(dir, "flagsets", "two.yaml")))
		harness.poll(t)
		harness.awaitGeneration(t, gen+1)

		harness.wantServes(t, "key-two", flagruntime.RouteUnknown, nil)
		assert.Equal(t, 2, strings.Count(logs.String(), readyMsg), "a removal tells nothing")

		put("flagsets/two.yaml", []byte(setTwo))
		harness.poll(t)
		harness.awaitGeneration(t, gen+2)

		assert.Equal(t, 3, strings.Count(logs.String(), readyMsg), "the flag set that came back is told again")
		harness.wantServes(t, "key-two", flagruntime.RouteFlagSet, 2)
	})
}

// Up to 20 flag sets that become ready in one round are told one by one; more are told as one record with the count.
// A flag set that joins later is told by its name.
func TestLogs_ManyReadyFlagSetsAreToldAsOneCount(t *testing.T) {
	t.Parallel()

	type row struct {
		sets      int
		wantNamed int
		wantCount int
	}

	rows(t, map[string]row{
		"five sets are told one by one":          {sets: 5, wantNamed: 5},
		"twenty sets are told one by one":        {sets: 20, wantNamed: 20},
		"twenty five sets are told as one count": {sets: 25, wantCount: 25},
	}, func(t *testing.T, tt row) {
		t.Helper()

		dir := t.TempDir()
		put := filePut(t, dir)
		put("flags/a.yaml", flagsYAML(1))

		for i := range tt.sets {
			put(fmt.Sprintf("flagsets/s%02d.yaml", i), readySet(i))
		}

		harness, logs := filesLogged(t, dir)

		assert.Equal(t, tt.wantNamed, strings.Count(logs.String(), readyMsg), "records by name")
		assert.Equal(t, min(tt.wantCount, 1), strings.Count(logs.String(), readyManyMsg), "count records")

		if tt.wantCount > 0 {
			assert.Contains(t, logs.String(), fmt.Sprintf(`"flagSets":%d`, tt.wantCount))

			// a flag set that joins later is told by its name, and the count line is not repeated
			gen := generation(harness)

			put("flagsets/late.yaml", readySet(99))
			harness.poll(t)
			harness.awaitGeneration(t, gen+1)

			assert.Equal(t, 1, strings.Count(logs.String(), readyMsg), "the late flag set is told by name")
			assert.Equal(t, 1, strings.Count(logs.String(), readyManyMsg), "the count record stays one")
		}
	})
}

func readySet(n int) []byte {
	return fmt.Appendf(nil, "name: set%02d\napiKeys: [key-%02d]\nflags:\n  - {key: flags/a.yaml}\n", n, n)
}
