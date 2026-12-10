package relaycore_test

import (
	"fmt"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/testhelpers/httpfake"
)

const unresolvedMsg = "no segments object of their flag set defines"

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

// Segment names that no segments object defines are told once the first pull is complete, not while another source
// has not answered yet (its segments object may be the one that defines them), and again only when the names change.
func TestUnresolvedSegments_AreToldOnceAfterTheFirstPull(t *testing.T) {
	t.Parallel()

	fast, slow := httpfake.New(httpfake.ETag), httpfake.New(httpfake.ETag)
	fastSrv, slowSrv := httptest.NewServer(fast), httptest.NewServer(slow)
	t.Cleanup(fastSrv.Close)
	t.Cleanup(slowSrv.Close)

	fast.Put("flags/a.yaml", ghostFlag(1, "ghost"))
	fast.Put("sets/one.yaml", []byte(setFileOne))
	slow.Put("flags/b.yaml", flagsYAML(2))
	slow.Put("sets/two.yaml", []byte(setTwo))

	release := slow.Hang()
	t.Cleanup(release)

	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{httpTokenEnv: httpToken(), hookEnv: hookURL})
	deps, harness := newDeps(t, opts)

	var logs syncBuffer

	deps.Logger = slog.New(slog.NewJSONHandler(&logs, nil))

	doc := "version: 2\nstartTimeout: 1m\nconnections:\n  fast:\n" + httpConn(fastSrv.URL, "") + "  slow:\n" +
		httpConn(
			slowSrv.URL,
			"",
		) + flagTail(httpSources("fast", "sets/one.yaml")+httpSources("slow", "sets/two.yaml"), "")

	harness.start(t, parse(t, doc, opts), deps)

	// the fast source is served while the other has not answered: the flag uses a name that nobody defines yet
	timeout := time.After(hungBound)

	for served := false; !served; {
		select {
		case <-harness.rounds:
			_, route := harness.value("key-one")
			served = route == flagruntime.RouteFlagSet
		case <-timeout:
			require.FailNow(t, "the fast flag set was not served")
		}
	}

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
}

const (
	unknownMsg = "unknown fields in flag files and segments files"
	readyMsg   = "flag data: a flag set is ready"
)

// waitForRecords waits until the log holds at least the count of the text, within the bound.
func waitForRecords(t *testing.T, logs *syncBuffer, text string, count int) {
	t.Helper()

	require.Eventually(t, func() bool { return strings.Count(logs.String(), text) >= count }, waitBound,
		time.Millisecond, "the log did not get %d records of %q", count, text)
}

// The first pull of the source that answers last ends with no change of the content: the content of the other source
// was applied while the read was open, and no round follows the end of the read. The names that nothing defines and the
// unknown fields are still told, once, when the read is complete; a round that follows tells nothing twice.
func TestLogs_TheEndOfTheFirstPullTellsWhatTheLastRoundHeld(t *testing.T) {
	t.Parallel()

	fast, slow := httpfake.New(httpfake.ETag), httpfake.New(httpfake.ETag)
	fastSrv, slowSrv := httptest.NewServer(fast), httptest.NewServer(slow)
	t.Cleanup(fastSrv.Close)
	t.Cleanup(slowSrv.Close)

	flag := append(ghostFlag(1, "ghost"), []byte("  bogusField: 1\n")...)
	fast.Put("flags/a.yaml", flag)
	fast.Put("sets/one.yaml", []byte(setFileOne))
	// the slow source has nothing: its first look ends and the content does not change

	release := slow.Hang()
	t.Cleanup(release)

	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{httpTokenEnv: httpToken(), hookEnv: hookURL})
	deps, harness := newDeps(t, opts)

	var logs syncBuffer

	deps.Logger = slog.New(slog.NewJSONHandler(&logs, nil))

	doc := "version: 2\nstartTimeout: 1m\nconnections:\n  fast:\n" + httpConn(fastSrv.URL, "") + "  slow:\n" +
		httpConn(
			slowSrv.URL,
			"",
		) + flagTail(httpSources("fast", "sets/one.yaml")+httpSources("slow", "sets/two.yaml"), "")

	harness.start(t, parse(t, doc, opts), deps)

	timeout := time.After(hungBound)

	for served := false; !served; {
		select {
		case <-harness.rounds:
			_, route := harness.value("key-one")
			served = route == flagruntime.RouteFlagSet
		case <-timeout:
			require.FailNow(t, "the fast flag set was not served")
		}
	}

	assert.Zero(t, strings.Count(logs.String(), unresolvedMsg), "nothing is told against a partial read")
	assert.Zero(t, strings.Count(logs.String(), unknownMsg), "nothing is told against a partial read")

	release()
	waitForRecords(t, &logs, unresolvedMsg, 1)
	waitForRecords(t, &logs, unknownMsg, 1)

	// the first pull is complete, and the applied generation is the one that holds the content of the fast source
	gen := generation(harness)

	// a round with the same content is not told again
	fast.Put("sets/one.yaml", []byte("name: one\napiKeys: [key-one, key-more]\nflags:\n  - {key: flags/a.yaml}\n"))
	harness.poll(t)
	harness.awaitGeneration(t, gen+1)

	assert.Equal(t, 1, strings.Count(logs.String(), unresolvedMsg), "the names, after a round")
	assert.Equal(t, 1, strings.Count(logs.String(), unknownMsg), "the unknown fields, after a round")
}

// A flag set is told as ready when the runtime serves it: a request that follows the record finds it. A flag set that
// goes away and comes back is told again, and the log does not hold the names of flag sets that are gone.
func TestLogs_ReadyFollowsTheRuntimeAndForgetsRemovedFlagSets(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	put := filePut(t, dir)
	put("flags/a.yaml", flagsYAML(1))
	put("flagsets/one.yaml", []byte(setFileOne))
	put("flagsets/two.yaml", []byte(setTwo))
	put("flags/b.yaml", flagsYAML(2))

	opts := secretOptions(map[string]string{})
	deps, harness := newDeps(t, opts)

	var logs syncBuffer

	deps.Logger = slog.New(slog.NewJSONHandler(&logs, nil))

	doc := "version: 2\nconnections:\n  src: {type: file, path: " + dir + "}\n" +
		"flagSets:\n  jitter: 0\n  sources:\n    - {connection: src, prefix: flagsets/}\n"

	harness.start(t, parse(t, doc, opts), deps)
	harness.settle(t)

	waitForRecords(t, &logs, readyMsg, 2)

	_, route := harness.value("key-one")
	assert.Equal(t, flagruntime.RouteFlagSet, route, "the flag set serves when its record is there")

	_, route = harness.value("key-two")
	assert.Equal(t, flagruntime.RouteFlagSet, route, "the flag set serves when its record is there")

	gen := generation(harness)

	require.NoError(t, os.Remove(filepath.Join(dir, "flagsets", "two.yaml")))
	harness.poll(t)
	harness.awaitGeneration(t, gen+1)

	_, route = harness.value("key-two")
	assert.Equal(t, flagruntime.RouteUnknown, route, "the flag set is gone")
	assert.Equal(t, 2, strings.Count(logs.String(), readyMsg), "a removal tells nothing")

	put("flagsets/two.yaml", []byte(setTwo))
	harness.poll(t)
	harness.awaitGeneration(t, gen+2)
	waitForRecords(t, &logs, readyMsg, 3)

	_, route = harness.value("key-two")
	assert.Equal(t, flagruntime.RouteFlagSet, route, "the flag set serves when its second record is there")
}

const readyManyMsg = "flag data: flag sets are ready"

// Up to 20 flag sets that become ready in one round are told one by one; more are told as one record with the count.
// A flag set that joins later is told by its name.
func TestLogs_ManyReadyFlagSetsAreToldAsOneCount(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		sets      int
		wantNamed int
		wantCount int
	}{
		{name: "five sets are told one by one", sets: 5, wantNamed: 5, wantCount: 0},
		{name: "twenty sets are told one by one", sets: 20, wantNamed: 20, wantCount: 0},
		{name: "twenty five sets are told as one count", sets: 25, wantNamed: 0, wantCount: 25},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			put := filePut(t, dir)
			put("flags/a.yaml", flagsYAML(1))

			for i := range tcase.sets {
				put(fmt.Sprintf("flagsets/s%02d.yaml", i), readySet(i))
			}

			opts := secretOptions(map[string]string{})
			deps, harness := newDeps(t, opts)

			var logs syncBuffer

			deps.Logger = slog.New(slog.NewJSONHandler(&logs, nil))

			doc := "version: 2\nconnections:\n  src: {type: file, path: " + dir + "}\n" +
				"flagSets:\n  jitter: 0\n  sources:\n    - {connection: src, prefix: flagsets/}\n"

			harness.start(t, parse(t, doc, opts), deps)
			harness.settle(t)

			if tcase.wantCount > 0 {
				waitForRecords(t, &logs, readyManyMsg, 1)
			} else {
				waitForRecords(t, &logs, readyMsg, tcase.wantNamed)
			}

			assert.Equal(t, tcase.wantNamed, strings.Count(logs.String(), readyMsg), "records by name")
			assert.Equal(t, min(tcase.wantCount, 1), strings.Count(logs.String(), readyManyMsg), "count records")

			if tcase.wantCount > 0 {
				assert.Contains(t, logs.String(), fmt.Sprintf(`"flagSets":%d`, tcase.wantCount))

				// a flag set that joins later is told by its name, and the count line is not repeated
				gen := generation(harness)

				put("flagsets/late.yaml", readySet(99))
				harness.poll(t)
				harness.awaitGeneration(t, gen+1)
				waitForRecords(t, &logs, readyMsg, 1)

				assert.Equal(t, 1, strings.Count(logs.String(), readyMsg), "the late flag set is told by name")
				assert.Equal(t, 1, strings.Count(logs.String(), readyManyMsg), "the count record stays one")
			}
		})
	}
}

func readySet(n int) []byte {
	return fmt.Appendf(nil, "name: set%02d\napiKeys: [key-%02d]\nflags:\n  - {key: flags/a.yaml}\n", n, n)
}
