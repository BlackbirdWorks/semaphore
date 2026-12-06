package relaycore_test

import (
	"fmt"
	"log/slog"
	"net/http/httptest"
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
	opts := secretOptions(map[string]string{httpTokenEnv: httpToken, hookEnv: hookURL})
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
