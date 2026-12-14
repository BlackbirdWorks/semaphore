package relaycore_test

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	prom "github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
)

const (
	rereadsSeries   = "semaphore_flagsource_rereads_total"
	exhaustedSeries = "semaphore_flagsource_rereads_exhausted_total"

	// the flag set file as the writer first leaves it, and as it lands while the relay reads it.
	rereadSetOld = "name: one\napiKeys: [key-one]\nflags:\n  - {key: flags/a.yaml}\n"
	rereadSetNew = "name: one\napiKeys: [key-one]\nflags:\n  - {key: flags/b.yaml}\n"
)

// scrape is the text of the metrics endpoint of the relay, as the ops port serves it.
func scrape(t *testing.T, registry *prom.Registry) string {
	t.Helper()

	rec := httptest.NewRecorder()
	promhttp.HandlerFor(registry, promhttp.HandlerOpts{}).ServeHTTP(
		rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", http.NoBody))
	require.Equal(t, http.StatusOK, rec.Code)

	return rec.Body.String()
}

// series is the value of a series without labels in the text of a scrape; the second result says that it is there.
func series(t *testing.T, text, name string) (float64, bool) {
	t.Helper()

	for line := range strings.SplitSeq(text, "\n") {
		if value, found := strings.CutPrefix(line, name+" "); found {
			count, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
			require.NoError(t, err)

			return count, true
		}
	}

	return 0, false
}

// changingStub is a Valkey stub whose flag set file changes under the read while it is armed: each attempt of the read
// starts with an empty value, and a writer lands the new file before the check of the empty answer, for the first
// `changes` attempts; the attempt after those sees the new file whole.
type changingStub struct {
	stub    *dialtest.Stub
	armed   atomic.Bool
	exists  atomic.Int32
	changes int32
}

func newChangingStub(t *testing.T, changes int32) *changingStub {
	t.Helper()

	changing := &changingStub{stub: dialtest.StartStub(t, nil, nil), changes: changes}
	changing.stub.Put("flags/a.yaml", string(flagsYAML(1)))
	changing.stub.Put("flags/b.yaml", string(flagsYAML(2)))
	changing.stub.Put("flagsets/one.yaml", rereadSetOld)

	changing.stub.Before("STRLEN", func() {
		if !changing.armed.Load() {
			return
		}

		if changing.exists.Load() < changing.changes {
			changing.stub.Put("flagsets/one.yaml", "")
		} else {
			changing.stub.Put("flagsets/one.yaml", rereadSetNew)
		}
	})
	changing.stub.Before("EXISTS", func() {
		if changing.armed.Load() && changing.exists.Add(1) <= changing.changes {
			changing.stub.Put("flagsets/one.yaml", rereadSetNew)
		}
	})

	return changing
}

func (changing *changingStub) conn(name string) string {
	return "  " + name + ":\n    type: valkey\n    addresses: [\"" + changing.stub.Address() + "\"]\n" +
		"    maxRequestsPerSecond: 1000\n"
}

// The counters of the re-reads on the metrics endpoint of a core that reads from Valkey: both series are exported at 0
// from the start, a flag set file that changes under the read is counted once for each repeat (at most the attempts of
// the connection), a read that gives up is counted once and the old flags stay served, and the counts of two
// connections add up.
func TestCore_FlagSourceMetrics_Rereads(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		changes       []int32 // for each connection: the attempts of the read in which the file changes
		wantRereads   float64
		wantExhausted float64
		wantServed    int // the value of the flag that the key serves after the read
	}{
		{name: "no change under the read", changes: []int32{0}, wantServed: 2},
		{name: "changes once, then steady", changes: []int32{1}, wantRereads: 1, wantServed: 2},
		{name: "changes on every attempt but the last", changes: []int32{3}, wantRereads: 3, wantServed: 2},
		{name: "changes on every attempt", changes: []int32{4}, wantRereads: 3, wantExhausted: 1, wantServed: 1},
		{name: "changes for ever", changes: []int32{50}, wantRereads: 3, wantExhausted: 1, wantServed: 1},
		{
			name: "two connections, one gives up", changes: []int32{2, 50}, wantRereads: 5, wantExhausted: 1,
			wantServed: 2,
		},
		{
			name: "two connections, both give up", changes: []int32{50, 50}, wantRereads: 6, wantExhausted: 2,
			wantServed: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				stubs   []*changingStub
				conns   strings.Builder
				sources strings.Builder
			)

			for i, changes := range tt.changes {
				changing := newChangingStub(t, changes)
				name := "src" + strconv.Itoa(i)

				if i > 0 {
					// the second connection serves a flag set of its own: another key and file
					changing.stub.Put("flagsets/one.yaml", strings.ReplaceAll(rereadSetOld, "key-one", "key-two"))
				}

				stubs = append(stubs, changing)
				conns.WriteString(changing.conn(name))
				sources.WriteString("    - {connection: " + name + ", prefix: flagsets/}\n")
			}

			doc := "version: 2\nconnections:\n" + conns.String() + quietTail(sources.String(), "")
			opts := secretOptions(nil)
			deps, harness := newDeps(t, opts)
			registry := prom.NewRegistry()
			deps.Registerer = registry

			harness.start(t, parse(t, doc, opts), deps)
			harness.settle(t)
			// the connections are independent: the first generation may hold only one of the flag sets
			harness.awaitFirstPull(t)

			// both series are exported at 0 before any event
			text := scrape(t, registry)

			for _, name := range []string{rereadsSeries, exhaustedSeries} {
				got, found := series(t, text, name)
				assert.True(t, found, name)
				assert.Zero(t, got, name)
			}

			harness.wantServes(t, "key-one", flagruntime.RouteFlagSet, 1)

			// the writers change the flag set files, and land them while the relay reads
			for _, changing := range stubs {
				changing.stub.Put("flagsets/one.yaml", rereadSetNew)
				changing.armed.Store(true)
			}

			harness.poll(t)

			text = scrape(t, registry)
			gotRereads, found := series(t, text, rereadsSeries)
			assert.True(t, found)
			assert.InDelta(t, tt.wantRereads, gotRereads, 0)

			gotExhausted, found := series(t, text, exhaustedSeries)
			assert.True(t, found)
			assert.InDelta(t, tt.wantExhausted, gotExhausted, 0)

			// the old flags stay served when the read gave up
			// (the lanes apply their flag sets one after the other, so the value is awaited)
			require.Eventually(t, func() bool {
				got, route := harness.value("key-one")

				return route == flagruntime.RouteFlagSet && got == tt.wantServed
			}, waitBound, time.Millisecond)
		})
	}
}
