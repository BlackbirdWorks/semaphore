package corehttp_test

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
)

// evalCtxBenchFlagsYAML has a flag for each way that a request context is read: no query, one rule, ten rules of which
// the last matches, a context of fifty attributes, a segment, a percentage, and a JSONLogic rule.
const evalCtxBenchFlagsYAML = `
static:
  variations: {hit: hit, miss: miss}
  defaultRule: {name: default, variation: hit}
one-rule:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: vip, query: 'tier eq "vip"', variation: hit}
  defaultRule: {name: default, variation: miss}
ten-rules:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: r1, query: 'tier eq "t1"', variation: hit}
    - {name: r2, query: 'tier eq "t2"', variation: hit}
    - {name: r3, query: 'tier eq "t3"', variation: hit}
    - {name: r4, query: 'tier eq "t4"', variation: hit}
    - {name: r5, query: 'tier eq "t5"', variation: hit}
    - {name: r6, query: 'tier eq "t6"', variation: hit}
    - {name: r7, query: 'tier eq "t7"', variation: hit}
    - {name: r8, query: 'tier eq "t8"', variation: hit}
    - {name: r9, query: 'tier eq "t9"', variation: hit}
    - {name: r10, query: 'tier eq "vip"', variation: hit}
  defaultRule: {name: default, variation: miss}
fifty-attributes:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: vip, query: 'tier eq "vip"', variation: hit}
  defaultRule: {name: default, variation: miss}
segment:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: beta, query: 'targetingKey in segment("beta")', variation: hit}
  defaultRule: {name: default, variation: miss}
percentage:
  variations: {hit: hit, miss: miss}
  defaultRule: {name: default, percentage: {hit: 50, miss: 50}}
jsonlogic:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: vip, query: '{"==": [{"var": "tier"}, "vip"]}', variation: hit}
  defaultRule: {name: default, variation: miss}
`

// evalCtxBenchAttributes are the attributes of the context of the requests.
const evalCtxBenchAttributes = `"tier":"vip","n":5,"team":"eu"`

// evalCtxBenchFifty is the attributes of the context of the requests and fifty more of strings and numbers.
func evalCtxBenchFifty() string {
	var out strings.Builder

	out.WriteString(evalCtxBenchAttributes)

	for i := 1; i < 50; i++ {
		if i%2 == 1 {
			fmt.Fprintf(&out, `,"a%d":%d`, i, i)
		} else {
			fmt.Fprintf(&out, `,"a%d":"v%d"`, i, i)
		}
	}

	return out.String()
}

// BenchmarkEvaluationContext measures a whole single evaluation of a flag through the handlers, OFREP and legacy,
// by the way that the flag reads the context of the request: it guards the copies of the request context.
func BenchmarkEvaluationContext(b *testing.B) {
	rig := newParityRig(b, evalCtxBenchFlagsYAML, "")
	ends := newEndpoints(corehttp.NewAdapter(rig.source))

	flags := []string{"static", "one-rule", "ten-rules", "fifty-attributes", "segment", "percentage", "jsonlogic"}

	for _, flag := range flags {
		attributes := evalCtxBenchAttributes
		if flag == "fifty-attributes" {
			attributes = evalCtxBenchFifty()
		}

		b.Run("ofrep/"+flag, func(b *testing.B) {
			lean := newLeanRequest(b, http.MethodPost, pathOFREPOne+flag,
				`{"context":{"targetingKey":"user-1",`+attributes+`}}`, "")
			lean.req.SetPathValue("flagKey", flag)

			b.ReportAllocs()

			for b.Loop() {
				status, err := lean.call(ends.one.Evaluate)
				if err != nil || status != http.StatusOK {
					require.NoError(b, err)
					require.Equal(b, http.StatusOK, status)
				}
			}
		})

		b.Run("v1/"+flag, func(b *testing.B) {
			lean := newLeanRequest(b, http.MethodPost, fmt.Sprintf(pathEval, flag),
				`{"evaluationContext":{"key":"user-1","custom":{`+attributes+`}},"defaultValue":"miss"}`, "")
			lean.req.SetPathValue("flagKey", flag)

			b.ReportAllocs()

			for b.Loop() {
				status, err := lean.call(ends.eval.Handler)
				if err != nil || status != http.StatusOK {
					require.NoError(b, err)
					require.Equal(b, http.StatusOK, status)
				}
			}
		})
	}
}

// flushAfter is how many events the manager of BenchmarkEvaluationEvent keeps before it discards them, as a flush.
const flushAfter = 1000

// memoryManager is the manager of an exporter that collects the events in memory and discards them on a flush.
type memoryManager struct {
	exporter.NoDrops

	kept []events.Event
	mu   sync.Mutex
}

func (m *memoryManager) AddEvent(event events.Event) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.kept = append(m.kept, event)
	if len(m.kept) >= flushAfter {
		clear(m.kept)
		m.kept = m.kept[:0]
	}
}

func (m *memoryManager) QueueEvents(batch []events.Event) { exporter.AddEach(m, batch) }
func (*memoryManager) Start()                             {}
func (*memoryManager) Stop(context.Context) error         { return nil }

// BenchmarkEvaluationEvent measures what the event that an evaluation hands to the exporters costs on the OFREP
// single route: the same request with no exporter configured (the event is built and the dispatcher turns it down
// at once) and with one exporter that collects in memory. It only reports; there is no assertion on the numbers.
func BenchmarkEvaluationEvent(b *testing.B) {
	for _, configured := range []bool{false, true} {
		opts := &v2Options{flags: evalCtxBenchFlagsYAML, noExporters: !configured}
		manager := func(string, exporter.Config, *slog.Logger) events.EventManager { return &memoryManager{} }

		rig := buildV2(b, opts, manager)
		ends := newEndpoints(corehttp.NewAdapter(rig.source))

		for _, flag := range []string{"static", "one-rule"} {
			b.Run(fmt.Sprintf("exporters=%d/%s", btoi(configured), flag), func(b *testing.B) {
				lean := newLeanRequest(b, http.MethodPost, pathOFREPOne+flag,
					`{"context":{"targetingKey":"user-1",`+evalCtxBenchAttributes+`}}`, "")
				lean.req.SetPathValue("flagKey", flag)

				b.ReportAllocs()

				before := rig.core.Status().Events.Queue.Accepted

				for b.Loop() {
					status, err := lean.call(ends.one.Evaluate)
					if err != nil || status != http.StatusOK {
						require.NoError(b, err)
						require.Equal(b, http.StatusOK, status)
					}
				}

				// the share of the evaluations that the queue of the dispatcher took (a full queue drops)
				taken := rig.core.Status().Events.Queue.Accepted - before
				b.ReportMetric(float64(taken)/float64(b.N), "queued/op")
			})
		}
	}
}

// btoi is the number of exporters that a row configures.
func btoi(configured bool) int {
	if configured {
		return 1
	}

	return 0
}
