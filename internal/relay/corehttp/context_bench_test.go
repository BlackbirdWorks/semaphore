package corehttp_test

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/flagspec"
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

// maxEventInMemory is how many events the in-memory exporter of the benchmarks keeps before it flushes them in bulk:
// the default of the exporters of GO Feature Flag.
const maxEventInMemory = 100000

// deliveryDeadline bounds the wait of a benchmark for the events of its loop; a benchmark that is not delivered
// by then has lost events, and fails.
const deliveryDeadline = 30 * time.Second

// memoryManager is the manager of an exporter that collects the events in memory and flushes them in bulk when
// maxEventInMemory are kept. It counts the events it was given and the flushes.
type memoryManager struct {
	exporter.NoDrops

	kept     []events.Event
	received atomic.Int64
	flushes  atomic.Int64
	mu       sync.Mutex
}

// eventRig is a rig whose exporter, when one is configured, is a memoryManager.
type eventRig struct {
	rig     *v2
	ends    *endpoints
	manager atomic.Pointer[memoryManager]
}

// eventCheck is the state of an eventRig when a loop starts.
type eventCheck struct {
	rig       *eventRig
	accepted  uint64
	queueFull uint64
	received  int64
	dropped   uint64
}

// evalCtxBenchMetadataFlags are two flags with metadata of their own: meta-5 has five keys and one named rule, so its
// answers share the maps that are built at reload; meta-50 has fifty keys and twenty named rules (the last matches),
// which is over the bound of the shared maps (flagdef.maxSharedOutcomeEntries), so its answer builds its map as before.
func evalCtxBenchMetadataFlags() string {
	var out strings.Builder

	keys := func(n int) string {
		var pairs strings.Builder

		for i := range n {
			if i > 0 {
				_, _ = pairs.WriteString(", ")
			}

			fmt.Fprintf(&pairs, "k%d: value-%d", i, i)
		}

		return pairs.String()
	}

	fmt.Fprintf(&out, `
meta-5:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: vip, query: 'tier eq "vip"', variation: hit}
  defaultRule: {name: default, variation: miss}
  metadata: {%s}
meta-50:
  variations: {hit: hit, miss: miss}
  targeting:
`, keys(5))

	for i := 1; i < 20; i++ {
		fmt.Fprintf(&out, "    - {name: r%d, query: 'tier eq \"t%d\"', variation: hit}\n", i, i)
	}

	fmt.Fprintf(&out, `    - {name: r20, query: 'tier eq "vip"', variation: hit}
  defaultRule: {name: default, variation: miss}
  metadata: {%s}
`, keys(50))

	return out.String()
}

// evalCtxBenchFifty is the attributes of the context of the requests and fifty more of strings and numbers.
func evalCtxBenchFifty() string {
	var out strings.Builder

	_, _ = out.WriteString(evalCtxBenchAttributes)

	for i := 1; i < 50; i++ {
		if i%2 == 1 {
			fmt.Fprintf(&out, `,"a%d":%d`, i, i)
		} else {
			fmt.Fprintf(&out, `,"a%d":"v%d"`, i, i)
		}
	}

	return out.String()
}

func (m *memoryManager) AddEvent(event events.Event) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.kept = append(m.kept, event)
	m.received.Add(1)

	if len(m.kept) >= maxEventInMemory {
		clear(m.kept)
		m.kept = m.kept[:0]
		m.flushes.Add(1)
	}
}

func (m *memoryManager) QueueEvents(batch []events.Event) { exporter.AddEach(m, batch) }

func (*memoryManager) Start() {}

func (*memoryManager) Stop(context.Context) error { return nil }

// newEventRig builds a rig with one exporter that collects in memory, or with none.
func newEventRig(b *testing.B, configured bool) *eventRig {
	b.Helper()

	out := &eventRig{}

	newManager := func(string, exporter.Config, *slog.Logger) events.EventManager {
		manager := &memoryManager{}
		out.manager.Store(manager)

		return manager
	}

	flags := evalCtxBenchFlagsYAML + evalCtxBenchMetadataFlags()
	out.rig = buildV2(b, &v2Options{flags: flags, noExporters: !configured}, newManager)
	out.rig.segments = map[string][]byte{paritySegments: []byte(parityBetaSegments)}
	out.rig.sets = []flagspec.FlagSet{{
		Name: setName, Sources: []string{flagsObject}, SegmentSources: []string{paritySegments},
		APIKeys: []string{tenantKey},
	}}

	out.rig.publish(b)
	out.rig.poll(b)

	out.ends = newEndpoints(corehttp.NewAdapter(out.rig.source))

	return out
}

// droppedTotal is every event the relay counted as dropped: those of the event channel and those of the hand-off
// and the queue of each exporter.
func droppedTotal(status *events.Status) uint64 {
	total := status.Queue.Dropped.Total()

	for i := range status.Exporters {
		total += status.Exporters[i].Dropped.Total()
	}

	return total
}

// begin notes what the rig has taken so far.
func (r *eventRig) begin() eventCheck {
	status := r.rig.core.Status().Events
	check := eventCheck{
		rig: r, accepted: status.Queue.Accepted, queueFull: status.Queue.Dropped.QueueFull,
		dropped: droppedTotal(&status),
	}

	if manager := r.manager.Load(); manager != nil {
		check.received = manager.received.Load()
	}

	return check
}

// end checks the benchmark itself: with an exporter, every one of the b.N events of the loop is accounted for, as
// delivered to the exporter or as a counted drop (the queues are bounded and drop by design, and how many they drop
// depends on the speed of the loop, so a drop is reported, not a failure); without one, the exporter has none. It
// waits for the delivery, which is asynchronous, and reports the delivered and the dropped events per iteration.
func (c eventCheck) end(b *testing.B) {
	b.Helper()

	manager := c.rig.manager.Load()
	if manager == nil {
		b.ReportMetric(0, "delivered/op")

		return
	}

	//idioms:allow wallclock: measures real wall-clock elapsed duration
	deadline := time.Now().Add(deliveryDeadline)

	for {
		delivered := manager.received.Load() - c.received
		current := c.rig.rig.core.Status().Events
		dropped := droppedTotal(&current) - c.dropped

		if delivered+int64(dropped) >= int64(b.N) {
			break
		}

		//idioms:allow wallclock: measures real wall-clock elapsed duration
		if time.Now().After(deadline) {
			require.Failf(b, "the benchmark is not valid",
				"%d events are neither delivered (%d) nor counted as dropped (%d)",
				int64(b.N)-delivered-int64(dropped), delivered, dropped)
		}

		runtime.Gosched()
	}

	status := c.rig.rig.core.Status().Events
	delivered := manager.received.Load() - c.received
	dropped := droppedTotal(&status) - c.dropped

	require.Equal(b, int64(b.N), delivered+int64(dropped), "events that were delivered or counted as dropped")
	require.Equal(b, uint64(b.N), status.Queue.Accepted-c.accepted+status.Queue.Dropped.QueueFull-c.queueFull,
		"events that the dispatcher accepted or dropped")
	b.ReportMetric(float64(delivered)/float64(b.N), "delivered/op")
	b.ReportMetric(float64(dropped)/float64(b.N), "dropped/op")
}

// BenchmarkEvaluationContext measures a whole single evaluation of a flag through the handlers, OFREP and legacy,
// by the way that the flag reads the context of the request: it guards the copies of the request context. The
// handlers are called directly (no router, authentication or middleware), with one exporter that keeps the events in
// memory; each row checks that its events were all delivered.
func BenchmarkEvaluationContext(b *testing.B) {
	rig := newEventRig(b, true)
	ends := rig.ends

	flags := []string{
		"static", "one-rule", "ten-rules", "fifty-attributes", "segment", "percentage", "jsonlogic",
		"meta-5", "meta-50",
	}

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

			check := rig.begin()

			for b.Loop() {
				status, err := lean.call(ends.one.Evaluate)
				if err != nil || status != http.StatusOK {
					require.NoError(b, err)
					require.Equal(b, http.StatusOK, status)
				}
			}

			check.end(b)
		})

		b.Run("v1/"+flag, func(b *testing.B) {
			lean := newLeanRequest(b, http.MethodPost, fmt.Sprintf(pathEval, flag),
				`{"evaluationContext":{"key":"user-1","custom":{`+attributes+`}},"defaultValue":"miss"}`, "")
			lean.req.SetPathValue("flagKey", flag)

			b.ReportAllocs()

			check := rig.begin()

			for b.Loop() {
				status, err := lean.call(ends.eval.Handler)
				if err != nil || status != http.StatusOK {
					require.NoError(b, err)
					require.Equal(b, http.StatusOK, status)
				}
			}

			check.end(b)
		})
	}
}

// BenchmarkEvaluationEvent measures what the event that an evaluation hands to the exporters costs on the OFREP
// single route: the same request with no exporter configured (the event is built and the dispatcher turns it down
// at once) and with one exporter that collects in memory and flushes in bulk. With an exporter, each row checks that
// every event of the loop was delivered to the exporter or counted as dropped, and reports both, so the row is the
// cost of an event that is exported. The handler is called directly (no router, authentication or middleware). It
// reports; there is no assertion on the numbers.
func BenchmarkEvaluationEvent(b *testing.B) {
	for _, configured := range []bool{false, true} {
		rig := newEventRig(b, configured)

		for _, flag := range []string{"static", "one-rule"} {
			b.Run(fmt.Sprintf("exporters=%d/%s", btoi(configured), flag), func(b *testing.B) {
				lean := newLeanRequest(b, http.MethodPost, pathOFREPOne+flag,
					`{"context":{"targetingKey":"user-1",`+evalCtxBenchAttributes+`}}`, "")
				lean.req.SetPathValue("flagKey", flag)

				b.ReportAllocs()

				check := rig.begin()

				for b.Loop() {
					status, err := lean.call(rig.ends.one.Evaluate)
					if err != nil || status != http.StatusOK {
						require.NoError(b, err)
						require.Equal(b, http.StatusOK, status)
					}
				}

				check.end(b)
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
