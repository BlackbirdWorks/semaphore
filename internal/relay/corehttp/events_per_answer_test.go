package corehttp_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

)

// eventsPerAnswerFlags is a flag for each kind of answer that the metadata of an answer tells apart: a static one
// (cacheable), one with a rule, a percentage, a segment, a JSONLogic rule, and a flag with metadata of its own.
const eventsPerAnswerFlags = `
static:
  variations: {hit: hit, miss: miss}
  defaultRule: {name: default, variation: hit}
one-rule:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: vip, query: 'tier eq "vip"', variation: hit}
  defaultRule: {name: default, variation: miss}
percentage:
  variations: {hit: hit, miss: miss}
  defaultRule: {name: default, percentage: {hit: 50, miss: 50}}
segment:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: beta, query: 'targetingKey in segment("beta")', variation: hit}
  defaultRule: {name: default, variation: miss}
jsonlogic:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: vip, query: '{"==": [{"var": "tier"}, "vip"]}', variation: hit}
  defaultRule: {name: default, variation: miss}
own-meta:
  variations: {hit: hit, miss: miss}
  metadata: {team: payments, nested: {a: 1}}
  defaultRule: {name: default, variation: hit}
`

// eventsPerAnswerRequests is how many requests of each kind the test sends.
const eventsPerAnswerRequests = 40

// The exporters get exactly one feature event for each answer of an evaluation, whatever the route (OFREP single, OFREP
// bulk, the legacy evaluation) and whatever the kind of answer, and the event is the same for every answer of a flag
// and a context: its key, variation, value, reason and metadata. The expected events are what main gives (the test
// passes on main as well). The queues of the exporters are far bigger than the number of events, so none is dropped,
// and the count is exact: nothing is waited for by time, the shutdown returns when the exporters hold everything.
func TestEventsPerAnswer_OneEventEachSameAsMain(t *testing.T) {
	t.Parallel()

	rig := newParityRig(t, eventsPerAnswerFlags, "")
	collector := startParityEvents(rig)

	flagNames := []string{"static", "one-rule", "percentage", "segment", "jsonlogic", "own-meta"}
	ofrepBody := `{"context":{"targetingKey":"vip","tier":"vip","n":5,"team":"eu"}}`
	v1Body := `{"evaluationContext":{"key":"vip","custom":{"tier":"vip","n":5,"team":"eu"}},"defaultValue":"miss"}`

	send := func(target, body string) {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, target, strings.NewReader(body))
		req.Header.Set(contentType, "application/json")
		req.Header.Set(xAPIKey, tenantKey)

		rec := httptest.NewRecorder()
		rig.handler.ServeHTTP(rec, req)
		require.Equal(t, http.StatusOK, rec.Code, target+" "+rec.Body.String())
	}

	for range eventsPerAnswerRequests {
		send(pathOFREPBulk, ofrepBody)

		for _, flag := range flagNames {
			send(pathOFREPOne+flag, ofrepBody)
			send(fmt.Sprintf(pathEval, flag), v1Body)
		}
	}

	// each single request and each legacy request gives one event; the bulk route gives none, on main as well: it
	// reads the states of the flags and exports no feature event
	wantEach := eventsPerAnswerRequests * 2

	require.Equal(t, uint64(0), droppedEvents(rig), "the queues are big enough for no drop")

	got := collector.finish(t, rig)
	require.Len(t, got, wantEach*len(flagNames), "one event for each answer")

	counts := map[string]int{}
	for _, text := range got {
		counts[text]++
	}

	// each distinct event is the one of one flag, with the count of the answers of that flag
	require.Len(t, counts, len(flagNames), "every answer of a flag gives the same event")

	for _, flag := range flagNames {
		want, ok := eventsPerAnswerWant()[flag]
		require.True(t, ok, flag)

		assert.Equal(t, wantEach, counts[want], flag)
	}
}

// droppedEvents is the number of events that the relay counted as dropped.
func droppedEvents(rig *v2) uint64 {
	return droppedTotal(rig.core.Status().Events)
}


// eventsPerAnswerWant is the event of each flag, as the exporters get it for the context of the test, with no creation
// date.
func eventsPerAnswerWant() map[string]string {
	event := func(key, variation string) string {
		return fmt.Sprintf(`{"kind":"feature","contextKind":"user","userKey":"vip","creationDate":0,"key":%q,`+
			`"variation":%q,"value":%q,"default":false,"version":"","source":"SERVER"}`, key, variation, variation)
	}

	return map[string]string{
		"static":     event("static", "hit"),
		"one-rule":   event("one-rule", "hit"),
		"percentage": event("percentage", "miss"),
		"segment":    event("segment", "hit"),
		"jsonlogic":  event("jsonlogic", "hit"),
		"own-meta":   event("own-meta", "hit"),
	}
}
