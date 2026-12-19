package corehttp_test

import (
	"context"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const bulkTimeoutFlags = `
dyn-a:
  variations: {on: true, off: false}
  targeting:
    - {name: audience, query: 'targetingKey in segment("audience")', variation: on}
  defaultRule: {name: default, variation: off}
dyn-b:
  variations: {on: true, off: false}
  targeting:
    - {name: audience, query: 'targetingKey in segment("audience")', variation: on}
  defaultRule: {name: default, variation: off}
dyn-c:
  variations: {on: true, off: false}
  targeting:
    - {name: other, query: 'targetingKey in segment("other")', variation: on}
  defaultRule: {name: default, variation: off}
static-flag:
  variations: {on: true, off: false}
  defaultRule: {name: default, variation: on}
`

const storeErrorMeta = `"metadata":{"semaphore_segmentStatus":"STORE_ERROR"}`

// storeErrorDefaultMeta is the metadata of an answer that the default rule gave after a failed lookup.
const storeErrorDefaultMeta = `"metadata":{"semaphore_defaultRule":true,"semaphore_segmentStatus":"STORE_ERROR"}`

// One segment lookup that times out must not hold the whole bulk or all flags answer past one bound, and must not
// spoil the flags that do not use it: the endpoints answer 200, the flags whose rules asked the store answer by their
// default with the status STORE_ERROR, and the others answer as they always do. The lookups of all the flags go out
// together (one round trip of the connection holds both segments), so the wait is one bound, not one for each flag.
func TestE2E_TimedOutLookupInBulkAndAllFlags(t *testing.T) {
	t.Parallel()

	const bound = 300 * time.Millisecond

	tests := []struct {
		name     string
		path     string
		body     string
		wantBody string
		wantTag  bool
	}{
		{
			name: "bulk", path: pathOFREPBulk, body: plainBody, wantTag: true,
			wantBody: `{"flags":[` +
				`{"key":"dyn-a","value":false,"reason":"TARGETING_MATCH","variant":"off",` + storeErrorDefaultMeta + `},` +
				`{"key":"dyn-b","value":false,"reason":"TARGETING_MATCH","variant":"off",` + storeErrorDefaultMeta + `},` +
				`{"key":"dyn-c","value":false,"reason":"TARGETING_MATCH","variant":"off",` + storeErrorDefaultMeta + `},` +
				`{"key":"static-flag","value":true,"reason":"STATIC","variant":"on"}]}`,
		},
		{
			name: nameAllFlags, path: pathAllFlags, body: `{"evaluationContext":{"key":"alice"}}`,
			wantBody: `{"flags":{` +
				`"dyn-a":{"value":false,"timestamp":1749988800,"variationType":"off","trackEvents":true,` +
				`"errorCode":"","reason":"DEFAULT",` + storeErrorMeta + `},` +
				`"dyn-b":{"value":false,"timestamp":1749988800,"variationType":"off","trackEvents":true,` +
				`"errorCode":"","reason":"DEFAULT",` + storeErrorMeta + `},` +
				`"dyn-c":{"value":false,"timestamp":1749988800,"variationType":"off","trackEvents":true,` +
				`"errorCode":"","reason":"DEFAULT",` + storeErrorMeta + `},` +
				`"static-flag":{"value":true,"timestamp":1749988800,"variationType":"on","trackEvents":true,` +
				`"errorCode":"","reason":"STATIC"}},"valid":true}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newHungStore(t)
			doc := segHeaderYAML + "  - name: audience\n    connection: audiences\n    mode: lookup\n" +
				"  - name: other\n    connection: audiences\n    mode: lookup\n"

			logger, logs := slogutil.NewObserver(slog.LevelDebug)

			rig := newUsageRigWith(t, &v2Options{
				logger: logger,
				connections: "  audiences: {type: redis, addresses: [\"" + store.address + "\"], lookupTimeout: 300ms, " +
					"timeouts: {connect: 1m, read: 1m, write: 1m}}\n",
				cold:  true,
				flags: bulkTimeoutFlags,
			})
			rig.segments = map[string][]byte{segObjectName: []byte(doc)}
			rig.sets = []flagspec.FlagSet{{
				Name: setName, Sources: []string{flagsObject}, SegmentSources: []string{segObjectName},
				APIKeys: []string{tenantKey},
			}}

			rig.publish(t)
			rig.poll(t)

			// A failure of this test has no other witness: the order of the commands that the store read, of the
			// requests, and of the lines of the relay is what names the cause.
			t.Cleanup(func() {
				if !t.Failed() {
					return
				}

				// the context of the test has ended when its cleanups run
				info, code, err := tryInfo(context.WithoutCancel(t.Context()), rig.v2)

				t.Logf("held commands: %d\ninfo: code %d, error %v, segment stores %+v\n"+
					"store story:\n%s\nrelay log lines:\n%s",
					len(store.held), code, err, info, store.dump(), logs.Dump())
			})

			awaitConnected := func() {
				require.EventuallyWithT(t, func(collect *assert.CollectT) {
					info, code, err := tryInfo(t.Context(), rig.v2)
					if !assert.NoError(collect, err) || !assert.Equal(collect, http.StatusOK, code) ||
						!assert.NotNil(collect, info) {
						return
					}

					if assert.Len(collect, info.SegmentStores, 1) {
						assert.Equal(collect, "connected", info.SegmentStores[0].State)
					}
				}, waitBound, time.Millisecond)
			}

			awaitConnected()
			store.awaitProbe(t)

			started := time.Now()

			store.note("first request sent")

			code, header, body := do(t, http.MethodPost, rig.url+tt.path, tt.body, keyHeader(tenantKey))
			waited := time.Since(started)

			store.note("first request answered")

			require.Equal(t, http.StatusOK, code, string(body))
			assert.JSONEq(t, tt.wantBody, string(body))
			assert.GreaterOrEqual(t, waited, bound, "the answer waited for the lookup")
			// the server counts a command when its own goroutine has read it, which can be after the answer
			assert.Eventually(t, func() bool { return len(store.held) == 2 }, waitBound, time.Millisecond,
				"one command for each segment, sent together")

			if !tt.wantTag {
				return
			}

			// The tag is the tag of the bytes sent, and a flag that asks a store is evaluated again for every request
			// that names the tag: a client that holds the degraded answer gets 304 only while the answer is still the
			// same, and the first answer of a healthy store is a 200 with a new tag.
			tag := header.Get("ETag")
			require.NotEmpty(t, tag)

			// The timed-out lookups of the first request close their connections, and the relay dials a new one when
			// the next request needs it, inside the bound of the lookup. A slow machine can take longer than that to
			// dial: the request then cannot send its lookups, which is the answer of a store that is not reachable
			// (still 304 for the same degraded tag), not a defect. The signal that the lookups were sent again is
			// the store reading them, so ask again until it does: the dial of the failed attempt is ready by then.
			again := keyHeader(tenantKey)
			again.Set("If-None-Match", tag)

			repeatUntilSent(t, store, rig.url+tt.path, tt.body, again, tag, bound)

			assert.Len(t, store.held, 4, "one command for each segment, sent together")
		})
	}
}

// repeatUntilSent sends the repeat request until the store has read its lookups. The failed attempt starts the dial,
// so the second attempt should find it ready; a dial that takes more than two bounds (a dial under load took 740 ms
// against a bound of 300 ms) needs the third. Five attempts leave room for a slow runner, and a relay that needs more
// requests than that to reconnect is a defect.
func repeatUntilSent(
	t *testing.T, store *hungStore, url, body string, header http.Header, tag string, bound time.Duration,
) {
	t.Helper()

	const maxAttempts = 5

	for range maxAttempts {
		if repeatSentLookups(t, store, url, body, header, tag, bound) {
			return
		}
	}

	require.FailNow(t, "the lookups of a repeat request were not sent again", "attempts: %d", maxAttempts)
}

// repeatSentLookups sends the repeat request (a client that holds the degraded answer) and says whether the store read
// the lookups of two segments within the bound; the answer must be 304 with the same tag either way.
func repeatSentLookups(
	t *testing.T, store *hungStore, url, body string, header http.Header, tag string, bound time.Duration,
) bool {
	t.Helper()

	store.note("repeat request sent")

	code, answer, text := do(t, http.MethodPost, url, body, header)

	store.note("repeat request answered")

	assert.Equal(t, http.StatusNotModified, code, string(text))
	assert.Equal(t, tag, answer.Get("ETag"))

	// the server counts a command when its own goroutine has read it, which can be after the answer
	return assert.Eventually(t, func() bool { return len(store.held) >= 4 }, bound, time.Millisecond,
		"the store read the lookups of the repeat request")
}
