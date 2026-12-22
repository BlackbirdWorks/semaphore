package relayapp_test

import (
	"bufio"
	"context"
	"encoding/json/v2"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

// wireEvent is what an EventSource reports: a dispatched event, or a comment (which carries no id).
type wireEvent struct {
	id, event, data, comment string
}

// resumeClient is an EventSource: it reconnects with the id of the last event it saw.
type resumeClient struct {
	events chan wireEvent
	cancel context.CancelFunc
	done   chan struct{}
	// lastID is the id of the last event the client saw.
	lastID string
}

// resumeRelay is a started relay that the test publishes to: the first poll takes the signal of the first round.
type resumeRelay struct {
	rig    *relayRig
	tenant int
	open   int
	polled bool
}

// readWire parses a stream the way the SSE specification says: fields split at the first colon, one leading space
// removed, an id with a NUL ignored, the last event id kept for the events that follow, an event dispatched on a blank
// line when its data buffer is not empty. Comments are reported on their own.
func readWire(body *bufio.Scanner, out chan<- wireEvent) {
	defer close(out)

	var event, data, lastID string

	hasData := false

	for body.Scan() {
		line := body.Text()

		switch {
		case line == "":
			if hasData {
				name := event
				if name == "" {
					name = "message"
				}

				out <- wireEvent{id: lastID, event: name, data: data}
			}

			event, data, hasData = "", "", false
		case strings.HasPrefix(line, ":"):
			out <- wireEvent{comment: strings.TrimPrefix(strings.TrimPrefix(line, ":"), " ")}
		default:
			field, value, _ := strings.Cut(line, ":")
			value = strings.TrimPrefix(value, " ")

			switch field {
			case "event":
				event = value
			case "data":
				data, hasData = value, true
			case "id":
				if !strings.ContainsRune(value, 0) {
					lastID = value
				}
			}
		}
	}
}

// dialResume connects to the change stream with the header Last-Event-ID when lastID is not empty.
func dialResume(t *testing.T, httpClient *http.Client, base, key, lastID string) *resumeClient {
	t.Helper()

	target := base + ssePath
	if key != "" {
		target += "?apiKey=" + key
	}

	ctx, cancel := context.WithCancel(t.Context())

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, http.NoBody)
	require.NoError(t, err)

	if lastID != "" {
		req.Header.Set("Last-Event-ID", lastID)
	}

	resp, err := httpClient.Do(req)
	require.NoError(t, err)
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = resp.Body.Close() })
	require.Equal(t, http.StatusOK, resp.StatusCode)

	client := &resumeClient{
		events: make(chan wireEvent, 32), cancel: cancel, done: make(chan struct{}), lastID: lastID,
	}

	go func() {
		defer close(client.done)

		readWire(bufio.NewScanner(resp.Body), client.events)
	}()

	t.Cleanup(client.close)

	return client
}

func (c *resumeClient) close() {
	c.cancel()
	<-c.done
}

// awaitConnected waits for the connection comment: the client is subscribed and its resumption was decided.
func (c *resumeClient) awaitConnected(t *testing.T) {
	t.Helper()

	select {
	case got := <-c.events:
		require.Equal(t, "connected", got.comment)
	case <-time.After(waitBound):
		require.FailNow(t, "no connection comment")
	}
}

// next waits for the next event and keeps its id.
func (c *resumeClient) next(t *testing.T) wireEvent {
	t.Helper()

	deadline := time.NewTimer(waitBound)
	defer deadline.Stop()

	for {
		select {
		case got, ok := <-c.events:
			require.True(t, ok, "the stream ended")

			if got.comment != "" {
				continue
			}

			c.lastID = got.id

			return got
		case <-deadline.C:
			require.FailNow(t, "no event")
		}
	}
}

// nextNot waits for the next event whose id is not prev: the relay may still announce a state the client was told of
// (the delivery of a generation is queued after the generation is served), such an event says nothing new.
func (c *resumeClient) nextNot(t *testing.T, prev string) wireEvent {
	t.Helper()

	for {
		if got := c.next(t); got.id != prev {
			return got
		}
	}
}

// stateID is the id of the state a relay serves: the one a client that is behind is told at once.
func stateID(t *testing.T, base, key string) string {
	t.Helper()

	client := dialResume(t, testclient.New(t), base, key, "behind")
	defer client.close()

	return client.next(t).id
}

// until returns the ids of the events up to the one with the id stop.
func (c *resumeClient) until(t *testing.T, stop string) []string {
	t.Helper()

	var ids []string

	for {
		got := c.next(t)
		assert.Equal(t, "message", got.event)

		var payload model.OFREPSSEEvent

		require.NoError(t, json.Unmarshal([]byte(got.data), &payload, jsonkit.Lenient()))
		assert.Equal(t, model.OFREPSSEEventTypeRefetchEvaluation, payload.Type)
		assert.Equal(t, got.id, payload.ETag, "the id is the etag of the configuration the event announces")

		if got.id == stop {
			return ids
		}

		ids = append(ids, got.id)
	}
}

func startResumeRelay(t *testing.T, ropts *rigOptions) *resumeRelay {
	t.Helper()

	rig := startRelay(t, ropts)
	rig.awaitGeneration(rig.store.gen)

	return &resumeRelay{rig: rig, tenant: 1, open: 100}
}

// publish publishes the generation with the given values of the flag of the tenant and of the public flag set, and
// waits for the relay to serve it. The value changes the flag set, so its etag changes.
func (r *resumeRelay) publish(tenant, open int) {
	r.rig.store.t.Helper()

	r.tenant, r.open = tenant, open
	r.rig.store.publishDocs(
		publicSets(openSet),
		map[string]string{flagsObject: flagYAML(tenant), openObject: flagYAML(open)},
	)
	r.sync()
}

// sync waits for the relay to serve the last generation of the store.
func (r *resumeRelay) sync() {
	r.rig.store.t.Helper()

	if r.polled {
		r.rig.pollNext(r.rig.store.gen)

		return
	}

	r.polled = true

	r.rig.poll()
}

// A client that reconnects with Last-Event-ID gets nothing when it is up to date, and one event when the flag set
// moved (however many changes it missed): on the keyed and on the public stream, on a second relay that reads the same
// store, and on a relay that was restarted. An id it can not use (malformed, over-long, legacy, from another flag set)
// is behind: one event, never an error.
func TestRunResumesTheChangeStreamWithLastEventID(t *testing.T) {
	t.Parallel()

	tests := []struct {
		// change returns the values of the next generation, which changes the flag set of the stream only
		change func(tenant, open int) (int, int)
		name   string
		key    string
	}{
		{
			name: "keyed", key: tenantKey,
			change: func(tenant, open int) (int, int) { return tenant + 1, open },
		},
		{
			name: "public", key: "",
			change: func(tenant, open int) (int, int) { return tenant, open + 1 },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			first := startResumeRelay(t, &rigOptions{extra: "auth:\n  adminKeys: [" + adminKey + "]\n"})
			first.publish(1, 100)

			// the observer sees every change as it is announced: the ids a client can resume from
			observer := dialResume(t, testclient.New(t), first.rig.url, tt.key, "")
			observer.awaitConnected(t)

			// move changes the flag set of the stream, and the observer tells the id of the new state
			state := stateID(t, first.rig.url, tt.key)
			move := func(rel *resumeRelay) string {
				rel.publish(tt.change(rel.tenant, rel.open))

				state = observer.nextNot(t, state).id

				return state
			}

			// the client sees the first change, then goes away
			known := move(first)
			assert.NotEmpty(t, known)

			// 0, 1 and 3 changes while the client is away: the client gets at most one event, the state it is in now
			for _, missed := range []int{0, 1, 3} {
				current := known

				for range missed {
					current = move(first)
				}

				client := dialResume(t, testclient.New(t), first.rig.url, tt.key, known)
				client.awaitConnected(t)

				// the sentinel ends the list
				sentinel := move(first)

				var want []string
				if missed > 0 {
					want = []string{current}
				}

				assert.Equal(t, want, client.until(t, sentinel), "after %d missed changes", missed)

				known = sentinel
			}

			// an id the relay can not use is behind: one event with the current id, never an error
			for _, lastID := range []string{
				"not an id", "0", "1764412800000000000", strings.Repeat("a", 4096), "ffffffffffffffff",
			} {
				client := dialResume(t, testclient.New(t), first.rig.url, tt.key, lastID)
				client.awaitConnected(t)

				sentinel := move(first)

				assert.Equal(t, []string{known}, client.until(t, sentinel), "the id %.20q", lastID)

				known = sentinel
			}

			// a second relay on the same store understands the id: a client that is up to date gets nothing, then the
			// next change; a client that missed changes gets the state of the replica
			replica := startResumeRelay(t, &rigOptions{
				extra: "auth:\n  adminKeys: [" + adminKey + "]\n", shareStore: first.rig.store,
			})
			replica.tenant, replica.open = first.tenant, first.open

			current := dialResume(t, testclient.New(t), replica.rig.url, tt.key, known)
			current.awaitConnected(t)
			replica.publish(tt.change(replica.tenant, replica.open))

			moved := current.next(t)
			assert.NotEqual(t, known, moved.id, "the replica told nothing to a client that is up to date")

			behind := dialResume(t, testclient.New(t), replica.rig.url, tt.key, known)
			behind.awaitConnected(t)
			assert.Equal(t, moved.id, behind.next(t).id, "the replica tells the state it serves to a client behind")

			// the first relay stops, and a new one starts on the same store: the ids mean the same state
			first.rig.cancel()
			<-first.rig.finished

			restarted := startResumeRelay(t, &rigOptions{
				extra: "auth:\n  adminKeys: [" + adminKey + "]\n", shareStore: first.rig.store,
			})
			restarted.tenant, restarted.open = replica.tenant, replica.open

			stale := dialResume(t, testclient.New(t), restarted.rig.url, tt.key, known)
			stale.awaitConnected(t)
			assert.Equal(t, moved.id, stale.next(t).id, "a restarted relay tells the same id for the same state")

			uptodate := dialResume(t, testclient.New(t), restarted.rig.url, tt.key, moved.id)
			uptodate.awaitConnected(t)
			restarted.publish(tt.change(restarted.tenant, restarted.open))
			assert.NotEqual(
				t,
				moved.id,
				uptodate.next(t).id,
				"a restarted relay tells nothing to a client that is up to date",
			)
		})
	}
}

// The id of another flag set tells nothing: a client that sends it is behind, gets the state of its own flag set, and
// learns nothing about the other one.
func TestRunTreatsTheIdOfAnotherFlagSetAsBehind(t *testing.T) {
	t.Parallel()

	relay := startResumeRelay(t, &rigOptions{extra: "auth:\n  adminKeys: [" + adminKey + "]\n"})
	relay.publish(1, 100)

	keyed := dialResume(t, testclient.New(t), relay.rig.url, tenantKey, "")
	public := dialResume(t, testclient.New(t), relay.rig.url, "", "")
	keyed.awaitConnected(t)
	public.awaitConnected(t)

	// the relay may still announce the state the observers connected to (the delivery of a generation is queued after
	// the generation is served): such an event says nothing new, so the observers wait for an id other than it
	tenantBefore, openBefore := stateID(t, relay.rig.url, tenantKey), stateID(t, relay.rig.url, "")

	// both flag sets change: each observer gets the id of its own flag set
	relay.publish(2, 200)

	tenantID, openID := keyed.nextNot(t, tenantBefore).id, public.nextNot(t, openBefore).id
	require.NotEqual(t, tenantID, openID)

	tests := []struct {
		name, key, lastID, wantID string
	}{
		{name: "keyed client with the id of the public flags", key: tenantKey, lastID: openID, wantID: tenantID},
		{name: "public client with the id of the tenant", key: "", lastID: tenantID, wantID: openID},
	}
	for _, tt := range tests {
		client := dialResume(t, testclient.New(t), relay.rig.url, tt.key, tt.lastID)
		client.awaitConnected(t)

		assert.Equal(t, tt.wantID, client.next(t).id, tt.name)
	}
}

// Over HTTP/2 (TLS): the stream with ids resumes the same way, and the shutdown ends it.
func TestRunResumesTheChangeStreamOverH2(t *testing.T) {
	t.Parallel()

	relay := startResumeRelay(t, &rigOptions{extra: "auth:\n  adminKeys: [" + adminKey + "]\n" + h2Listener + "}\n"})
	relay.publish(1, 100)

	client := tlsClient(relay.rig.presented(t), true)

	defer client.CloseIdleConnections()

	first := dialResume(t, client, relay.rig.tlsURL(), tenantKey, "")
	first.awaitConnected(t)
	relay.publish(2, 100)

	known := first.next(t).id
	first.close()

	relay.publish(3, 100)
	relay.publish(4, 100)

	resumed := dialResume(t, client, relay.rig.tlsURL(), tenantKey, known)
	resumed.awaitConnected(t)
	relay.publish(5, 100)

	catchUp, live := resumed.next(t), resumed.next(t)
	assert.NotEqual(t, known, catchUp.id, "the client was behind: one event for the changes it missed")
	assert.NotEqual(t, catchUp.id, live.id, "then the live change")

	relay.rig.cancel()

	select {
	case <-resumed.done:
	case <-time.After(waitBound):
		require.FailNow(t, "the shutdown did not end the stream")
	}
}

// A relay that is started (or rebuilt) after a scheduled step took effect tells the id of the configuration with the
// stamp of the step, so a client that was away across the step and holds the plain id of the configuration (the one
// it was told before the step) gets the catch-up; a client that holds the id with the stamp is up to date.
func TestRunResumesAfterAScheduledStepWithThePlainID(t *testing.T) {
	t.Parallel()

	relay := startResumeRelay(t, &rigOptions{extra: "auth:\n  adminKeys: [" + adminKey + "]\n"})

	// the step is dated before the (frozen) clock of the tests: it has taken effect when the relay serves the file
	stepped := flagYAML(1) +
		"  scheduledRollout:\n    - date: 2025-06-15T11:00:00Z\n      defaultRule:\n        variation: v\n"

	relay.rig.store.publishDocs(
		publicSets(openSet), map[string]string{flagsObject: stepped, openObject: flagYAML(100)},
	)
	relay.sync()

	stampedID := stateID(t, relay.rig.url, tenantKey)

	plainID, stamp, stamped := strings.Cut(stampedID, "~")
	require.True(t, stamped, "the id carries the stamp of the step that has taken effect: %q", stampedID)
	require.NotEmpty(t, plainID)
	require.NotEmpty(t, stamp)

	behind := dialResume(t, testclient.New(t), relay.rig.url, tenantKey, plainID)
	behind.awaitConnected(t)
	assert.Equal(t, stampedID, behind.next(t).id, "the client with the plain id gets the catch-up of the step")

	current := dialResume(t, testclient.New(t), relay.rig.url, tenantKey, stampedID)
	current.awaitConnected(t)

	// the sentinel ends the list: a client that is up to date is told nothing before the next change
	relay.publish(2, 100)
	assert.NotEqual(t, stampedID, current.nextNot(t, "").id, "nothing was told before the next change")
}
