package fleet_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/fleet"
	"github.com/blackbirdworks/semaphore/internal/loadtest/relay"
)

const (
	// streamPath is the change stream of the flag sets, and configurationPath the flag configuration for local
	// evaluation.
	streamPath        = "/stream/v1/sse/flag/change"
	configurationPath = "/v1/flag/configuration"
	// eventRefetch is the type of the event that tells a client to evaluate again, as OFREP defines it.
	eventRefetch = "refetchEvaluation"
	// watchedSets is the number of flag sets that have a stream client and a configuration check.
	watchedSets = 3
	// eventBuffer holds the events of a stream until the test reads them.
	eventBuffer = 8
)

// streamEvent is an event of the change stream: the id of the frame (the ETag of the configuration that it announces)
// and its payload.
type streamEvent struct {
	Error error
	ID    string
	Type  string `json:"type"`
	ETag  string `json:"etag"`
}

// watcher is a client of the change stream of a flag set.
type watcher struct {
	set    *fleet.Set
	events chan streamEvent
	done   chan struct{}
	cancel context.CancelFunc
	// configETag is the ETag that the flag configuration of the set had before the reload.
	configETag string
}

// openWatcher connects to the change stream of the set, with its key, and reads the events in the background until
// the watcher is closed. It returns once the stream is open: a change that is published after that is sent to it.
func openWatcher(
	ctx context.Context, client *http.Client, base string, set *fleet.Set,
) (*watcher, error) {
	streamCtx, cancel := context.WithCancel(ctx)

	req, err := http.NewRequestWithContext(streamCtx, http.MethodGet, base+streamPath, http.NoBody)
	if err != nil {
		cancel()

		return nil, fmt.Errorf("request: %w", err)
	}

	req.Header.Set("X-Api-Key", set.APIKey)

	resp, err := client.Do(req)
	if err != nil {
		cancel()

		return nil, fmt.Errorf("connect: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()

		cancel()

		return nil, &statusError{Code: resp.StatusCode}
	}

	w := &watcher{set: set, events: make(chan streamEvent, eventBuffer), done: make(chan struct{}), cancel: cancel}

	go w.consume(resp)

	return w, nil
}

// consume reads the stream until it ends, and closes its body.
func (w *watcher) consume(resp *http.Response) {
	defer close(w.done)
	defer func() { _ = resp.Body.Close() }()

	w.read(resp.Body)
}

// read parses the frames of the stream: "id: ..." then "data: {...}". Comments and the retry field carry no event.
func (w *watcher) read(body io.Reader) {
	scanner := bufio.NewScanner(body)
	scanner.Buffer(nil, maxLine)

	var id string

	for scanner.Scan() {
		line := scanner.Text()

		if value, ok := strings.CutPrefix(line, "id: "); ok {
			id = value

			continue
		}

		data, ok := strings.CutPrefix(line, "data: ")
		if !ok {
			continue
		}

		var payload struct {
			Type string `json:"type"`
			ETag string `json:"etag"`
		}

		err := json.Unmarshal([]byte(data), &payload)
		w.events <- streamEvent{ID: id, Type: payload.Type, ETag: payload.ETag, Error: err}
	}
}

// close ends the stream and waits for its reader.
func (w *watcher) close() {
	w.cancel()
	<-w.done
}

// configuration is the answer of the flag configuration endpoint.
type configuration struct {
	flags  map[string]json.RawMessage
	etag   string
	status int
}

// configure asks for the flag configuration of the set, with the ETag of an earlier answer in If-None-Match when it
// has one.
func configure(
	ctx context.Context, client *http.Client, base string, set *fleet.Set, ifNoneMatch string,
) (*configuration, error) {
	req, err := http.NewRequestWithContext(
		ctx, http.MethodPost, base+configurationPath, bytes.NewReader([]byte(`{}`)),
	)
	if err != nil {
		return nil, fmt.Errorf("request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Api-Key", set.APIKey)

	if ifNoneMatch != "" {
		req.Header.Set("If-None-Match", ifNoneMatch)
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("send: %w", err)
	}

	defer func() { _ = resp.Body.Close() }()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read: %w", err)
	}

	got := &configuration{status: resp.StatusCode, etag: resp.Header.Get("ETag")}
	if resp.StatusCode != http.StatusOK {
		return got, nil
	}

	var body struct {
		Flags map[string]json.RawMessage `json:"flags"`
	}

	err = json.Unmarshal(raw, &body)
	if err != nil {
		return nil, fmt.Errorf("decode: %w", err)
	}

	got.flags = body.Flags

	return got, nil
}

// changedSets returns up to count flag sets that the reload changes: a flag of the set gives another result for the
// first context after it. Their configuration is another document, so it has another ETag and an event is sent.
func changedSets(flt *fleet.Fleet, count int) []*fleet.Set {
	var out []*fleet.Set

	for _, set := range flt.Sets {
		if len(out) == count {
			break
		}

		for _, flag := range set.Flags {
			first := flag.Expect(fleet.First, &set.Contexts[0], flt.Now())
			reload := flag.Expect(fleet.Reload, &set.Contexts[0], flt.Now())

			if first.Variant != reload.Variant || first.Reason != reload.Reason {
				out = append(out, set)

				break
			}
		}
	}

	return out
}

// watchers is the stream clients and the configuration checks of the sampled flag sets of a run.
type watchers struct {
	client *http.Client
	list   []*watcher
	once   sync.Once
}

// closeAll ends every stream, once, and waits until the relay counts none open: the library that serves the streams
// blocks a goroutine for a client that leaves while the server closes its streams, so the relay is stopped after.
func (group *watchers) closeAll(t *testing.T, rel *relay.Relay) {
	t.Helper()

	group.once.Do(func() {
		for _, w := range group.list {
			w.close()
		}

		group.client.CloseIdleConnections()

		assert.Eventually(t, func() bool {
			return rel.OpenStreams() == 0
		}, settleBound, settleTick, "streams still open on the relay")
	})
}

// openWatchers connects a stream client for each sampled set and reads its configuration, before the reload: the
// answer has an ETag, and the same request with that ETag is answered 304.
func openWatchers(
	ctx context.Context, t *testing.T, base string, sets []*fleet.Set,
) *watchers {
	t.Helper()

	group := &watchers{client: &http.Client{Transport: &http.Transport{}}}

	for _, set := range sets {
		w, err := openWatcher(ctx, group.client, base, set)
		require.NoError(t, err, set.Name)

		group.list = append(group.list, w)

		first, err := configure(ctx, group.client, base, set, "")
		require.NoError(t, err, set.Name)
		assert.Equal(t, http.StatusOK, first.status, set.Name+": configuration")
		assert.NotEmpty(t, first.etag, set.Name+": ETag of the configuration")
		assert.Len(t, first.flags, len(set.Flags), set.Name+": flags of the configuration")

		again, err := configure(ctx, group.client, base, set, first.etag)
		require.NoError(t, err, set.Name)
		assert.Equal(t, http.StatusNotModified, again.status, set.Name+": the same ETag is not modified")

		w.configETag = first.etag
	}

	return group
}

// check runs after the reload was served: every stream client got the event of the change, with the ETag of the new
// configuration as its id, and the flag configuration answers the new version with a new ETag, and 304 for it.
func (group *watchers) check(ctx context.Context, t *testing.T, base string) {
	t.Helper()

	for _, w := range group.list {
		name := w.set.Name

		select {
		case event := <-w.events:
			require.NoError(t, event.Error, name)
			assert.Equal(t, eventRefetch, event.Type, name+": event type")
			assert.NotEmpty(t, event.ETag, name+": the event names the configuration")
			assert.Equal(t, event.ETag, event.ID, name+": the id of the event is the version of the configuration")
			assert.Regexp(t, `^[0-9a-f]+$`, event.ETag, name+": the version is the hash of the flag set")

			current, err := configure(ctx, group.client, base, w.set, w.configETag)
			require.NoError(t, err, name)
			assert.Equal(t, http.StatusOK, current.status, name+": the old ETag does not match")
			assert.NotEmpty(t, current.etag, name+": ETag of the new configuration")
			assert.NotEqual(t, w.configETag, current.etag, name+": the new configuration has a new ETag")
			assert.Len(t, current.flags, len(w.set.Flags), name+": flags of the new configuration")

			same, err := configure(ctx, group.client, base, w.set, current.etag)
			require.NoError(t, err, name)
			assert.Equal(t, http.StatusNotModified, same.status, name+": the new ETag is not modified")
		case <-ctx.Done():
			require.Fail(t, "no event on the stream of "+name)
		}
	}
}

// requireQuiet checks that no stream client got an event yet: nothing changed since the streams were opened.
func (group *watchers) requireQuiet(t *testing.T) {
	t.Helper()

	for _, w := range group.list {
		select {
		case event := <-w.events:
			require.Fail(t, "an event before the reload", "%s: %+v", w.set.Name, event)
		default:
		}
	}
}
