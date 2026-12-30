//go:build docker

package ofrepconformance_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	// sequencePollMs is the poll interval of the web provider of a sequence without a change stream.
	sequencePollMs = 200
	// typedFallback is the default of a string evaluation of a sequence.
	typedFallback = "the-default"
)

// exchange is one bulk request the web provider of a sequence sent, and its answer.
type exchange struct {
	context, ifNoneMatch, etag, configETag, lastModified, key string
	body                                                      []byte
	status                                                    int
}

// balancer is the load balancer of one sequence: it sends the change stream to the relay that notifies and everything
// else to the replica, and records what the provider asked and got.
type balancer struct {
	stream, rest *url.URL
	streamKeys   []string
	exchanges    []exchange
	port         int
	mu           sync.Mutex
}

type balancerContextKey struct{}

// probe is one web provider of a sequence: its flag set key and its evaluation context.
type probe struct {
	front        *balancer
	sdk          sdkClient
	key, context string
	publishMark  int
}

type bulkItems struct {
	Metadata map[string]any   `json:"metadata"`
	Flags    []map[string]any `json:"flags"`
}

// webSequence is one sequence of sequences.json run through the OFREP web provider.
type webSequence struct {
	row       *driverRow
	file      *sequenceFile
	seq       *sequence
	store     *liveStore
	front     *balancer
	probes    map[string]*probe
	vars      map[string]map[string]string
	streamKey string
	published bool
	streamed  bool
}

func startBalancer(t *testing.T) *balancer {
	t.Helper()

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	addr, ok := listener.Addr().(*net.TCPAddr)
	require.True(t, ok)

	front := &balancer{port: addr.Port}
	forward := &httputil.ReverseProxy{
		Rewrite:        func(r *httputil.ProxyRequest) { r.SetURL(front.target(r.In.URL.Path)) },
		ModifyResponse: front.record,
		FlushInterval:  -1,
	}
	server := &http.Server{
		ReadHeaderTimeout: callTimeout,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			raw, readErr := io.ReadAll(req.Body)
			assert.NoError(t, readErr)

			req.Body = io.NopCloser(bytes.NewReader(raw))
			forward.ServeHTTP(w, req.WithContext(context.WithValue(req.Context(), balancerContextKey{}, raw)))
		}),
	}

	var served sync.WaitGroup

	served.Go(func() { assert.ErrorIs(t, server.Serve(listener), http.ErrServerClosed) })
	t.Cleanup(func() {
		assert.NoError(t, server.Close())
		served.Wait()
	})

	return front
}

func (b *balancer) route(stream, rest *url.URL) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.stream, b.rest = stream, rest
}

func (b *balancer) target(path string) *url.URL {
	b.mu.Lock()
	defer b.mu.Unlock()

	if path == sseStreamPath {
		return b.stream
	}

	return b.rest
}

// contextOfRequest is the evaluation context of an OFREP request body, in a form that two equal contexts share.
func contextOfRequest(raw []byte) (string, error) {
	var sent struct {
		Context map[string]any `json:"context"`
	}

	err := json.Unmarshal(raw, &sent, jsonkit.Lenient())
	if err != nil {
		return "", fmt.Errorf("decoding the request: %w", err)
	}

	out, err := json.Marshal(sent.Context, jsonkit.Wire(), json.Deterministic(true))
	if err != nil {
		return "", fmt.Errorf("encoding the context: %w", err)
	}

	return string(out), nil
}

func (b *balancer) record(resp *http.Response) error {
	query := resp.Request.URL.Query()

	if resp.Request.URL.Path == sseStreamPath {
		b.mu.Lock()
		defer b.mu.Unlock()

		b.streamKeys = append(b.streamKeys, query.Get("apiKey"))

		return nil
	}

	if resp.Request.URL.Path != bulkPath {
		return nil
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("reading the answer: %w", err)
	}

	resp.Body = io.NopCloser(bytes.NewReader(body))

	sent, ok := resp.Request.Context().Value(balancerContextKey{}).([]byte)
	if !ok {
		return nil
	}

	evalContext, err := contextOfRequest(sent)
	if err != nil {
		return err
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	b.exchanges = append(b.exchanges, exchange{
		context: evalContext, key: apiKeyOf(resp.Request), status: resp.StatusCode, body: body,
		ifNoneMatch: resp.Request.Header.Get("If-None-Match"), etag: resp.Header.Get("ETag"),
		configETag: query.Get("flagConfigEtag"), lastModified: query.Get("flagConfigLastModified"),
	})

	return nil
}

func (b *balancer) followed(key string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	return slices.Contains(b.streamKeys, key)
}

// log is what the provider sent and got.
func (prb *probe) log() []exchange {
	prb.front.mu.Lock()
	defer prb.front.mu.Unlock()

	return slices.DeleteFunc(slices.Clone(prb.front.exchanges), func(entry exchange) bool {
		return entry.key != prb.key || entry.context != prb.context
	})
}

// held is the tag of the last answer, a 304 included.
func held(log []exchange) string {
	for idx := len(log) - 1; idx >= 0; idx-- {
		entry := &log[idx]

		if entry.status == http.StatusOK || entry.status == http.StatusNotModified {
			return entry.etag
		}
	}

	return ""
}

func itemsOf(t require.TestingT, body []byte) map[string]map[string]any {
	var answer bulkItems

	require.NoError(t, json.Unmarshal(body, &answer, jsonkit.Lenient()), "%s", body)

	out := make(map[string]map[string]any, len(answer.Flags))

	for _, item := range answer.Flags {
		key, ok := item["key"].(string)
		require.True(t, ok, "%s", body)

		out[key] = item
	}

	return out
}

// lastAnswer is the last full answer of the provider.
func lastAnswer(t require.TestingT, log []exchange) []byte {
	for idx := len(log) - 1; idx >= 0; idx-- {
		entry := &log[idx]

		if entry.status == http.StatusOK {
			return entry.body
		}
	}

	require.FailNow(t, "the provider has no full answer")

	return nil
}

// changesOf names the flags that each full answer changed: what the provider must have told with a change event, one
// event for each answer that changed something.
func changesOf(t require.TestingT, log []exchange) [][]string {
	var (
		out      [][]string
		previous map[string]map[string]any
	)

	for idx := range log {
		entry := &log[idx]
		if entry.status != http.StatusOK {
			continue
		}

		current := itemsOf(t, entry.body)

		if previous != nil {
			if changed := changedKeys(previous, current); len(changed) > 0 {
				out = append(out, changed)
			}
		}

		previous = current
	}

	return out
}

func changedKeys(previous, current map[string]map[string]any) []string {
	names := maps.Clone(previous)
	maps.Copy(names, current)

	var changed []string

	for _, name := range slices.Sorted(maps.Keys(names)) {
		if !assert.ObjectsAreEqual(previous[name], current[name]) {
			changed = append(changed, name)
		}
	}

	return changed
}

// assertEvents holds when the provider told exactly the changes of the answers, in order.
func (prb *probe) assertEvents(ctx context.Context, t require.TestingT) {
	var got [][]string

	for _, event := range prb.sdk.events(ctx, t, 0).Events {
		if event.Type == "configurationChanged" {
			got = append(got, slices.Sorted(slices.Values(event.FlagsChanged)))
		}
	}

	assert.Equal(t, changesOf(t, prb.log()), got, "the change events differ from the changes of the answers")
}

// ask evaluates a flag of the bulk answer, as the type of the value the answer holds for it.
func (prb *probe) ask(ctx context.Context, t require.TestingT, flag string, value any) (details, any) {
	request := evaluationRequest{FlagKey: flag, Type: typeString, Default: []byte(`"` + typedFallback + `"`)}
	fallback := any(typedFallback)

	switch value.(type) {
	case bool:
		request.Type, request.Default, fallback = typeBoolean, []byte(`false`), false
	case float64:
		request.Type, request.Default, fallback = "float", []byte(`-1.5`), -1.5
	}

	return prb.sdk.evaluate(ctx, t, &request), fallback
}

// assertFlags asserts the values, reasons and absences a step expects of the provider.
func (prb *probe) assertFlags(ctx context.Context, t require.TestingT, want *expectation) {
	items := itemsOf(t, lastAnswer(t, prb.log()))

	for flag, value := range want.Values {
		got, _ := prb.ask(ctx, t, flag, value)
		assert.Equal(t, value, got.Value, "value of %s: %s", flag, got.ErrorMessage)
		assert.Empty(t, got.ErrorCode, "error of %s", flag)
	}

	for flag, reason := range want.Reasons {
		got, _ := prb.ask(ctx, t, flag, items[flag]["value"])
		assert.Equal(t, reason, got.Reason, "reason of %s", flag)
	}

	for _, flag := range want.NoValue {
		got, fallback := prb.ask(ctx, t, flag, nil)
		assert.Equal(t, fallback, got.Value, "value of %s", flag)
		assert.NotContains(t, items[flag], "value")
	}

	for _, flag := range want.Absent {
		got, _ := prb.ask(ctx, t, flag, nil)
		assert.Equal(t, "FLAG_NOT_FOUND", got.ErrorCode, "error of %s", flag)
		assert.NotContains(t, items, flag)
	}
}

// assertExtras asserts the metadata, the error code, the stream and the tag a step expects.
func (prb *probe) assertExtras(ctx context.Context, t require.TestingT, stp *step, vars map[string]map[string]string) {
	want := &stp.Expect
	log := prb.log()
	body := lastAnswer(t, log)
	items := itemsOf(t, body)

	for flag, entries := range want.FlagMetadata {
		got, _ := prb.ask(ctx, t, flag, items[flag]["value"])
		assert.Subset(t, got.FlagMetadata, entries, "metadata of %s", flag)
	}

	var answer bulkItems

	require.NoError(t, json.Unmarshal(body, &answer, jsonkit.Lenient()))

	if want.Metadata == jsonAbsent {
		assert.Nil(t, answer.Metadata)

		got, _ := prb.ask(ctx, t, "no-such-flag-key", nil)
		assert.Empty(t, got.FlagMetadata)
	}

	// a single evaluation that answers 404 is, in the bulk answer, an item the answer does not have
	if want.ErrorCode != "" {
		got, _ := prb.ask(ctx, t, stp.Single, nil)
		assert.Equal(t, want.ErrorCode, got.ErrorCode)
		assert.NotContains(t, items, stp.Single)
	}

	if want.EventStreams == "url" {
		var parsed map[string]any

		require.NoError(t, json.Unmarshal(body, &parsed, jsonkit.Lenient()))
		assert.Empty(t, streamFailures(parsed, want))
	}

	assertTag(t, want.ETag, held(log), vars)
}

func assertTag(t assert.TestingT, want, got string, vars map[string]map[string]string) {
	switch {
	case want == "":
	case want == etagPresent:
		assert.True(t, strings.HasPrefix(got, `"`), "tag %q", got)
	case strings.HasPrefix(want, etagSamePrefix):
		assert.Equal(t, vars[strings.TrimPrefix(want, etagSamePrefix)][varETag], got)
	default:
		assert.NotEqual(t, vars[strings.TrimPrefix(want, etagDiffPrefix)][varETag], got)
	}
}

func resolveVar(t require.TestingT, vars map[string]map[string]string, text string) string {
	name, ok := strings.CutPrefix(text, "$")
	if !ok {
		return text
	}

	name, field, hasField := strings.Cut(name, ".")
	if !hasField {
		field = varETag
	}

	value, found := vars[name][field]
	require.True(t, found, "variable %s.%s was not saved", name, field)

	return value
}

// startRelays starts the relays of the sequence behind the balancer: the one that notifies gets the change stream,
// the replica that is held behind gets everything else.
func (w *webSequence) startRelays(
	t *testing.T,
) {
	t.Helper()

	specs := w.seq.Relays
	if len(specs) == 0 {
		specs = map[string]relayOptions{"a": {}}
	}

	public := "http://" + net.JoinHostPort(relayHost, strconv.Itoa(w.front.port))

	var notifier, replica *url.URL

	for _, opts := range specs {
		w.streamed = w.streamed || opts.Stream
	}

	for _, name := range slices.Sorted(maps.Keys(specs)) {
		opts := specs[name]
		if w.streamed {
			opts.PublicURL = public
		}

		target, err := url.Parse(startLiveRelay(t, w.store, opts))
		require.NoError(t, err)

		if opts.Stream || len(specs) == 1 {
			notifier = target
		}

		if !opts.Stream || len(specs) == 1 {
			replica = target
		}
	}

	w.front.route(notifier, replica)
}

// probeFor returns the provider of the step, started when it is the first step that names it; nil when the relay
// refuses its key, which the provider reports as a fatal error of its start.
func (w *webSequence) probeFor(ctx context.Context, t *testing.T, stp *step) (*probe, bool) {
	t.Helper()

	raw, err := json.Marshal(map[string]any{jsonContext: w.file.Contexts[stp.Context]}, jsonkit.Wire())
	require.NoError(t, err)

	evalContext, err := contextOfRequest(raw)
	require.NoError(t, err)

	id := stp.Key + "|" + stp.Context
	if found, ok := w.probes[id]; ok {
		return found, true
	}

	config := w.row.config(stp.Key, w.file.Contexts[stp.Context])
	config.RelayURL = "http://" + net.JoinHostPort(relayHost, strconv.Itoa(w.front.port))
	config.Options = clientOptions{PollIntervalMs: sequencePollMs, Cache: cacheOff, Stream: w.streamed}

	sdk := newSDKClient(w.row.driverURL, w.row.set+"-"+strconv.Itoa(len(w.probes)))
	failed := sdk.create(ctx, t, config)

	if stp.Expect.Status == http.StatusUnauthorized {
		require.NotNil(t, failed, "the provider started with a key the relay refuses")
		assert.Equal(t, "PROVIDER_FATAL", failed.Code, failed.Message)

		return nil, false
	}

	require.Nil(t, failed)

	out := &probe{front: w.front, sdk: sdk, key: stp.Key, context: evalContext}
	w.probes[id] = out

	return out, false
}

// assertConditional asserts the conditional request of the provider that a step with If-None-Match stands for: it
// sent the tag, with the query values the step names, and was answered as the step says.
func (w *webSequence) assertConditional(t require.TestingT, prb *probe, stp *step, from int) {
	tag := resolveVar(t, w.vars, stp.IfNoneMatch)
	log := prb.log()

	idx := slices.IndexFunc(log[from:], func(entry exchange) bool {
		query := map[string]string{"flagConfigEtag": entry.configETag, "flagConfigLastModified": entry.lastModified}
		for key, value := range stp.Query {
			if query[key] != resolveVar(t, w.vars, value) {
				return false
			}
		}

		return entry.ifNoneMatch == tag && entry.status == stp.Expect.Status
	})
	require.GreaterOrEqual(t, idx, 0, "no request with If-None-Match %s answered %d", tag, stp.Expect.Status)

	entry := log[from+idx]
	if stp.Expect.Status == http.StatusNotModified {
		assert.Equal(t, tag, entry.etag)
		assert.Empty(t, entry.body)

		return
	}

	assert.NotEqual(t, tag, entry.etag)
}

func (w *webSequence) request(ctx context.Context, t *testing.T, stp *step) {
	t.Helper()

	prb, existed := w.probeFor(ctx, t, stp)
	if prb == nil {
		return
	}

	from := len(prb.log())
	// a 304 is the answer to a poll, which the step waits for; a 200 is the refetch after the last publish
	if stp.Expect.Status != http.StatusNotModified || w.streamed {
		from = prb.publishMark
	}

	require.EventuallyWithT(t, func(coll *assert.CollectT) {
		prb.assertFlags(ctx, coll, &stp.Expect)
		prb.assertExtras(ctx, coll, stp, w.vars)

		if stp.IfNoneMatch != "" {
			w.assertConditional(coll, prb, stp, from)
		}
	}, sequenceWait, sequenceTick)

	if stp.Save != "" {
		w.vars[stp.Save] = map[string]string{varETag: held(prb.log())}
	}

	// a provider that held the old answer is told of the change
	if stp.Eventually && existed && w.published {
		require.EventuallyWithT(
			t,
			func(coll *assert.CollectT) { prb.assertEvents(ctx, coll) },
			sequenceWait,
			sequenceTick,
		)
	}
}

// event waits until the provider, told of a change by the stream, refetches with the two values of the event and the
// tag it holds, is answered in full with a new tag, and tells of the change.
func (w *webSequence) event(ctx context.Context, t *testing.T, stp *step) {
	t.Helper()

	var prb *probe

	for _, candidate := range w.probes {
		if candidate.key == w.streamKey {
			prb = candidate
		}
	}

	require.NotNil(t, prb, "no provider follows the stream of %q", w.streamKey)

	require.EventuallyWithT(t, func(coll *assert.CollectT) {
		log := prb.log()
		found := slices.IndexFunc(log[prb.publishMark:], func(entry exchange) bool {
			modified, err := strconv.ParseInt(entry.lastModified, 10, 64)

			return err == nil && modified >= w.store.createdAt().Unix() && entry.status == http.StatusOK
		})
		require.GreaterOrEqual(coll, found, 0, "no refetch after the publish")

		refetch := log[prb.publishMark+found]
		assert.NotEmpty(coll, refetch.configETag)
		assert.NotEmpty(coll, refetch.ifNoneMatch)
		assert.NotEqual(coll, refetch.ifNoneMatch, refetch.etag)

		w.vars[stp.Save] = map[string]string{varETag: refetch.configETag, "lastModified": refetch.lastModified}

		prb.assertEvents(ctx, coll)
	}, sequenceWait, sequenceTick)
}

// settle waits for two more polls of a provider that polls, and checks that it told exactly the changes of the
// answers it got, and that it always sent the tag of the last answer and was answered 304 or a new tag.
func (w *webSequence) settle(ctx context.Context, t *testing.T, prb *probe) {
	t.Helper()

	mark := len(prb.log())

	if !w.streamed {
		require.Eventually(t, func() bool { return len(prb.log()) >= mark+2 }, sequenceWait, sequenceTick)
	}

	require.EventuallyWithT(t, func(coll *assert.CollectT) { prb.assertEvents(ctx, coll) }, sequenceWait, sequenceTick)

	last := ""

	log := prb.log()

	for idx := range log {
		entry := &log[idx]

		assert.Equal(t, last, entry.ifNoneMatch)

		if entry.status == http.StatusNotModified {
			assert.Equal(t, last, entry.etag)
			assert.Empty(t, entry.body)

			continue
		}

		assert.Equal(t, http.StatusOK, entry.status)
		assert.NotEqual(t, last, entry.etag)

		last = entry.etag
	}
}

func (w *webSequence) run(ctx context.Context, t *testing.T) {
	t.Helper()

	w.store = newLiveStore(t, w.file.Documents)
	w.store.publish(t, w.seq.Store)
	w.startRelays(t) //nolint:contextcheck // a relay lives as long as its row, not as one step

	skipped := notExpressibleSteps()[w.seq.Name]

	for idx := range w.seq.Steps {
		stp := &w.seq.Steps[idx]

		switch {
		case stp.Do == stepRequest && slices.Contains(skipped, idx):
		case stp.Do == stepPublish:
			for _, prb := range w.probes {
				prb.publishMark = len(prb.log())
			}

			w.store.publish(t, stp.Store)
			w.published = true
		case stp.Do == stepRequest:
			w.request(ctx, t, stp)
		case stp.Do == stepConnect:
			w.streamKey = stp.Key

			require.Eventually(t, func() bool { return w.front.followed(stp.Key) }, sequenceWait, sequenceTick)
		default:
			require.Equal(t, stepEvent, stp.Do)
			w.event(ctx, t, stp)
		}
	}

	for _, prb := range w.probes {
		w.settle(ctx, t, prb)
	}
}

// sequenceFeature runs a sequence through the web provider of the row.
func sequenceFeature(
	file *sequenceFile, seq *sequence, front *balancer,
) func(context.Context, *testing.T, *driverRow) {
	return func(ctx context.Context, t *testing.T, r *driverRow) {
		t.Helper()

		run := &webSequence{
			row:    r,
			file:   file,
			seq:    seq,
			front:  front,
			probes: map[string]*probe{},
			vars:   map[string]map[string]string{},
		}
		run.run(ctx, t)
	}
}
