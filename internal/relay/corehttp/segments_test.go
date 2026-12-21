package corehttp_test

import (
	"bufio"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers"
)

const (
	segFlagsObject = "flags-seg"
	segObjectName  = "people"
	segFlagsYAML   = `
beta-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: members, query: 'targetingKey in segment("beta")', variation: on}
  defaultRule: {name: default, variation: off}
`
	segDocOne = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: beta\n    members: [alice]\n" +
		"  - name: audience\n    connection: audiences\n    mode: lookup\n"
	segDocTwo = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: beta\n    members: [alice, bob]\n" +
		"  - name: audience\n    connection: audiences\n    mode: lookup\n"
)

const (
	dynFlagsObject = "flags-dynamic"
	// dynFlagsYAML has a flag whose first rule decides for one key before any segment is looked at: the evaluation of
	// that key never reaches the dynamic segment, and the flag is still not cacheable.
	dynFlagsYAML = `
dyn-flag:
  variations: {on: true, off: false}
  metadata: {semaphore_cacheable: true, gofeatureflag_cacheable: true, team: core}
  targeting:
    - {name: vip, query: 'targetingKey eq "vip"', variation: on}
    - {name: audience, query: 'targetingKey in segment("audience")', variation: on}
  defaultRule: {name: default, variation: off}
static-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: members, query: 'targetingKey in segment("beta")', variation: on}
  defaultRule: {name: default, variation: off}
`
	segDocGood = segHeaderYAML + "  - name: beta\n    members: [alice]\n" +
		"  - name: audience\n    connection: audiences\n    mode: lookup\n"
	segDocMissing = segHeaderYAML + "  - name: beta\n    members: [alice]\n  - name: audience\n    connection: nowhere\n"
	segDocFixed   = segHeaderYAML + "  - name: beta\n    members: [alice, bob]\n" +
		"  - name: audience\n    connection: audiences\n    mode: lookup\n"
	segHeaderYAML = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n"
)

// hungStore is a store that the relay can connect to and that never answers a lookup: it refuses the commands of
// the handshake (a reply of the server, which is all that the probe of the relay needs), and holds every other command,
// so a lookup stays in the store until the relay gives up.
type hungStore struct {
	// begun is the start of the record of events.
	begun time.Time
	held  chan struct{}
	// probed is closed when the store has read a command of the start-up probe of the relay (Init).
	probed  chan struct{}
	address string
	// events is every command the store read, and every mark a test made, in order.
	events    []string
	probeOnce sync.Once
	eventsMu  sync.Mutex
	nextConn  int
	// shaken is the number of connections that have sent the CLIENT commands of the handshake: connections that the
	// relay can send a lookup on without a dial.
	shaken int
}

// evalBody is what an evaluation answers, for the fields the test reads.
type evalBody struct {
	Metadata map[string]any `json:"metadata"`
	Value    bool           `json:"value"`
}

// deadConnection is a connection of the bootstrap file that can serve segments, at an address where nothing listens:
// the listener was open to take the port and is closed at once, so a store that runs on the machine cannot answer.
func deadConnection(tb testing.TB) string {
	tb.Helper()

	address := testhelpers.RefusedAddr(tb)

	return "  audiences: {type: redis, addresses: [\"" + address + "\"]}\n"
}

func ofrepValue(t *testing.T, rig *v2, flag, key string) (int, []byte) {
	t.Helper()

	code, _, body := do(t, http.MethodPost, rig.url+pathOFREPOne+flag,
		`{"context":{"targetingKey":"`+key+`"}}`, keyHeader(tenantKey))

	return code, body
}

func ofrepResult(t *testing.T, rig *v2, key string) bool {
	t.Helper()

	code, body := ofrepValue(t, rig, "beta-flag", key)
	require.Equal(t, http.StatusOK, code, string(body))

	var got struct {
		Value bool `json:"value"`
	}

	require.NoError(t, json.Unmarshal(body, &got, jsonkit.Lenient()))

	return got.Value
}

// Published segments reach the evaluation: static members target through OFREP, a reload that changes the members
// is seen by the next request, a flag without segments answers the same bytes, and /info counts the segments of the
// flag set by kind.
func TestE2E_StaticSegmentsTargetThroughOFREP(t *testing.T) {
	t.Parallel()

	rig := newV2With(t, &v2Options{connections: deadConnection(t)})
	rig.flags[segFlagsObject] = []byte(segFlagsYAML)
	rig.segments = map[string][]byte{segObjectName: []byte(segDocOne)}
	rig.sets = []flagspec.FlagSet{{
		Name: setName, Sources: []string{flagsObject, segFlagsObject}, SegmentSources: []string{segObjectName},
		APIKeys: []string{tenantKey},
	}}

	_, plainBefore := ofrepValue(t, rig, "bool-flag", "user-1")

	rig.publish(t)
	rig.poll(t)

	assert.True(t, ofrepResult(t, rig, "alice"), "a member of the static segment")
	assert.False(t, ofrepResult(t, rig, "bob"), "not a member")

	_, plainAfter := ofrepValue(t, rig, "bool-flag", "user-1")
	assert.Equal(t, string(plainBefore), string(plainAfter), "a flag without segments answers the same bytes")

	code, _, body := do(t, http.MethodGet, rig.opsURL+"/info", "", nil)
	require.Equal(t, http.StatusOK, code)

	var info model.InfoResponse
	require.NoError(t, json.Unmarshal(body, &info, jsonkit.Lenient()))
	require.NotNil(t, info.Config)

	var counts *model.SegmentCountsInfo

	for i := range info.Config.FlagSets {
		if info.Config.FlagSets[i].Name == setName {
			counts = info.Config.FlagSets[i].Segments
		}
	}

	require.NotNil(t, counts)
	assert.Equal(t, model.SegmentCountsInfo{
		Static: 1, Dynamic: 1, DynamicStates: &model.DynamicStatesInfo{Valid: 1, StoreError: 1},
	}, *counts)

	// the members change: the next request sees them
	rig.segments[segObjectName] = []byte(segDocTwo)
	rig.publish(t)
	rig.poll(t)

	assert.True(t, ofrepResult(t, rig, "bob"), "bob joined the segment")
	assert.True(t, ofrepResult(t, rig, "alice"))
}

// A keyless request is served by the public flags with the static segments of their flag set.
func TestE2E_PublicFlagsAreTargetedByTheirStaticSegments(t *testing.T) {
	t.Parallel()

	rig := newV2With(t, &v2Options{connections: deadConnection(t)})
	rig.flags = map[string][]byte{segFlagsObject: []byte(segFlagsYAML)}
	rig.segments = map[string][]byte{segObjectName: []byte(segDocOne)}
	rig.sets = []flagspec.FlagSet{{
		Name: "open", Sources: []string{segFlagsObject}, SegmentSources: []string{segObjectName},
	}}

	rig.publish(t)
	rig.poll(t)

	tests := []struct {
		name      string
		key       string
		wantValue bool
	}{
		{name: "a member", key: "alice", wantValue: true},
		{name: "not a member", key: "bob"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			code, _, body := do(t, http.MethodPost, rig.url+pathOFREPOne+"beta-flag",
				`{"context":{"targetingKey":"`+tt.key+`"}}`, withJSON(http.Header{}))
			require.Equal(t, http.StatusOK, code, string(body))

			var got struct {
				Value bool `json:"value"`
			}

			require.NoError(t, json.Unmarshal(body, &got, jsonkit.Lenient()))
			assert.Equal(t, tt.wantValue, got.Value)
		})
	}
}

// A flag set only sees the segments of the segments objects that it lists in segmentSources: a flag of another tenant
// that names a segment of an object it does not list does not resolve it, whatever the name, and the members of the
// other tenant's segment never reach it: the name stays unresolved and the lookup is a known "not a member".
func TestE2E_FlagSetSeesOnlyItsOwnSegments(t *testing.T) {
	t.Parallel()

	const (
		otherKey  = "other-tenant-key"
		otherSegs = "segments-other"
		flagsYAML = `
uses-secret:
  variations: {on: true, off: false}
  targeting:
    - {name: m, query: 'targetingKey in segment("secret-audience")', variation: on}
  defaultRule: {name: default, variation: off}
`
	)

	logs := &logBuffer{}
	rig := newV2With(t, &v2Options{cold: true, logger: slog.New(slog.NewJSONHandler(logs, nil))})
	rig.flags[dynFlagsObject] = []byte(flagsYAML)
	rig.flags["flags-other"] = []byte(flagsYAML)
	rig.segments = map[string][]byte{
		segObjectName: []byte(segHeaderYAML + "  - name: secret-audience\n    members: [alice]\n"),
		otherSegs:     []byte(segHeaderYAML + "  - name: unrelated\n    members: [alice]\n"),
	}
	rig.sets = []flagspec.FlagSet{
		{
			Name:           setName,
			Sources:        []string{dynFlagsObject},
			SegmentSources: []string{segObjectName},
			APIKeys:        []string{tenantKey},
		},
		{
			Name:           "other",
			Sources:        []string{"flags-other"},
			SegmentSources: []string{otherSegs},
			APIKeys:        []string{otherKey},
		},
	}

	rig.publish(t)
	rig.poll(t)

	tests := []struct {
		name      string
		key       string
		wantValue bool
	}{
		{name: "the owner of the object", key: tenantKey, wantValue: true},
		{name: "another flag set that names the same segment", key: otherKey, wantValue: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			code, body := ofrepValueFor(t, rig, "uses-secret", "alice", tt.key)
			require.Equal(t, http.StatusOK, code, string(body))

			assert.Contains(t, string(body), `"value":`+strconv.FormatBool(tt.wantValue))
		})
	}
}

func ofrepValueFor(t *testing.T, rig *v2, flag, id, apiKey string) (int, []byte) {
	t.Helper()

	code, _, body := do(t, http.MethodPost, rig.url+pathOFREPOne+flag,
		`{"context":{"targetingKey":"`+id+`"}}`, keyHeader(apiKey))

	return code, body
}

// A name that no segments object of the flag set defines is not silent: /info counts it per flag set and lists the
// first names, the resource gauge counts it, and the applied generation writes one WARN line with names only. The
// flag is served as for a static segment: cacheable on the eval endpoints (the answer is a fixed "not a member"), and
// requiresServerEvaluation on the flag configuration, which is the safe side for a client that evaluates itself.
func TestE2E_UnresolvedSegmentNameIsReported(t *testing.T) {
	t.Parallel()

	const flagsYAML = `
typo-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: m, query: 'targetingKey in segment("audiance")', variation: on}
  defaultRule: {name: default, variation: off}
`

	logs := &logBuffer{}
	rig := newV2With(t, &v2Options{cold: true, logger: slog.New(slog.NewJSONHandler(logs, nil))})
	rig.flags[dynFlagsObject] = []byte(flagsYAML)
	rig.segments = map[string][]byte{
		segObjectName: []byte(segHeaderYAML + "  - name: audience\n    members: [alice]\n"),
	}
	rig.sets = []flagspec.FlagSet{{
		Name: setName, Sources: []string{dynFlagsObject}, SegmentSources: []string{segObjectName},
		APIKeys: []string{tenantKey},
	}}

	rig.publish(t)
	rig.poll(t)

	counts, _ := segmentsInfo(t, infoOf(t, rig))
	assert.Equal(t, 1, counts.Unresolved)
	assert.Equal(t, []string{"audiance"}, counts.UnresolvedNames)

	got, found := series(t, rig, "semaphore_resource_count", "kind", "unresolvedSegment")
	assert.True(t, found)
	assert.InDelta(t, 1, got, 0)

	assert.Contains(t, logs.String(), "no segments object of their flag set defines")
	assert.Contains(t, logs.String(), setName+"/audiance")

	tests := []struct {
		name      string
		path      string
		body      string
		wantInAns string
	}{
		{
			"ofrep single",
			pathOFREPOne + "typo-flag",
			`{"context":{"targetingKey":"alice"}}`,
			`"semaphore_cacheable":true`,
		},
		{
			"eval", "/v1/feature/typo-flag/eval", `{"evaluationContext":{"targetingKey":"alice"},"defaultValue":false}`,
			`"cacheable":true`,
		},
		{"flag configuration", pathConfig, `{}`, `"requiresServerEvaluation":true`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			code, _, body := do(t, http.MethodPost, rig.url+tt.path, tt.body, keyHeader(tenantKey))
			require.Equal(t, http.StatusOK, code, string(body))
			assert.Contains(t, string(body), tt.wantInAns)
		})
	}
}

// handshakes is the number of connections that have finished the start of the handshake.
func (s *hungStore) handshakes() int {
	s.eventsMu.Lock()
	defer s.eventsMu.Unlock()

	return s.shaken
}

// note records one line of the story of the store: the time since its start and the text.
func (s *hungStore) note(text string) {
	s.eventsMu.Lock()
	defer s.eventsMu.Unlock()

	s.events = append(s.events, fmt.Sprintf("%9.3fms %s", float64(time.Since(s.begun).Microseconds())/1000, text))
}

// dump is the story of the store: every command it read, with the connection that carried it and whether it was
// counted as held, and the marks a test made, so that a failure names the order of what happened.
func (s *hungStore) dump() string {
	s.eventsMu.Lock()
	defer s.eventsMu.Unlock()

	return strings.Join(s.events, "\n")
}

// awaitProbe waits until the probe of the relay has reached the store: a test sends its first request only after the
// probe is in, so that the probe is not mistaken for a lookup.
func (s *hungStore) awaitProbe(tb testing.TB) {
	tb.Helper()

	select {
	case <-s.probed:
	case <-time.After(waitBound):
		require.FailNow(tb, "the probe of the relay did not reach the store")
	}
}

func newHungStore(tb testing.TB) *hungStore {
	tb.Helper()

	var lc net.ListenConfig

	listener, err := lc.Listen(tb.Context(), "tcp", "127.0.0.1:0")
	require.NoError(tb, err)

	store := &hungStore{
		held: make(chan struct{}, 64), probed: make(chan struct{}),
		//idioms:allow wallclock: measures real wall-clock elapsed duration
		address: listener.Addr().String(), begun: time.Now(),
	}

	var (
		mu    sync.Mutex
		conns []net.Conn
		wg    sync.WaitGroup
	)

	wg.Go(func() {
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}

			mu.Lock()

			conns = append(conns, conn)

			mu.Unlock()

			wg.Go(func() { store.serve(conn) })
		}
	})

	tb.Cleanup(func() {
		assert.NoError(tb, listener.Close())

		mu.Lock()
		for _, conn := range conns {
			assert.NoError(tb, conn.Close())
		}
		mu.Unlock()

		wg.Wait()
	})

	return store
}

// serve answers the handshake commands of one connection (HELLO, CLIENT and PING) with an error, which is all that the
// relay needs to take the store for reachable, and holds every other command: the lookups. The start-up probe of the
// relay (Init) looks up the probe id; its commands are held too, but they are not lookups and do not signal. A command
// is told from a lookup by what it names and nothing else: the bytes that arrive with it say nothing, because a
// connection that the probe used can carry a later lookup in the same read.
func (s *hungStore) serve(conn net.Conn) {
	reader := bufio.NewReader(conn)

	s.eventsMu.Lock()
	s.nextConn++
	id := s.nextConn
	s.eventsMu.Unlock()

	s.note(fmt.Sprintf("conn %d accepted", id))

	var counted bool

	for {
		command, probe, err := readCommand(reader)
		if err != nil {
			s.note(fmt.Sprintf("conn %d ended: %v", id, err))

			return
		}

		s.note(fmt.Sprintf("conn %d read %s (probe id: %t)", id, command, probe))

		if probe {
			s.probeOnce.Do(func() { close(s.probed) })
		}

		if !counted && strings.EqualFold(command, "CLIENT") {
			counted = true

			s.eventsMu.Lock()
			s.shaken++
			s.eventsMu.Unlock()
		}

		if !slices.ContainsFunc([]string{"HELLO", "CLIENT", "PING"}, func(name string) bool {
			return strings.EqualFold(command, name)
		}) {
			if !probe {
				s.held <- struct{}{}
			}

			continue
		}

		_, err = conn.Write([]byte("-ERR unsupported\r\n"))
		if err != nil {
			return
		}
	}
}

// readCommand reads one command of the protocol of the store and returns its name, and whether one of its arguments
// holds the id that the start-up probe looks up.
func readCommand(reader *bufio.Reader) (string, bool, error) {
	header, err := reader.ReadString('\n')
	if err != nil {
		return "", false, fmt.Errorf("read a command: %w", err)
	}

	count, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(header, "*")))
	if err != nil {
		return "", false, fmt.Errorf("read the size of a command: %w", err)
	}

	var (
		name  string
		probe bool
	)

	for i := range count {
		sizeLine, readErr := reader.ReadString('\n')
		if readErr != nil {
			return "", false, fmt.Errorf("read an argument: %w", readErr)
		}

		size, convErr := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(sizeLine, "$")))
		if convErr != nil {
			return "", false, fmt.Errorf("read the size of an argument: %w", convErr)
		}

		arg := make([]byte, size+2)

		_, readErr = io.ReadFull(reader, arg)
		if readErr != nil {
			return "", false, fmt.Errorf("read an argument: %w", readErr)
		}

		if i == 0 {
			name = string(arg[:size])
		}

		probe = probe || strings.Contains(string(arg[:size]), redisproto.ProbeID)
	}

	return name, probe, nil
}

// connection is the line of the bootstrap file of a redis store at the address, with timeouts that no test reaches.
func (s *hungStore) connection() string {
	return "  audiences: {type: redis, addresses: [\"" + s.address + "\"], lookupTimeout: 1m, " +
		"timeouts: {connect: 1m, read: 1m, write: 1m}}\n"
}

// A client that disconnects while the store holds its lookup ends the wait of the evaluation, on every endpoint that
// evaluates: the lookup is counted as waiting (the caller left), not as a failure of the store, and the breaker stays
// closed.
func TestE2E_ClientDisconnectEndsTheSegmentLookups(t *testing.T) {
	t.Parallel()

	const flagBody = `{"context":{"targetingKey":"alice"}}`

	tests := []struct {
		name string
		path string
		body string
	}{
		{name: "OFREP single", path: pathOFREPOne + "dyn-flag", body: flagBody},
		{name: "OFREP bulk", path: pathOFREPBulk, body: flagBody},
		{
			name: "OFREP bulk with a flag list", path: pathOFREPBulk,
			body: `{"context":{"targetingKey":"alice","flagList":["dyn-flag"]}}`,
		},
		{
			name: "GOFF eval", path: "/v1/feature/dyn-flag/eval",
			body: `{"evaluationContext":{"key":"alice"},"defaultValue":false}`,
		},
		{name: "GOFF all flags", path: pathAllFlags, body: `{"evaluationContext":{"key":"alice"}}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newHungStore(t)
			rig := newV2With(t, &v2Options{
				connections: store.connection(), cold: true, extra: "segments:\n  resolver: {callTimeout: 1m}\n",
			})
			rig.flags[dynFlagsObject] = []byte(dynFlagsYAML)
			rig.segments = map[string][]byte{segObjectName: []byte(segDocGood)}
			rig.sets = []flagspec.FlagSet{{
				Name: setName, Sources: []string{flagsObject, dynFlagsObject}, SegmentSources: []string{segObjectName},
				APIKeys: []string{tenantKey},
			}}

			rig.publish(t)
			rig.poll(t)

			// a lookup is held by the store only when the relay has taken the store for reachable
			require.EventuallyWithT(t, func(collect *assert.CollectT) {
				info, code, err := tryInfo(t.Context(), rig)
				if !assert.NoError(collect, err) || !assert.Equal(collect, http.StatusOK, code) ||
					!assert.NotNil(collect, info) {
					return
				}

				if assert.Len(collect, info.SegmentStores, 1) {
					assert.Equal(collect, "connected", info.SegmentStores[0].State)
				}
			}, waitBound, time.Millisecond)

			store.awaitProbe(t)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			req, err := http.NewRequestWithContext(ctx, http.MethodPost, rig.url+tt.path, strings.NewReader(tt.body))
			require.NoError(t, err)

			req.Header = keyHeader(tenantKey)

			failed := make(chan error, 1)

			go func() {
				resp, doErr := rig.client.Do(req)
				if doErr == nil {
					doErr = resp.Body.Close()
				}

				failed <- doErr
			}()

			// the lookup is in the store, which holds it; a request that ends before it reaches the store is a failure
			select {
			case <-store.held:
			case doErr := <-failed:
				require.FailNow(t, "the request ended before the store lookup", "%v", doErr)
			case <-t.Context().Done():
				require.FailNow(t, "the test ended before the store lookup")
			}

			cancel()

			require.ErrorIs(t, <-failed, context.Canceled)

			require.EventuallyWithT(t, func(collect *assert.CollectT) {
				assertWaitingUnknown(collect, rig, 1)
			}, waitBound, time.Millisecond)

			failedCalls, _ := series(t, rig, "semaphore_segment_store_failed_calls_total", "", "")
			storeUnknown, _ := series(t, rig, "semaphore_segment_unknown_total", "reason", "store")
			open, _ := series(t, rig, "semaphore_segment_breaker_transitions_total", "to", "open")

			assert.InDelta(t, 0, failedCalls, 0, "a client that left is not a failure of the store")
			assert.InDelta(t, 0, storeUnknown, 0)
			assert.InDelta(t, 0, open, 0)
		})
	}
}

func evalOFREP(t *testing.T, rig *v2, flag, key string) evalBody {
	t.Helper()

	code, body := ofrepValue(t, rig, flag, key)
	require.Equal(t, http.StatusOK, code, string(body))

	var got evalBody

	require.NoError(t, json.Unmarshal(body, &got, jsonkit.Lenient()))

	return got
}

func evalClient(t *testing.T, rig *v2, flag, key string) (bool, map[string]any) {
	t.Helper()

	code, _, body := do(t, http.MethodPost, rig.url+"/v1/feature/"+flag+"/eval",
		`{"evaluationContext":{"targetingKey":"`+key+`"},"defaultValue":false}`, keyHeader(tenantKey))
	require.Equal(t, http.StatusOK, code, string(body))

	var got struct {
		Metadata  map[string]any `json:"metadata"`
		Cacheable bool           `json:"cacheable"`
	}

	require.NoError(t, json.Unmarshal(body, &got, jsonkit.Lenient()))

	return got.Cacheable, got.Metadata
}

func infoOf(t *testing.T, rig *v2) *model.ConfigInfo {
	t.Helper()

	info, code, err := tryInfo(t.Context(), rig)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, code)
	require.NotNil(t, info)

	return info
}

// tryInfo reads /info and returns its status code and config (nil when the body has none) and the error of the read,
// instead of failing a test: it is safe in a function that is polled.
func tryInfo(ctx context.Context, rig *v2) (_ *model.ConfigInfo, _ int, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rig.opsURL+"/info", http.NoBody)
	if err != nil {
		return nil, 0, fmt.Errorf("request: %w", err)
	}

	resp, err := rig.client.Do(req)
	if err != nil {
		return nil, 0, fmt.Errorf("info: %w", err)
	}

	defer func() {
		closeErr := resp.Body.Close()
		if closeErr != nil {
			err = errors.Join(err, fmt.Errorf("close: %w", closeErr))
		}
	}()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, resp.StatusCode, fmt.Errorf("read: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		return nil, resp.StatusCode, nil
	}

	var info model.InfoResponse

	err = json.Unmarshal(body, &info, jsonkit.Lenient())
	if err != nil {
		return nil, resp.StatusCode, fmt.Errorf("decode: %w", err)
	}

	return info.Config, resp.StatusCode, nil
}

func segmentsInfo(t *testing.T, cfg *model.ConfigInfo) (*model.SegmentCountsInfo, string) {
	t.Helper()

	counts, state := findSegments(cfg)
	require.NotNil(t, counts)

	return counts, state
}

// findSegments reads the segment counts of the flag set of the tests and the state of the segments object; counts is
// nil when the flag set has none.
func findSegments(cfg *model.ConfigInfo) (*model.SegmentCountsInfo, string) {
	var (
		counts *model.SegmentCountsInfo
		state  string
	)

	for i := range cfg.FlagSets {
		if cfg.FlagSets[i].Name == setName {
			counts = cfg.FlagSets[i].Segments
		}
	}

	for i := range cfg.Objects {
		if cfg.Objects[i].Kind == flagspec.KindSegments {
			state = cfg.Objects[i].State
		}
	}

	return counts, state
}

// A definition that names a connection the bootstrap file does not have is rejected alone: the document is applied
// with its other definitions on the first load, the flag set is served, the segment answers as a segment without a
// provider (not a member, NOT_CONFIGURED), /info counts it, and a document that is fixed is applied on the next poll
// without a restart. A flag that uses a dynamic segment is never cacheable, even when its own metadata says so; a flag
// with static segments only is as before; the flag configuration lists the segments of the flags that use some.
func TestE2E_DynamicDefinitionsAreCheckedAgainstTheConnections(t *testing.T) {
	t.Parallel()

	rig := newV2With(t, &v2Options{connections: deadConnection(t), cold: true})
	rig.flags[dynFlagsObject] = []byte(dynFlagsYAML)
	rig.segments = map[string][]byte{segObjectName: []byte(segDocMissing)}
	rig.sets = []flagspec.FlagSet{{
		Name: setName, Sources: []string{flagsObject, dynFlagsObject}, SegmentSources: []string{segObjectName},
		APIKeys: []string{tenantKey},
	}}

	rig.publish(t)
	rig.poll(t)

	// the definition that names a missing connection is rejected, the document is applied, the flag set is served
	cfg := infoOf(t, rig)
	counts, state := segmentsInfo(t, cfg)
	assert.Equal(t, string(flagruntime.ObjectOK), state)
	assert.Equal(t, model.SegmentCountsInfo{
		Static: 1, Dynamic: 1, DynamicStates: &model.DynamicStatesInfo{Valid: 0, Rejected: 1},
	}, *counts)

	for i := range cfg.FlagSets {
		if cfg.FlagSets[i].Name == setName {
			assert.Equal(t, "ready", cfg.FlagSets[i].State)
		}
	}

	assert.Equal(t, 1, dynamicSegmentGauge(t, rig, "rejected"))
	assert.Equal(t, 0, dynamicSegmentGauge(t, rig, "valid"))

	dyn := evalOFREP(t, rig, "dyn-flag", "carol")
	assert.False(t, dyn.Value)
	assert.Equal(t, "NOT_CONFIGURED", dyn.Metadata[flagruntime.MetadataSegmentStatus])

	static := evalOFREP(t, rig, "static-flag", "alice")
	assert.True(t, static.Value, "the static segment of the same document")

	assertNotCacheable(t, rig)

	assertFlagConfigurationSegments(t, rig, map[string]string{
		"dyn-flag":    `"segments":["audience"],"requiresServerEvaluation":true`,
		"static-flag": `"segments":["beta"],"requiresServerEvaluation":false`,
	}, "bool-flag")

	// the document is fixed: it is applied on the next poll, without a restart
	rig.segments[segObjectName] = []byte(segDocFixed)
	rig.publish(t)
	rig.poll(t)

	counts, state = segmentsInfo(t, infoOf(t, rig))
	assert.Equal(t, string(flagruntime.ObjectOK), state)
	assert.Equal(t, model.SegmentCountsInfo{
		Static: 1, Dynamic: 1, DynamicStates: &model.DynamicStatesInfo{Valid: 1, StoreError: 1},
	}, *counts)

	assert.Equal(t, 0, dynamicSegmentGauge(t, rig, "rejected"))
	assert.Equal(t, 1, dynamicSegmentGauge(t, rig, "valid"))

	code, body := ofrepValue(t, rig, "static-flag", "bob")
	require.Equal(t, http.StatusOK, code, string(body))
	assert.Contains(t, string(body), `"value":true`, "the new members of the fixed document")

	assertNotCacheable(t, rig)
}

// assertNotCacheable checks that the flag of the dynamic segment carries no cacheable key on the single, the bulk and
// the GOFF evaluation, whether or not the segment was reached, and that the flag with static segments only keeps its
// own metadata.
func assertNotCacheable(t *testing.T, rig *v2) {
	t.Helper()

	vip := evalOFREP(t, rig, "dyn-flag", "vip")
	assert.True(t, vip.Value)
	assert.NotContains(t, vip.Metadata, flagruntime.MetadataCacheable)
	assert.NotContains(t, vip.Metadata, flagruntime.LegacyMetadataCacheable)
	assert.Equal(t, "core", vip.Metadata["team"], "the other metadata of the flag stays")

	cacheable, metadata := evalClient(t, rig, "dyn-flag", "vip")
	assert.False(t, cacheable)
	assert.NotContains(t, metadata, flagruntime.MetadataCacheable)
	assert.NotContains(t, metadata, flagruntime.LegacyMetadataCacheable)

	code, _, body := do(t, http.MethodPost, rig.url+pathOFREPBulk,
		`{"context":{"targetingKey":"vip"}}`, keyHeader(tenantKey))
	require.Equal(t, http.StatusOK, code, string(body))

	var bulk struct {
		Flags []struct {
			Metadata map[string]any `json:"metadata"`
			Key      string         `json:"key"`
		} `json:"flags"`
	}

	require.NoError(t, json.Unmarshal(body, &bulk, jsonkit.Lenient()))

	seen := 0

	for _, flag := range bulk.Flags {
		if flag.Key == "dyn-flag" {
			seen++

			assert.NotContains(t, flag.Metadata, flagruntime.MetadataCacheable)
			assert.NotContains(t, flag.Metadata, flagruntime.LegacyMetadataCacheable)
			assert.Equal(t, "core", flag.Metadata["team"])
		}
	}

	assert.Equal(t, 1, seen)

	// a flag that uses no segment is cacheable as before
	assert.Contains(t, evalOFREP(t, rig, "bool-flag", "user-1").Metadata, flagruntime.LegacyMetadataCacheable)
}

func assertFlagConfigurationSegments(t *testing.T, rig *v2, want map[string]string, without string) {
	t.Helper()

	code, _, body := do(t, http.MethodPost, rig.url+pathConfig, `{}`, keyHeader(tenantKey))
	require.Equal(t, http.StatusOK, code, string(body))

	var got struct {
		Flags map[string]jsontext.Value `json:"flags"`
	}

	require.NoError(t, json.Unmarshal(body, &got, jsonkit.Lenient()))

	for flag, fragment := range want {
		require.Contains(t, got.Flags, flag)
		assert.Contains(t, string(got.Flags[flag]), fragment, flag)
	}

	require.Contains(t, got.Flags, without)
	assert.NotContains(t, string(got.Flags[without]), "segments", "a flag that uses no segment has no field")
	assert.NotContains(t, string(got.Flags[without]), "requiresServerEvaluation")
}

// dynamicSegmentGauge reads the count of dynamic segment definitions of a state from the metrics of the relay.
func dynamicSegmentGauge(t *testing.T, rig *v2, state string) int {
	t.Helper()

	families, err := rig.metrics.Registry.Gather()
	require.NoError(t, err)

	for _, family := range families {
		if family.GetName() != "semaphore_resource_count" {
			continue
		}

		for _, metric := range family.GetMetric() {
			labels := map[string]string{}
			for _, label := range metric.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}

			if labels["kind"] == "dynamicSegment" && labels["state"] == state {
				return int(metric.GetGauge().GetValue())
			}
		}
	}

	require.FailNow(t, "the series of the dynamic segments is missing", state)

	return 0
}

// assertWaitingUnknown asserts the count of the evaluations that ended unknown because their request left.
func assertWaitingUnknown(collect *assert.CollectT, rig *v2, want float64) {
	waiting, _, err := trySeries(rig, "semaphore_segment_unknown_total", "reason", "waiting")
	if assert.NoError(collect, err) {
		assert.InDelta(collect, want, waiting, 0, "the evaluation left with its request")
	}
}
