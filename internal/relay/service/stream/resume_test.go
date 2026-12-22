package stream_test

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	resumeStream  = "tenant"
	resumeWait    = 30 * time.Second
	etagCurrent   = "1a2b3c"
	etagMoved     = "4d5e6f"
	etagSentinel  = "5e47e1"
	etagLongBound = 200
)

const (
	lastEventIDKey = "Last-Event-Id"
	etagA          = "aaa1"
	etagB          = "bbb2"
)

// errSecretLookup is a failed lookup whose text names a key: it must never reach the log.
var errSecretLookup = errors.New("no flag set for secret-key")

// wireEvent is what an EventSource reports: a dispatched event, or a comment (which carries no id).
type wireEvent struct {
	id, event, data, comment string
}

// syncBuffer is a log sink that the stream goroutines and the test share.
type syncBuffer struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

// splitLines splits at CRLF, LF or a lone CR, the three line endings of the SSE specification.
func splitLines(data []byte, atEOF bool) (int, []byte, error) {
	for i, c := range data {
		switch c {
		case '\n':
			return i + 1, data[:i], nil
		case '\r':
			if i+1 == len(data) && !atEOF {
				return 0, nil, nil // a LF may follow: ask for more
			}

			if i+1 < len(data) && data[i+1] == '\n' {
				return i + 2, data[:i], nil
			}

			return i + 1, data[:i], nil
		}
	}

	if atEOF && len(data) > 0 {
		return len(data), data, nil
	}

	return 0, nil, nil
}

// readWire parses a stream the way the SSE specification says: fields split at the first colon, one leading space
// removed, comments ignored by the event loop (reported here), an id with a NUL ignored, the last event id kept for
// the events that follow, a leading byte order mark dropped, the lines of a multi-line data joined with LF, an event
// dispatched on a blank line when its data buffer is not empty.
func readWire(body *bufio.Scanner, out chan<- wireEvent) {
	defer close(out)

	var event, data, lastID string

	hasData, first := false, true

	body.Split(splitLines)

	for body.Scan() {
		line := body.Text()
		if first {
			line, first = strings.TrimPrefix(line, "\ufeff"), false
		}

		switch {
		case line == "":
			if hasData {
				out <- wireEvent{id: lastID, event: cmp.Or(event, "message"), data: data}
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
				if hasData {
					data += "\n"
				}

				data, hasData = data+value, true
			case "id":
				if !strings.ContainsRune(value, 0) {
					lastID = value
				}
			}
		}
	}
}

// openResume serves the stream of resumeStream whose state is reported by state, and connects with lastID.
func openResume(
	t *testing.T, svc *stream.SSEBroker, state stream.State, lastID string,
) <-chan wireEvent {
	t.Helper()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		svc.ServeHTTP(w, r.WithContext(stream.ContextWithState(r.Context(), state)))
	}))
	t.Cleanup(srv.Close)

	// the one bound of every wait on the stream: when the deadline passes the read of the body fails, the channel
	// closes and the wait reports "the stream ended"
	ctx, cancel := context.WithTimeout(t.Context(), resumeWait)
	t.Cleanup(cancel)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"?stream="+resumeStream, http.NoBody)
	require.NoError(t, err)

	if lastID != "" {
		req.Header.Set("Last-Event-ID", lastID)
	}

	resp, err := testclient.New(t).Do(req)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = resp.Body.Close() })

	events := make(chan wireEvent, 16)

	go readWire(bufio.NewScanner(resp.Body), events)

	return events
}

// nextEvent waits for the next event, skipping comments.
func nextEvent(t *testing.T, events <-chan wireEvent) wireEvent {
	t.Helper()

	for {
		got, ok := <-events
		require.True(t, ok, "the stream ended before an event")

		if got.comment == "" {
			return got
		}
	}
}

// awaitConnected waits for the connection comment: the client is subscribed and its resumption was decided.
func awaitConnected(t *testing.T, events <-chan wireEvent) {
	t.Helper()

	got, ok := <-events
	require.True(t, ok, "the stream ended before the connection comment")
	require.Equal(t, "connected", got.comment)
}

func TestBehind(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name, lastID, current string
		want                  bool
	}{
		{name: "same configuration", lastID: etagCurrent, current: etagCurrent, want: false},
		{name: "older configuration", lastID: etagMoved, current: etagCurrent, want: true},
		{name: "empty id", lastID: "", current: etagCurrent, want: true},
		{name: "no current configuration", lastID: etagCurrent, current: "", want: true},
		{name: "legacy timestamp id", lastID: "1764412800000000000", current: etagCurrent, want: true},
		{name: "text with a NUL", lastID: "1a\x002b", current: "1a\x002b", want: true},
		{
			name: "over the bound", lastID: strings.Repeat("a", etagLongBound),
			current: strings.Repeat("a", etagLongBound), want: true,
		},
		{
			name: "at the bound", lastID: strings.Repeat("a", stream.MaxLastEventIDLength),
			current: strings.Repeat("a", stream.MaxLastEventIDLength), want: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, stream.Behind(tt.lastID, tt.current))
		})
	}
}

// idsUntilSentinel returns the ids of the events up to the sentinel, which ends the list.
func idsUntilSentinel(t *testing.T, events <-chan wireEvent) []string {
	t.Helper()

	var gotIDs []string

	for {
		got := nextEvent(t, events)
		require.Equal(t, "message", got.event)

		if got.id == etagSentinel {
			return gotIDs
		}

		gotIDs = append(gotIDs, got.id)
	}
}

func TestSSEService_Resume(t *testing.T) {
	t.Parallel()

	// during runs inside the comparison, after the client is subscribed: a change that lands in the gap.
	type seam struct {
		during func(svc *stream.SSEBroker)
		// seen is what the comparison reads
		seen string
	}

	moved := func(svc *stream.SSEBroker) {
		assert.NoError(t, svc.BroadcastConfigChange(resumeStream, stream.ConfigIdentity{ETag: etagMoved}))
	}
	current := func(svc *stream.SSEBroker) {
		assert.NoError(t, svc.BroadcastConfigChange(resumeStream, stream.ConfigIdentity{ETag: etagCurrent}))
	}

	tests := []struct {
		seam    seam
		name    string
		lastID  string
		wantIDs []string
		unknown bool
		// noVersions is a state with nothing to compare, which is not a failure.
		noVersions bool
	}{
		{name: "no header: no event", lastID: "", seam: seam{seen: etagCurrent}, wantIDs: nil},
		{name: "up to date: no event", lastID: etagCurrent, seam: seam{seen: etagCurrent}, wantIDs: nil},
		{
			name: "behind: one event with the current id", lastID: etagMoved, seam: seam{seen: etagCurrent},
			wantIDs: []string{etagCurrent},
		},
		{
			name: "malformed id is behind", lastID: "not an id!", seam: seam{seen: etagCurrent},
			wantIDs: []string{etagCurrent},
		},
		{
			name: "over-long id is behind", lastID: strings.Repeat("a", etagLongBound), seam: seam{seen: etagCurrent},
			wantIDs: []string{etagCurrent},
		},
		{
			name: "legacy timestamp id is behind", lastID: "1764412800000000000", seam: seam{seen: etagCurrent},
			wantIDs: []string{etagCurrent},
		},
		{name: "state that can not be read: no event, counted", lastID: etagMoved, unknown: true, wantIDs: nil},
		{name: "flag set without versions: no event, not counted", lastID: etagMoved, noVersions: true, wantIDs: nil},
		{
			name: "change before the comparison, client behind: one event", lastID: etagMoved,
			seam:    seam{during: current, seen: etagCurrent},
			wantIDs: []string{etagCurrent},
		},
		{
			name: "change before the comparison, client up to date: one event", lastID: etagCurrent,
			seam:    seam{during: moved, seen: etagMoved},
			wantIDs: []string{etagMoved},
		},
		// "a change queued but not seen by the comparison is delivered live" is not a row of this table: the sentinel
		// is a newer event, and a queued one that the writer has not taken yet is superseded by it (the client is told
		// of the newest). The row is in TestSSEServiceTellsTheClientOfTheNewestSwapWhateverTheMomentItLandsIn, where the
		// writer is idle when the client reads.
		{
			name: "notification of the state the client has is redundant", lastID: etagCurrent,
			seam:    seam{during: current, seen: etagCurrent},
			wantIDs: nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var logs syncBuffer

			limiter := stream.NewLimiter()
			svc := stream.NewSSEBroker(
				stream.WithLimiter(limiter), stream.WithLogger(slog.New(slog.NewTextHandler(&logs, nil))),
			)

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = svc.Close(context.Background()) })

			state := func() (stream.ConfigIdentity, error) {
				if tt.seam.during != nil {
					tt.seam.during(svc)
				}

				if tt.noVersions {
					return stream.ConfigIdentity{}, stream.ErrNoConfig
				}

				if tt.unknown {
					return stream.ConfigIdentity{}, errSecretLookup
				}

				return stream.ConfigIdentity{ETag: tt.seam.seen}, nil
			}

			events := openResume(t, svc, state, tt.lastID)
			awaitConnected(t, events)

			// the sentinel ends the list: everything that was queued for the client comes before it
			require.NoError(t, svc.BroadcastConfigChange(resumeStream, stream.ConfigIdentity{ETag: etagSentinel}))

			assert.Equal(t, tt.wantIDs, idsUntilSentinel(t, events))

			// the failure is counted and logged once, and the line has neither the error nor a key
			wantErrors := uint64(0)
			if tt.unknown {
				wantErrors = 1
			}

			assert.Equal(t, wantErrors, limiter.Stats().ResumeStateErrors)
			assert.Equal(t, int(wantErrors), strings.Count(logs.String(), "level=WARN"))
			assert.NotContains(t, logs.String(), "secret-key")
			assert.NotContains(t, logs.String(), resumeStream)
		})
	}
}

func TestSSEService_ResumeStateErrorLogIsPaced(t *testing.T) {
	t.Parallel()

	var (
		logs syncBuffer
		tick atomic.Int64
	)

	// the write deadlines come from the same clock, so it starts at the real time and only moves forward
	//idioms:allow wallclock: measures real wall-clock elapsed duration
	start := time.Now()
	now := func() time.Time { return start.Add(time.Duration(tick.Load())) }
	limiter := stream.NewLimiter()
	svc := stream.NewSSEBroker(
		stream.WithLimiter(limiter), stream.WithClock(now),
		stream.WithLogger(slog.New(slog.NewTextHandler(&logs, nil))),
	)

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = svc.Close(context.Background()) })

	failing := func() (stream.ConfigIdentity, error) { return stream.ConfigIdentity{}, errSecretLookup }

	resumeFailing := func() {
		awaitConnected(t, openResume(t, svc, failing, etagMoved))
	}

	// three failures within the minute: all are counted, the first one writes the line
	resumeFailing()

	tick.Store(int64(30 * time.Second))
	resumeFailing()
	resumeFailing()

	assert.Equal(t, uint64(3), limiter.Stats().ResumeStateErrors)
	assert.Equal(t, 1, strings.Count(logs.String(), "level=WARN"))
	assert.Contains(t, logs.String(), "failed=1")

	// the minute has passed: one more line, for the two failures since the first one and this one
	tick.Store(int64(time.Minute))
	resumeFailing()

	assert.Equal(t, uint64(4), limiter.Stats().ResumeStateErrors)
	assert.Equal(t, 2, strings.Count(logs.String(), "level=WARN"))
	assert.Contains(t, logs.String(), "failed=3")
	assert.NotContains(t, logs.String(), "secret-key")
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	got, err := b.buf.Write(p)
	if err != nil {
		return got, fmt.Errorf("write: %w", err)
	}

	return got, nil
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.String()
}

func TestSSEService_EventIDs(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		wantID string
		config stream.ConfigIdentity
	}{
		{name: "the id is the ETag", config: stream.ConfigIdentity{ETag: etagCurrent}, wantID: etagCurrent},
		{
			name: "the date does not change the id",
			config: stream.ConfigIdentity{
				ETag:       etagCurrent,
				ModifiedAt: time.Unix(1_700_000_000, 0),
			},
			wantID: etagCurrent,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewSSEBroker(stream.WithSSEHeartbeatInterval(time.Millisecond))

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = svc.Close(context.Background()) })

			events := openResume(t, svc, nil, "")
			awaitConnected(t, events)

			// a heartbeat is a comment: it has no id and does not change the id of the next event
			got, ok := <-events
			require.True(t, ok, "the stream ended before a heartbeat")
			assert.Equal(t, wireEvent{comment: "heartbeat"}, got)

			require.NoError(t, svc.BroadcastConfigChange(resumeStream, tt.config))

			event := nextEvent(t, events)
			assert.Equal(t, tt.wantID, event.id)
			assert.Contains(t, event.data, `"etag":"`+tt.config.ETag+`"`)
		})
	}
}

// The comparison drops the live event that repeats the id the client has, once. A configuration that goes back to an
// earlier state is a real change: the client is told.
func TestSSEService_ResumeConfigurationThatGoesBack(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// before are the changes published before the client connects: the stream does not replay them
		before []string
		lastID string
		// seen is the state the comparison reads
		seen string
		// live are the changes published once the client is connected
		live []string
		want []string
	}{
		{
			name: "A to B to A, the client holds A and learns of both", lastID: etagA,
			seen: etagA,
			live: []string{etagB, etagA},
			want: []string{etagB, etagA},
		},
		{
			name: "A to B to A, the client was told B: B is redundant, A is not", lastID: etagA,
			seen: etagB,
			live: []string{etagB, etagA},
			want: []string{etagB, etagA},
		},
		{
			name: "a client that holds the current state hears nothing of a repeat", lastID: etagA,
			seen: etagA,
			live: []string{etagA},
		},
		{
			name: "the repeat is dropped once", lastID: etagA,
			seen: etagA,
			live: []string{etagA, etagA},
			want: []string{etagA},
		},
		{
			name: "the live event of an older state is delivered", lastID: etagA,
			seen: etagB,
			live: []string{etagA, etagB},
			want: []string{etagB, etagA, etagB},
		},
		{
			name: "change before the connection, client behind: one event", before: []string{etagB},
			lastID: etagA,
			seen:   etagB,
			want:   []string{etagB},
		},
		{
			name: "change before the connection, client up to date: one event", before: []string{etagB},
			lastID: etagB,
			seen:   etagB,
		},
		{
			name: "change before and back, client holds the current state: nothing", before: []string{etagB, etagA},
			lastID: etagA,
			seen:   etagA,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				svc := stream.NewSSEBroker()

				//nolint:errcheck // best-effort cleanup in test teardown
				t.Cleanup(func() { _ = svc.Close(context.Background()) })

				for _, id := range tt.before {
					require.NoError(t, svc.BroadcastConfigChange(resumeStream, stream.ConfigIdentity{ETag: id}))
				}

				state := func() (stream.ConfigIdentity, error) { return stream.ConfigIdentity{ETag: tt.seen}, nil }

				client := bubbleClient(t, svc, resumeStream, state, tt.lastID)

				got := append([]string(nil), client.ids()...)

				// each change is read before the next one is published: none replaces another
				for _, id := range tt.live {
					require.NoError(t, svc.BroadcastConfigChange(resumeStream, stream.ConfigIdentity{ETag: id}))
					synctest.Wait()

					got = append(got, client.ids()...)
				}

				assert.Equal(t, tt.want, got)
			})
		})
	}
}

// serveOnce serves one request on a service of its own and returns the response when the handler ends: the request
// is over as soon as the client is subscribed, the comparison and the catch-up do not depend on it.
func serveOnce(t *testing.T, current string, header http.Header, query string) *httptest.ResponseRecorder {
	t.Helper()

	svc := stream.NewSSEBroker()
	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = svc.Close(context.Background()) }()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	svc.SetOnSubscribe(func(string) { cancel() })

	state := func() (stream.ConfigIdentity, error) { return stream.ConfigIdentity{ETag: current}, nil }

	req := httptest.NewRequestWithContext(
		stream.ContextWithState(ctx, state), http.MethodGet, "/?stream="+resumeStream+query, http.NoBody,
	)
	req.Header = header

	rec := httptest.NewRecorder()
	svc.ServeHTTP(rec, req)

	return rec
}

func TestSSEService_ResumeWithTheHeadersOfAnyShape(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		header http.Header
		query  string
		want   int
	}{
		{name: "no id", header: http.Header{}, want: 0},
		{name: "the current id", header: http.Header{lastEventIDKey: {etagCurrent}}, want: 0},
		{name: "two headers, the first is current", header: http.Header{lastEventIDKey: {etagCurrent, "x"}}, want: 0},
		{name: "two headers, the first is behind", header: http.Header{lastEventIDKey: {"x", etagCurrent}}, want: 1},
		{name: "a lowercase name", header: http.Header{"last-event-id": {"x"}}, want: 0},
		{name: "a query parameter is not the header", header: http.Header{}, query: "&lastEventId=x", want: 0},
		{name: "a number", header: http.Header{lastEventIDKey: {"12"}}, want: 1},
		{name: "control characters", header: http.Header{lastEventIDKey: {"a\r\nb\x00\x1b"}}, want: 1},
		{name: "quoted", header: http.Header{lastEventIDKey: {`"` + etagCurrent + `"`}}, want: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rec := serveOnce(t, etagCurrent, tt.header, tt.query)

			assert.Equal(t, http.StatusOK, rec.Code)
			assert.Equal(t, tt.want, strings.Count(rec.Body.String(), "\nid: "), "events in %q", rec.Body.String())
		})
	}
}

func FuzzSSEServiceLastEventID(f *testing.F) {
	for _, seed := range []string{"", etagCurrent, "x", "12", "\x00", "a\nb", strings.Repeat("a", 129), `W/"1a"`} {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, lastID string) {
		rec := serveOnce(t, etagCurrent, http.Header{lastEventIDKey: {lastID}}, "")

		require.Equal(t, http.StatusOK, rec.Code)

		events := strings.Count(rec.Body.String(), "\nid: ")
		if lastID == "" || lastID == etagCurrent {
			assert.Zero(t, events)

			return
		}

		assert.Equal(t, 1, events)
	})
}
