package stream_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service/stream"
)

// collect reads the events up to the sentinel, which is published last: everything queued for the client is before it.
func collect(t *testing.T, svc *stream.SSEServiceImpl, events <-chan wireEvent) []string {
	t.Helper()

	require.NoError(t, svc.BroadcastConfigChange(resumeStream, stream.ConfigIdentity{ETag: etagSentinel}))

	var ids []string

	for {
		got := nextEvent(t, events)
		require.Equal(t, "message", got.event)

		if got.id == etagSentinel {
			return ids
		}

		ids = append(ids, got.id)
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

			svc := stream.NewSSEService()
			t.Cleanup(svc.Close)

			for _, id := range tt.before {
				require.NoError(t, svc.BroadcastConfigChange(resumeStream, stream.ConfigIdentity{ETag: id}))
			}

			state := func() (stream.ConfigIdentity, error) { return stream.ConfigIdentity{ETag: tt.seen}, nil }

			events := openResume(t, svc, state, tt.lastID)
			awaitConnected(t, events)

			for _, id := range tt.live {
				require.NoError(t, svc.BroadcastConfigChange(resumeStream, stream.ConfigIdentity{ETag: id}))
			}

			assert.Equal(t, tt.want, collect(t, svc, events))
		})
	}
}

const (
	lastEventIDKey = "Last-Event-Id"
	etagA          = "aaa1"
	etagB          = "bbb2"
)

// serveOnce serves one request on a service of its own and returns the response when the handler ends: the request
// is over as soon as the client is subscribed, the comparison and the catch-up do not depend on it.
func serveOnce(t *testing.T, current string, header http.Header, query string) *httptest.ResponseRecorder {
	t.Helper()

	svc := stream.NewSSEService()
	defer svc.Close()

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
