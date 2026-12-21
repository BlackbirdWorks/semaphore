//go:build docker

package polling_test

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/s3store"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

// switchedS3 is a proxy in front of the emulator that answers 403 with an S3 error code while denied is set, and
// forwards every request while it is not: the credentials or the bucket policy of the emulator side changed.
type switchedS3 struct {
	// refusals gets a signal for each request that was refused (full: the signal is dropped).
	refusals chan struct{}
	url      string
	denied   atomic.Bool
}

// logSink is a log handler target that keeps the text of the lines.
type logSink struct {
	lines []string
	mu    sync.Mutex
}

func startSwitchedS3(t *testing.T, target, code string) *switchedS3 {
	t.Helper()

	upstream, err := url.Parse(target)
	require.NoError(t, err)

	wire := &switchedS3{refusals: make(chan struct{}, 16)}
	proxy := httputil.NewSingleHostReverseProxy(upstream)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if wire.denied.Load() {
			select {
			case wire.refusals <- struct{}{}:
			default:
			}

			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusForbidden)
			//nolint:errcheck // best-effort write in test handler or fake
			_, _ = w.Write([]byte("<Error><Code>" + code + "</Code><Message>refused</Message></Error>"))

			return
		}

		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)

	wire.url = srv.URL

	return wire
}

func (l *logSink) Write(line []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.lines = append(l.lines, string(line))

	return len(line), nil
}

func (l *logSink) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return slices.Clone(l.lines)
}

// next returns the next event of the stream, or fails the test when the run ended or the safety bound passed.
func next(ctx context.Context, t *testing.T, events <-chan flagsource.Event) flagsource.Event {
	t.Helper()

	select {
	case ev := <-events:
		return ev
	case <-ctx.Done():
		require.FailNow(t, "no event before the bound", ctx.Err().Error())
	}

	return flagsource.Event{}
}

// A source whose credentials S3 refuses (403) at start keeps polling: when the refusal ends, the next pass of the same
// running source loads the flag set, with no restart. While it lasts the source reports a place it could not list
// (never a set) and its stats carry the failure; the log has one warn line for the refusal, not one per pass, and one
// info line when the source recovers. No log line carries the credentials.
func TestSource_Run_S3RefusedThenAcceptedLoadsAtTheNextPass(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		code string
	}{
		{name: "AccessDenied", code: "AccessDenied"},
		{name: "InvalidAccessKeyId", code: "InvalidAccessKeyId"},
		{name: "SignatureDoesNotMatch", code: "SignatureDoesNotMatch"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := gopherstack.Connect(t)
			bucket := srv.CreateBucket(t, "denied")

			srv.PutObject(t, bucket, setsPrefix+"a.yaml", []byte(setA))
			srv.PutObject(t, bucket, fileA, []byte(flagFile(1)))

			wire := startSwitchedS3(t, srv.Endpoint, tt.code)
			wire.denied.Store(true)

			fac := connection.New()
			require.NoError(t, fac.Replace(map[string]connection.Spec{connCtl: s3Spec(wire.url, bucket)}))

			store := s3store.New(fac, connCtl, bucket)
			sink := &logSink{}

			src, err := polling.New(&polling.Config{
				Backends:     map[string]polling.Backend{connCtl: {Store: store, Lister: store}},
				Sources:      []polling.SourceSpec{{Connection: connCtl, Prefix: setsPrefix}},
				PollInterval: polling.MinPollInterval,
				Logger:       slog.New(slog.NewTextHandler(sink, &slog.HandlerOptions{Level: slog.LevelInfo})),
			})
			require.NoError(t, err)

			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()

			events := make(chan flagsource.Event, 64)
			done := make(chan error, 1)

			go func() { done <- src.Run(ctx, events) }()

			// the first pass ends with the place not listed, never a set; a repeated failure sends no other event
			first := next(ctx, t, events)
			require.Equal(t, flagsource.KindPass, first.Kind)
			require.Len(t, first.Incomplete, 1)

			// and the source asks again by itself: three refused requests are three passes
			for range 3 {
				select {
				case <-wire.refusals:
				case <-ctx.Done():
					require.FailNow(t, "the source did not ask again", ctx.Err().Error())
				}
			}

			assert.Contains(t, src.Stats().LastError, "denied")

			wire.denied.Store(false)

			assert.Equal(t, setA, string(untilSet(ctx, t, events).Bytes))

			// the pass that loaded the set ends, and the next one is clean: the failure and its line are cleared
			untilPasses(ctx, t, events, 2)

			assert.Empty(t, src.Stats().LastError)

			cancel()
			require.NoError(t, <-done)

			failed, recovered := countLines(t, sink.snapshot())

			assert.Equal(t, 1, failed, "one warn line for the refusal, not one per pass")
			assert.Equal(t, 1, recovered, "one info line when it recovers")
		})
	}
}

// untilSet reads events until the flag set arrives; a set that is unreadable fails the test.
func untilSet(ctx context.Context, t *testing.T, events <-chan flagsource.Event) flagsource.Event {
	t.Helper()

	for {
		ev := next(ctx, t, events)
		require.NotEqual(t, flagsource.KindUnreadable, ev.Kind)

		if ev.Kind == flagsource.KindSet {
			return ev
		}
	}
}

// untilPasses reads events until count passes have ended.
func untilPasses(ctx context.Context, t *testing.T, events <-chan flagsource.Event, count int) {
	t.Helper()

	for ended := 0; ended < count; {
		if next(ctx, t, events).Kind == flagsource.KindPass {
			ended++
		}
	}
}

// countLines counts the warn lines of a failed pass and the info lines of a recovery, and checks that no line carries
// a credential.
func countLines(t *testing.T, lines []string) (int, int) {
	t.Helper()

	var failed, recovered int

	for _, line := range lines {
		assert.NotContains(t, line, gopherstack.AccessKey)
		assert.NotContains(t, line, gopherstack.SecretKey)

		switch {
		case strings.Contains(line, "the pass failed"):
			failed++
		case strings.Contains(line, "flag source recovered"):
			recovered++
		}
	}

	return failed, recovered
}
