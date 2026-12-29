package resolver_test

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

// capped is a resolver behind a gate, over a store that holds every call until the test lets it go.
type capped struct {
	res     *resolver.Resolver
	store   *fakeStore
	elapsed *atomic.Int64
}

// stuckWriter is a log sink that does not return from the write of one kind of line until the test lets it.
type stuckWriter struct {
	entered, release chan struct{}
	stuck            string
}

// askedStore runs asked when the resolver asks for the reconnects of the store, which it does only for an open
// breaker: the instant at which a registration asks that breaker.
type askedStore struct {
	*fakeStore

	asked func()
}

// stuckExists is a store whose check of whether segments are loaded does not end until the test lets it.
type stuckExists struct {
	*fakeStore

	asked, release chan struct{}
}

func newCapped(t *testing.T, gate *resolver.Gate, seg *resolver.SegmentOptions) *capped {
	t.Helper()

	store := betaStore()
	store.gate, store.entered = make(chan struct{}, 8), make(chan struct{}, 8)
	elapsed := &atomic.Int64{}
	seg.NoCache = true

	return &capped{
		store: store, elapsed: elapsed,
		res: newResolver(t, store, &resolver.Options{
			Gate: gate, Default: *seg,
			Now: func() time.Time { return time.Unix(0, elapsed.Load()).UTC() },
		}),
	}
}

// begin starts a call that stays at the store, and returns the function that ends it.
func (c *capped) begin(ctx context.Context, t *testing.T, id string) func() error {
	t.Helper()

	lookups := []segment.Lookup{lk(segBeta, id)}
	flight, err := c.res.Begin(ctx, lookups)
	require.NoError(t, err)
	require.NotNil(t, flight, "the call waits for the store")
	<-c.store.entered

	return func() error {
		c.store.gate <- struct{}{}

		return flight.Wait(ctx)
	}
}

// The cap of a connection: a call over it does not wait and is not sent; unset and 0 are no cap.
func TestGate_Limit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		limit     int
		wantOver  bool
		wantCalls int
	}{
		{name: "zero is no cap", limit: 0, wantCalls: 2},
		{name: "a negative limit is no cap", limit: -1, wantCalls: 2},
		{name: "under the cap", limit: 2, wantCalls: 2},
		{name: "over the cap", limit: 1, wantOver: true, wantCalls: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newCapped(t, resolver.NewGate("audiences", tt.limit), &resolver.SegmentOptions{BreakerFailures: 1})
			first := rig.begin(t.Context(), t, idAlice)
			second := []segment.Lookup{lk(segBeta, "bob")}

			if tt.wantOver {
				var note resolver.RefusalNote

				for range 3 {
					err := rig.res.Contains(resolver.WithRefusalNote(t.Context(), &note), second)
					require.ErrorIs(t, err, resolver.ErrOverLimit)
					assert.Equal(t, segment.Unknown, second[0].State)
				}

				connection, limit, ok := note.Limit()
				assert.True(t, ok)
				assert.Equal(t, "audiences", connection)
				assert.Equal(t, 1, limit)

				_, broke := note.Refusal()
				assert.False(t, broke, "a refusal of the cap counts for no breaker")
				assert.Equal(t, resolver.BreakerClosed, rig.res.Status().Segments[segBeta].Breaker)
				require.NoError(t, first())
			} else {
				end := rig.begin(t.Context(), t, "bob")

				// either parked call may take either token: both calls get one before the test waits for one of them
				rig.store.gate <- struct{}{}

				require.NoError(t, first())
				require.NoError(t, end())
			}

			assert.Len(t, rig.store.callList(), tt.wantCalls)

			// the place is free again, and a refusal was not cached
			require.NoError(t, rig.begin(t.Context(), t, "carol")())
		})
	}
}

// The places are of the calls: a lookup that joins a call takes none, one call with several lookups takes one, and the
// resolvers of one gate share them.
func TestGate_Places(t *testing.T) {
	t.Parallel()

	tests := []struct {
		run  func(t *testing.T, rig, other *capped, first func() error)
		name string
	}{
		{
			name: "a lookup that shares a running call",
			run: func(t *testing.T, rig, _ *capped, first func() error) {
				t.Helper()

				lookups := []segment.Lookup{lk(segBeta, idAlice)}
				joined, err := rig.res.Begin(t.Context(), lookups)
				require.NoError(t, err)
				require.NoError(t, first())
				require.NoError(t, joined.Wait(t.Context()))
				assert.Equal(t, segment.Member, lookups[0].State)
				assert.Len(t, rig.store.callList(), 1)
			},
		},
		{
			name: "the resolver of another flag set",
			run: func(t *testing.T, _, other *capped, first func() error) {
				t.Helper()

				err := other.res.Contains(t.Context(), []segment.Lookup{lk(segBeta, "bob")})
				require.ErrorIs(t, err, resolver.ErrOverLimit)
				require.NoError(t, first())
				assert.Empty(t, other.store.callList())
			},
		},
		{
			name: "one call of two lookups takes one place",
			run: func(t *testing.T, rig, _ *capped, first func() error) {
				t.Helper()

				require.NoError(t, first())

				lookups := []segment.Lookup{lk(segBeta, "bob"), lk(segBeta, "carol")}

				rig.store.gate <- struct{}{}

				require.NoError(t, rig.res.Contains(t.Context(), lookups))
				assert.Len(t, rig.store.callList(), 2, "one round trip for both")
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			gate := resolver.NewGate("audiences", 1)
			rig := newCapped(t, gate, &resolver.SegmentOptions{})
			other := newCapped(t, gate, &resolver.SegmentOptions{})

			tt.run(t, rig, other, rig.begin(t.Context(), t, idAlice))
		})
	}
}

// A full cap spends no probe: an open breaker refuses as before, and one whose probe is due stays open.
func TestGate_FullCapTakesNoProbe(t *testing.T) {
	t.Parallel()

	gate := resolver.NewGate("audiences", 1)
	rig := newCapped(t, gate, &resolver.SegmentOptions{BreakerFailures: 1, BreakerCooldown: time.Second})
	holder := newCapped(t, gate, &resolver.SegmentOptions{})

	rig.store.fail = errStore
	require.ErrorIs(t, rig.begin(t.Context(), t, idAlice)(), errStore)

	rig.store.fail = nil
	end := holder.begin(t.Context(), t, idAlice)
	ask := func() error { return rig.res.Contains(t.Context(), []segment.Lookup{lk(segBeta, "bob")}) }

	require.ErrorIs(t, ask(), resolver.ErrCircuitOpen, "open: the breaker refuses, not the cap")

	rig.elapsed.Store(int64(2 * time.Second))
	require.ErrorIs(t, ask(), resolver.ErrOverLimit)
	assert.Equal(t, resolver.BreakerOpen, rig.res.Status().Segments[segBeta].Breaker)

	require.NoError(t, end())
	require.NoError(t, rig.begin(t.Context(), t, "bob")(), "the probe")
	assert.Equal(t, resolver.BreakerClosed, rig.res.Status().Segments[segBeta].Breaker)
}

// One warning when the refusals begin, one information line when a call starts a quiet period after the last one, and
// no line for each request.
func TestGate_Lines(t *testing.T) {
	t.Parallel()

	const (
		over  = "level=WARN msg=\"segment lookups are over the concurrency limit of the connection"
		again = "level=INFO msg=\"segment lookups are within the concurrency limit of the connection again"
	)

	var lines lineBuffer

	ctx := logctx.With(t.Context(), slog.New(slog.NewTextHandler(&lines, nil)))
	rig := newCapped(t, resolver.NewGate("audiences", 1), &resolver.SegmentOptions{})

	overload := func() {
		first := rig.begin(ctx, t, idAlice)

		for range 2 {
			require.ErrorIs(t,
				rig.res.Contains(ctx, []segment.Lookup{lk(segBeta, "bob")}), resolver.ErrOverLimit)
		}

		require.NoError(t, first())
	}

	for range 3 {
		overload()
		rig.elapsed.Add(int64(9 * time.Second))
	}

	assert.Equal(t, 1, strings.Count(lines.String(), over))
	assert.Contains(t, lines.String(), "connection=audiences limit=1")
	assert.Zero(t, strings.Count(lines.String(), again), "the refusals go on")

	rig.elapsed.Add(int64(time.Second))
	require.NoError(t, rig.begin(ctx, t, "carol")())
	require.NoError(t, rig.begin(ctx, t, "dave")())
	assert.Equal(t, 1, strings.Count(lines.String(), again))

	overload()
	assert.Equal(t, 2, strings.Count(lines.String(), over), "they begin again")
}

// Write keeps the first line with stuck in it from ending until release is closed.
func (w *stuckWriter) Write(chunk []byte) (int, error) {
	if strings.Contains(string(chunk), w.stuck) {
		w.entered <- struct{}{}

		<-w.release
	}

	return len(chunk), nil
}

// A log writer that is stuck on a line of the limit holds up no other lookup, and not the shutdown: no lock is held
// while it is written.
func TestGate_StuckLineHoldsUpNoLookup(t *testing.T) {
	t.Parallel()

	tests := []struct {
		// wantErr and wantState are what the lookup that writes the stuck line gets
		wantErr   error
		name      string
		stuck     string
		wantState segment.State
		// ends is true for the line of the end of the refusals
		ends bool
	}{
		{
			name: "the refusals begin", stuck: "over the concurrency limit",
			wantState: segment.Unknown, wantErr: resolver.ErrOverLimit,
		},
		{
			name: "the refusals are over", stuck: "within the concurrency limit", ends: true,
			wantState: segment.NotMember,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			writer := &stuckWriter{stuck: tt.stuck, entered: make(chan struct{}, 1), release: make(chan struct{})}
			release := sync.OnceFunc(func() { close(writer.release) })
			ctx := logctx.With(t.Context(), slog.New(slog.NewTextHandler(writer, nil)))
			rig := newCapped(t, resolver.NewGate("audiences", 1), &resolver.SegmentOptions{})

			t.Cleanup(release)

			first := rig.begin(t.Context(), t, idAlice)
			ask := func(ctx context.Context, id string) error {
				return rig.res.Contains(ctx, []segment.Lookup{lk(segBeta, id)})
			}
			lookups := []segment.Lookup{lk(segBeta, "carol")}
			told := make(chan error, 1)
			write := func() { told <- rig.res.Contains(ctx, lookups) }

			if tt.ends {
				require.ErrorIs(t, ask(t.Context(), "bob"), resolver.ErrOverLimit)
				require.NoError(t, first())
				rig.elapsed.Add(int64(time.Minute))

				go write()

				<-writer.entered
				<-rig.store.entered // the call of the line is on its way to the store

				require.ErrorIs(t, ask(t.Context(), "dave"), resolver.ErrOverLimit)

				rig.store.gate <- struct{}{}

				require.NoError(t, rig.res.Shutdown(t.Context()), "while the line is stuck")
				release()
				require.ErrorIs(t, <-told, tt.wantErr)
				assert.Equal(t, tt.wantState, lookups[0].State)

				return
			}

			go write()

			<-writer.entered

			require.ErrorIs(t, ask(t.Context(), "carol"), resolver.ErrOverLimit)
			require.NoError(t, first())
			require.NoError(t, rig.res.Shutdown(t.Context()), "while the line is stuck")

			release()
			require.ErrorIs(t, <-told, tt.wantErr)
			assert.Equal(t, tt.wantState, lookups[0].State)
		})
	}
}

// onMessage is a text handler of lines that runs hook with the message of each record, inside the handling of the
// record and before it is written. No lock of the handler is held there.
func onMessage(lines *lineBuffer, hook func(msg string)) slog.Handler {
	return slog.NewTextHandler(lines, &slog.HandlerOptions{ReplaceAttr: func(_ []string, attr slog.Attr) slog.Attr {
		if attr.Key == slog.MessageKey {
			hook(attr.Value.String())
		}

		return attr
	}})
}

// A log handler, or a [resolver.Options.LineContext], that panics on a line of the limit loses that line and nothing
// else: a line that became due meanwhile is written by the same caller, without another change of state, and no lock
// is left held, so that the resolver shuts down.
func TestGate_PanickingLogHandler(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// inContext panics in the context of the line, not in the log handler
		inContext bool
		// queued makes the line of the end due while the one of the beginning is being written
		queued bool
	}{
		{name: "the handler panics on the line of the beginning"},
		{name: "the handler panics with the line of the end queued", queued: true},
		{name: "the context of the line panics", inContext: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				lines    lineBuffer
				panicked atomic.Bool
				elapsed  atomic.Int64
				entered  = make(chan struct{})
				resume   = make(chan struct{})
				release  = sync.OnceFunc(func() { close(resume) })
				told     = make(chan error, 1)
				store    = betaStore()
			)

			fail := func() {
				if !panicked.CompareAndSwap(false, true) {
					return
				}

				close(entered)

				<-resume

				panic("log")
			}
			handler := onMessage(&lines, func(msg string) {
				if !tt.inContext && strings.Contains(msg, "over the concurrency limit") {
					fail()
				}
			})

			store.gate, store.entered = make(chan struct{}, 8), make(chan struct{}, 8)
			res := newResolver(t, store, &resolver.Options{
				Gate:    resolver.NewGate("audiences", 1),
				Default: resolver.SegmentOptions{NoCache: true},
				Now:     func() time.Time { return time.Unix(0, elapsed.Load()).UTC() },
				LineContext: func(ctx context.Context) context.Context {
					if tt.inContext {
						fail()
					}

					return ctx
				},
			})
			ctx := logctx.With(t.Context(), slog.New(handler))
			rig := &capped{store: store, elapsed: &elapsed, res: res}

			t.Cleanup(release)

			first := rig.begin(ctx, t, idAlice)

			go func() { told <- res.Contains(ctx, []segment.Lookup{lk(segBeta, "bob")}) }()

			<-entered

			if !tt.queued {
				release()
				require.ErrorIs(t, <-told, resolver.ErrOverLimit)
			}

			require.NoError(t, first())
			elapsed.Add(int64(time.Minute))
			require.NoError(t, rig.begin(ctx, t, "carol")())

			if tt.queued {
				release()
				require.ErrorIs(t, <-told, resolver.ErrOverLimit)
			}

			assert.Contains(t, lines.String(), "within the concurrency limit")
			assert.Contains(t, lines.String(), `work="segment concurrency limit line"`)
			require.NoError(t, res.Shutdown(t.Context()))
		})
	}
}

// A caller that is late with the line of an older state does not write it over a newer one, and one caller writes at a
// time: the lines of the limit come out in the order of the changes. The first caller is held between its refusal and
// its line ([resolver.Options.LineContext]), or inside the log handler with that line.
func TestGate_LinesKeepTheOrderOfTheChanges(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		inLog bool
	}{
		{name: "the refusals are over before the line of their beginning is written"},
		{name: "the refusals are over while the line of their beginning is being written", inLog: true},
	}
	wantLines := []string{
		"over the concurrency limit of the connection",
		"within the concurrency limit of the connection again",
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				lines   lineBuffer
				elapsed atomic.Int64
				stalled atomic.Bool
				entered = make(chan struct{})
				resume  = make(chan struct{})
				release = sync.OnceFunc(func() { close(resume) })
				told    = make(chan error, 1)
				store   = betaStore()
			)

			hold := func() {
				if stalled.CompareAndSwap(false, true) {
					close(entered)

					<-resume
				}
			}
			handler := onMessage(&lines, func(string) {
				if tt.inLog {
					hold()
				}
			})

			store.gate, store.entered = make(chan struct{}, 8), make(chan struct{}, 8)
			res := newResolver(t, store, &resolver.Options{
				Gate:    resolver.NewGate("audiences", 1),
				Default: resolver.SegmentOptions{NoCache: true},
				Now:     func() time.Time { return time.Unix(0, elapsed.Load()).UTC() },
				LineContext: func(ctx context.Context) context.Context {
					if !tt.inLog {
						hold()
					}

					return ctx
				},
			})
			ctx := logctx.With(t.Context(), slog.New(handler))
			rig := &capped{store: store, elapsed: &elapsed, res: res}

			t.Cleanup(release)

			first := rig.begin(ctx, t, idAlice)

			go func() { told <- res.Contains(ctx, []segment.Lookup{lk(segBeta, "bob")}) }()

			<-entered

			require.NoError(t, first())
			elapsed.Add(int64(time.Minute))
			require.NoError(t, rig.begin(ctx, t, "carol")())

			if tt.inLog {
				assert.Empty(t, lines.String(), "no line is written while another one is")
			}

			release()
			require.ErrorIs(t, <-told, resolver.ErrOverLimit)

			written := strings.Split(strings.TrimSpace(lines.String()), "\n")
			require.Len(t, written, len(wantLines))

			for i, want := range wantLines {
				assert.Contains(t, written[i], want)
			}
		})
	}
}

func (s *askedStore) Capabilities() segment.Capabilities { return segment.Capabilities{Reconnect: s} }

func (s *askedStore) Reconnects() segment.Reconnects {
	s.asked()

	return segment.Reconnects{}
}

// A lookup that an open breaker refuses takes no place: a healthy lookup of the connection that comes while that
// breaker is asked is sent, and no line about the limit is written.
func TestGate_OpenBreakerHoldsNoPlace(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		otherResolver bool
	}{
		{name: "another segment of the same flag set"},
		{name: "a segment of another flag set", otherResolver: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				lines      lineBuffer
				during     func()
				asked      bool
				healthyErr error
				healthy    = []segment.Lookup{lk(segGamma, idAlice)}
				gate       = resolver.NewGate("audiences", 1)
				data       = members(map[string][]string{segBeta: {idAlice}, segGamma: {idAlice}})
				openStore  = &fakeStore{data: data, failSegments: map[string]bool{segBeta: true}}
				options    = func() *resolver.Options {
					return &resolver.Options{Gate: gate, Default: resolver.SegmentOptions{BreakerFailures: 1}}
				}
				store = &askedStore{fakeStore: openStore, asked: func() {
					if during != nil && !asked {
						asked = true

						during()
					}
				}}
				res   = newResolver(t, store, options())
				other = res
			)

			if tt.otherResolver {
				other = newResolver(t, &fakeStore{data: data}, options())
			}

			ctx := logctx.With(t.Context(), slog.New(slog.NewTextHandler(&lines, nil)))
			require.ErrorIs(t, res.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)}), errStore)

			during = func() { healthyErr = other.Contains(ctx, healthy) }

			require.ErrorIs(t, res.Contains(ctx, []segment.Lookup{lk(segBeta, "bob")}), resolver.ErrCircuitOpen)

			require.True(t, asked)
			require.NoError(t, healthyErr)
			assert.Equal(t, segment.Member, healthy[0].State)
			assert.NotContains(t, lines.String(), "concurrency limit")
		})
	}
}

// A call that sends nothing holds no place afterwards: the next lookup of a cap of one is sent.
func TestGate_UnsentCallsHoldNoPlace(t *testing.T) {
	t.Parallel()

	tests := []struct {
		run  func(t *testing.T, rig *capped)
		name string
	}{
		{
			name: "an open breaker refuses every lookup",
			run: func(t *testing.T, rig *capped) {
				t.Helper()

				rig.store.fail = errStore
				require.ErrorIs(t, rig.begin(t.Context(), t, idAlice)(), errStore)

				rig.store.fail = nil

				err := rig.res.Contains(t.Context(), []segment.Lookup{lk(segBeta, "bob"), lk(segBeta, "carol")})
				require.ErrorIs(t, err, resolver.ErrCircuitOpen)
			},
		},
		{
			name: "a lookup that joins a running call",
			run: func(t *testing.T, rig *capped) {
				t.Helper()

				end := rig.begin(t.Context(), t, idAlice)
				joined, err := rig.res.Begin(t.Context(), []segment.Lookup{lk(segBeta, idAlice)})
				require.NoError(t, err)
				require.NoError(t, end())
				require.NoError(t, joined.Wait(t.Context()))
			},
		},
		{
			name: "a caller that is gone",
			run: func(t *testing.T, rig *capped) {
				t.Helper()

				ctx, cancel := context.WithCancel(t.Context())
				cancel()

				err := rig.res.Contains(ctx, []segment.Lookup{lk(segBeta, "bob")})
				require.ErrorIs(t, err, resolver.ErrWaiting)
			},
		},
		{
			name: "a call with nothing left to send",
			run: func(t *testing.T, rig *capped) {
				t.Helper()

				require.NoError(t, rig.begin(t.Context(), t, idAlice)())
				rig.res.SetUnsupportedFormat(segBeta, true)
				require.NoError(t, rig.res.Contains(t.Context(), []segment.Lookup{lk(segBeta, "bob")}))
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newCapped(t, resolver.NewGate("audiences", 1), &resolver.SegmentOptions{BreakerFailures: 1})
			rig.store.data = members(map[string][]string{segBeta: {idAlice}, segGamma: {idAlice}})

			tt.run(t, rig)

			healthy := []segment.Lookup{lk(segGamma, idAlice)}
			flight, err := rig.res.Begin(t.Context(), healthy)
			require.NoError(t, err)
			require.NotNil(t, flight, "the lookup is sent")
			<-rig.store.entered

			rig.store.gate <- struct{}{}

			require.NoError(t, flight.Wait(t.Context()))
			assert.Equal(t, segment.Member, healthy[0].State)
		})
	}
}

// A refusal of the cap is counted with a reason of its own, not as an error of the store.
func TestGate_Reason(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		limit int
		want  uint64
	}{
		{name: "over the cap", limit: 1, want: 1},
		{name: "under the cap", limit: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			counters := &resolver.Counters{}
			store := betaStore()
			store.gate, store.entered = make(chan struct{}, 2), make(chan struct{}, 2)
			res := newResolver(t, store, &resolver.Options{
				Gate: resolver.NewGate("audiences", tt.limit), Observer: counters,
				Default: resolver.SegmentOptions{NoCache: true},
			})

			first, err := res.Begin(t.Context(), []segment.Lookup{lk(segBeta, idAlice)})
			require.NoError(t, err)
			<-store.entered

			// both calls are asked while the first is at the store
			second, err := res.Begin(t.Context(), []segment.Lookup{lk(segBeta, "bob")})

			close(store.gate)

			require.NoError(t, first.Wait(t.Context()))

			if tt.want == 0 {
				require.NoError(t, err)
				require.NoError(t, second.Wait(t.Context()))
			} else {
				require.ErrorIs(t, err, resolver.ErrOverLimit)
			}

			reasons := counters.Distribution().Reasons
			assert.Equal(t, tt.want, reasons[resolver.ReasonConcurrencyLimit])
			assert.Zero(t, reasons[resolver.ReasonStore])
			assert.Equal(t, tt.want, counters.Snapshot().ShortCircuited)
			assert.Equal(t, "concurrency_limit", resolver.ReasonConcurrencyLimit.String())
		})
	}
}

func (s *stuckExists) Capabilities() segment.Capabilities { return segment.Capabilities{Existencer: s} }

func (s *stuckExists) Exists(context.Context, []string) ([]segment.State, error) {
	s.asked <- struct{}{}

	<-s.release

	return []segment.State{segment.Member}, nil
}

// The place of a call is free once the store has answered it, not when the resolver is done with the answer.
func TestGate_PlaceFreeAfterTheStoreReturns(t *testing.T) {
	t.Parallel()

	store := &stuckExists{fakeStore: betaStore(), asked: make(chan struct{}, 1), release: make(chan struct{})}
	res := newResolver(t, store, &resolver.Options{Gate: resolver.NewGate("audiences", 1)})

	t.Cleanup(func() { close(store.release) })

	// a segment that the store does not answer for: the resolver then asks whether it is loaded
	unanswered := []segment.Lookup{lk(segGamma, idAlice)}
	require.NoError(t, res.Contains(t.Context(), unanswered))
	<-store.asked

	healthy := []segment.Lookup{lk(segBeta, idAlice)}
	require.NoError(t, res.Contains(t.Context(), healthy))
	assert.Equal(t, segment.Member, healthy[0].State)
}
