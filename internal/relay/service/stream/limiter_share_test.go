package stream_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
)

const (
	keyA = "key-a"
	keyB = "key-b"
)

// callerOf names the callers of a row: a key (by its text), no key, or nobody in particular.
func callerOf(key string) stream.Caller {
	switch key {
	case "":
		return stream.AnonymousCaller()
	case "-":
		return stream.Caller{}
	default:
		return stream.KeyedCaller(key)
	}
}

func TestLimiter_AcquireFor(t *testing.T) {
	t.Parallel()

	type ask struct {
		key         string
		count       int
		wantGranted int
		wantReason  stream.Reason
	}

	// refusals counts the refusals by reason
	type refusals struct{ limit, key, anonymous uint64 }

	tests := []struct {
		name          string
		opts          []stream.Option
		asks          []ask
		wantRefused   refusals
		wantKeys      int64
		wantAnonymous int64
	}{
		{
			// the case of the issue: with a cap of N, N streams of one caller must not refuse the first of another
			name: "one key and the anonymous callers leave a stream for another key",
			opts: []stream.Option{stream.WithMaxStreams(4)},
			asks: []ask{
				{key: keyA, count: 4, wantGranted: 2, wantReason: stream.ReasonKeyCap},
				{key: "", count: 4, wantGranted: 1, wantReason: stream.ReasonAnonymousCap},
				{key: keyB, count: 1, wantGranted: 1},
			},
			wantRefused: refusals{key: 2, anonymous: 3},
			wantKeys:    2, wantAnonymous: 1,
		},
		{
			name: "the cap of the replica is the reason when it is reached first",
			opts: []stream.Option{stream.WithMaxStreams(2), stream.WithMaxStreamsPerKey(2)},
			asks: []ask{
				{key: keyA, count: 3, wantGranted: 2, wantReason: stream.ReasonCap},
			},
			wantRefused: refusals{limit: 1},
			wantKeys:    1,
		},
		{
			name: "a limit of zero turns the share off",
			opts: []stream.Option{
				stream.WithMaxStreams(6), stream.WithMaxStreamsPerKey(0), stream.WithMaxAnonymousStreams(0),
			},
			asks: []ask{
				{key: keyA, count: 3, wantGranted: 3},
				{key: "", count: 3, wantGranted: 3},
			},
			wantKeys: 1, wantAnonymous: 3,
		},
		{
			name: "a caller with no share of its own is held by the cap only",
			opts: []stream.Option{stream.WithMaxStreams(4)},
			asks: []ask{{key: "-", count: 4, wantGranted: 4}},
		},
		{
			name: "explicit limits replace the derived ones",
			opts: []stream.Option{
				stream.WithMaxStreams(100), stream.WithMaxStreamsPerKey(1), stream.WithMaxAnonymousStreams(3),
			},
			asks: []ask{
				{key: keyA, count: 2, wantGranted: 1, wantReason: stream.ReasonKeyCap},
				{key: "", count: 4, wantGranted: 3, wantReason: stream.ReasonAnonymousCap},
			},
			wantRefused: refusals{key: 1, anonymous: 1},
			wantKeys:    1, wantAnonymous: 3,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			limiter := stream.NewLimiter(tt.opts...)

			for _, step := range tt.asks {
				granted := 0

				for range step.count {
					slot, reason, ok := limiter.AcquireFor(t.Context(), stream.TransportSSE, callerOf(step.key))
					if ok {
						granted++

						t.Cleanup(slot.Release)

						continue
					}

					assert.Equal(t, step.wantReason, reason, step.key)
				}

				assert.Equal(t, step.wantGranted, granted, step.key)
			}

			stats := limiter.Stats()
			refused := stats.Refused[stream.TransportSSE]
			assert.Equal(t, tt.wantRefused, refusals{
				limit: refused[stream.ReasonCap], key: refused[stream.ReasonKeyCap],
				anonymous: refused[stream.ReasonAnonymousCap],
			})

			assert.Equal(t, tt.wantKeys, stats.Keys)
			assert.Equal(t, tt.wantAnonymous, stats.Anonymous)
		})
	}
}

func TestLimiter_DerivedShares(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		opts          []stream.Option
		wantPerKey    int64
		wantAnonymous int64
	}{
		{
			name: "the default cap", wantPerKey: 5000, wantAnonymous: 2500,
			opts: []stream.Option{stream.WithMaxStreams(10000)},
		},
		{
			name: "a small cap keeps one stream for each", opts: []stream.Option{stream.WithMaxStreams(3)},
			wantPerKey: 1, wantAnonymous: 1,
		},
		{
			name: "a cap of one gives one stream to each", opts: []stream.Option{stream.WithMaxStreams(1)},
			wantPerKey: 1, wantAnonymous: 1,
		},
		{
			name: "a cap of two: one for a key, one for the anonymous", opts: []stream.Option{stream.WithMaxStreams(2)},
			wantPerKey: 1, wantAnonymous: 1,
		},
		{name: "no cap, no share", opts: []stream.Option{stream.WithMaxStreams(0)}},
		{
			name:          "a set limit is kept",
			opts:          []stream.Option{stream.WithMaxStreams(10), stream.WithMaxStreamsPerKey(9)},
			wantPerKey:    9,
			wantAnonymous: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stats := stream.NewLimiter(tt.opts...).Stats()
			assert.Equal(t, tt.wantPerKey, stats.MaxPerKey)
			assert.Equal(t, tt.wantAnonymous, stats.MaxAnonymous)
		})
	}
}

// Every stream gives its share back, whatever ends it: after a thousand streams of several callers that opened and
// closed, no key, no anonymous stream and no slot is held, and the limiter takes streams as on the first day.
func TestLimiter_SharesAreReleased(t *testing.T) {
	t.Parallel()

	limiter := stream.NewLimiter(stream.WithMaxStreams(8))
	callers := []stream.Caller{
		stream.KeyedCaller(keyA), stream.KeyedCaller(keyB), stream.AnonymousCaller(), {},
	}

	for i := range 1000 {
		slot, _, ok := limiter.AcquireFor(t.Context(), stream.TransportWebsocket, callers[i%len(callers)])
		require.True(t, ok)

		if i%3 == 0 {
			// the drain ended it first, the handler releases after: the second release counts nothing
			slot.Release()
		}

		slot.Release()
	}

	stats := limiter.Stats()
	assert.Zero(t, stats.Keys)
	assert.Zero(t, stats.Anonymous)
	assert.Zero(t, stats.Open[stream.TransportWebsocket])
	assert.Zero(t, limiter.Open())

	_, _, ok := limiter.AcquireFor(t.Context(), stream.TransportSSE, stream.KeyedCaller(keyA))
	assert.True(t, ok)
}
