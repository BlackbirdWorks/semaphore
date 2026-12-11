package kvusage_test

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/kvusage"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

var errConnLost = errors.New("fake: connection lost")

// flagName sorts as the number does, so that chunk k holds the flags k*500 to k*500+499.
func flagName(i int) string { return fmt.Sprintf("flag-%05d", i) }

func flagEvents(now time.Time, from, to int) []*exporter.UsageEvent {
	out := make([]*exporter.UsageEvent, 0, to-from)
	for i := from; i < to; i++ {
		out = append(out, usageAt(now, "set", flagName(i), int64(i%5+1)))
	}

	return out
}

// chunkOf is the number of the transaction by its marker, the last command: chunk 0 has the key of the instance,
// chunk k the key of the instance and "-k".
func chunkOf(ops []kvusage.Op) int {
	if !hasMarker(ops) {
		return -1
	}

	var n int

	_, tail, found := strings.Cut(strings.TrimPrefix(ops[len(ops)-1].Key, "p:v1:{set}:m:"), "-")
	if found {
		_, _ = fmt.Sscanf(tail, "%d", &n)
	}

	return n
}

// counted is every flag of the only counter hash with its count.
func counted(t *testing.T, client *fakeClient) map[string]int64 {
	t.Helper()

	client.mu.Lock()
	defer client.mu.Unlock()

	require.Len(t, client.hashes, 1, "one hourly hash")

	for _, hash := range client.hashes {
		out := make(map[string]int64, len(hash))
		for flag, count := range hash {
			out[flag] = count
		}

		return out
	}

	return nil
}

func wantCounts(from, to int, skip ...int) map[string]int64 {
	out := map[string]int64{}
	for i := from; i < to; i++ {
		out[flagName(i)] = int64(i%5 + 1)
	}

	for _, i := range skip {
		delete(out, flagName(i))
	}

	return out
}

// TestEngine_Export_ChunkedResends: each transaction of a chunked flush has its own marker, so a resend after a lost
// answer or a failure of one transaction counts every flag once, also when the batch has changed in between.
func TestEngine_Export_ChunkedResends(t *testing.T) {
	t.Parallel()

	const flags = 1_200 // chunks of 500, 500 and 200

	tests := []struct {
		name        string
		wantCounted map[string]int64
		dropped     []int
		added       int
		failChunk   int
		applied     bool
		getDown     bool
	}{
		{
			name: "the answer of chunk 1 is lost, the repeat of the flush asks and finds it landed", failChunk: 1,
			applied: true, wantCounted: wantCounts(0, flags),
		},
		{
			name: "chunk 1 fails and did not land, the repeat of the flush sends it again", failChunk: 1,
			wantCounted: wantCounts(0, flags),
		},
		{
			name: "the answer of chunk 1 is lost, the write landed", failChunk: 1, applied: true, getDown: true,
			wantCounted: wantCounts(0, flags),
		},
		{
			name: "chunk 1 fails and did not land", failChunk: 1, getDown: true, wantCounted: wantCounts(0, flags),
		},
		{
			name: "the answer of chunk 2 is lost, the batch gained 10 flags", failChunk: 2, applied: true, added: 10, getDown: true,
			wantCounted: wantCounts(0, flags+10),
		},
		{
			name: "chunk 1 fails, the manager dropped three of its flags", failChunk: 1, getDown: true, dropped: []int{500, 501, 999},
			wantCounted: wantCounts(0, flags, 500, 501, 999),
		},
		{
			name: "the answer of chunk 1 is lost, the manager dropped three of its flags", failChunk: 1, applied: true, getDown: true,
			dropped: []int{500, 501, 999}, wantCounted: wantCounts(0, flags),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			now := time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC)
			client := newFakeClient()

			var (
				mu    sync.Mutex
				fired bool
			)

			client.execFn = func(ops []kvusage.Op) kvusage.TxResult {
				mu.Lock()
				defer mu.Unlock()

				if chunkOf(ops) == tt.failChunk && !fired {
					fired = true

					if tt.applied {
						client.apply(ops)
					}

					return kvusage.TxResult{ExecErr: errConnLost}
				}

				client.apply(ops)

				return kvusage.TxResult{ExecElems: make([]error, len(ops))}
			}

			if tt.getDown {
				// the store cannot be asked about the marker in the first flush: the lost answer stays open to the next
				var once sync.Once

				client.getFn = func(key string) (string, bool, error) {
					down := false

					once.Do(func() { down = true })

					if down {
						return "", false, errConnLost
					}

					client.mu.Lock()
					defer client.mu.Unlock()

					val, ok := client.kv[key]

					return val, ok, nil
				}
			}

			first := flagEvents(now, 0, flags)
			eng := kvusage.New()
			cfg := testConfig(client, now)

			if tt.getDown {
				require.ErrorIs(t, eng.Export(t.Context(), cfg, asEvents(first...)), errFakeBatch)
			} else {
				require.NoError(t, eng.Export(t.Context(), cfg, asEvents(first...)), "the second round repeats the chunk")
			}

			if !tt.getDown {
				assert.Equal(t, tt.wantCounted, counted(t, client), "counted once by the repeat inside the flush")
				assert.Zero(t, eng.Remembered())

				return
			}

			second := make([]*exporter.UsageEvent, 0, len(first)+tt.added)
			skip := map[int]struct{}{}

			for _, i := range tt.dropped {
				skip[i] = struct{}{}
			}

			for i, rec := range first {
				if _, gone := skip[i]; !gone {
					second = append(second, rec)
				}
			}

			second = append(second, flagEvents(now, flags, flags+tt.added)...)

			require.NoError(t, eng.Export(t.Context(), cfg, asEvents(second...)))
			assert.Equal(t, tt.wantCounted, counted(t, client))
			assert.Zero(t, eng.Dropped())
			assert.Zero(t, eng.Remembered(), "nothing is remembered after a flush that passed")
		})
	}
}

// TestEngine_Export_ChunkedTotals: the transactions of a flush are the chunks of 500 flags, at most eight to a trip.
func TestEngine_Export_ChunkedTotals(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		flags         int
		wantTxs       int
		wantMaxFlags  int
		wantRoundTrip int64
	}{
		{name: "one chunk", flags: 500, wantTxs: 1, wantMaxFlags: 500, wantRoundTrip: 2},
		{name: "one flag over", flags: 501, wantTxs: 2, wantMaxFlags: 500, wantRoundTrip: 2},
		{name: "ten thousand flags", flags: 10_000, wantTxs: 20, wantMaxFlags: 500, wantRoundTrip: 4},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			now := time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC)
			client := newFakeClient()

			var (
				mu      sync.Mutex
				txs     int
				maxHinc int
			)

			client.execFn = func(ops []kvusage.Op) kvusage.TxResult {
				mu.Lock()
				defer mu.Unlock()

				txs++

				hinc := 0

				for i := range ops {
					if ops[i].Kind == kvusage.OpHIncrBy {
						hinc++
					}
				}

				maxHinc = max(maxHinc, hinc)

				client.apply(ops)

				return kvusage.TxResult{ExecElems: make([]error, len(ops))}
			}

			eng := kvusage.New()
			require.NoError(t, eng.Export(t.Context(), testConfig(client, now), asEvents(flagEvents(now, 0, tt.flags)...)))

			mu.Lock()
			defer mu.Unlock()

			assert.Equal(t, tt.wantTxs, txs)
			assert.Equal(t, tt.wantMaxFlags, maxHinc, "the largest transaction")
			assert.Equal(t, tt.wantRoundTrip, eng.RoundTrips())
			assert.Equal(t, wantCounts(0, tt.flags), counted(t, client))
		})
	}
}

func readOnlyResult(ops []kvusage.Op) kvusage.TxResult {
	errs := make([]error, len(ops))
	for i := range errs {
		errs[i] = kvusage.NewServerError("READONLY", "READONLY You can't write against a read only replica.")
	}

	return kvusage.TxResult{
		ExecErr:   kvusage.NewServerError("EXECABORT", "EXECABORT Transaction discarded because of previous errors."),
		QueueErrs: errs,
	}
}

// TestEngine_Export_ReadOnlyMidFlush: the store turns read-only after the first trip of a chunked flush. The second
// trip is refused, the third is never sent, the exporter is read-only, later flushes send one transaction (no probe)
// until the store accepts a write, and then every flag is counted once.
func TestEngine_Export_ReadOnlyMidFlush(t *testing.T) {
	t.Parallel()

	const flags = 9_000 // 18 chunks: trips of 8, 8 and 2

	now := time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC)
	client := newFakeClient()

	var (
		mu       sync.Mutex
		txs      int
		readOnly bool
	)

	client.execFn = func(ops []kvusage.Op) kvusage.TxResult {
		mu.Lock()
		defer mu.Unlock()

		txs++

		if readOnly || chunkOf(ops) >= 8 {
			readOnly = true

			return readOnlyResult(ops)
		}

		client.apply(ops)

		return kvusage.TxResult{ExecElems: make([]error, len(ops))}
	}

	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)
	eng := kvusage.New()
	cfg := testConfig(client, now)
	events := asEvents(flagEvents(now, 0, flags)...)

	err := eng.Export(ctx, cfg, events)
	require.ErrorIs(t, err, errFakeBatch)
	assert.Contains(t, err.Error(), "read-only")
	assert.True(t, eng.ReadOnly())

	mu.Lock()
	assert.Equal(t, 16, txs, "eight transactions of the first trip, eight of the refused second one, none of the third")
	mu.Unlock()

	assert.Equal(t, int64(3), eng.RoundTrips(), "the probe and two trips")

	// the next flush: no probe, one transaction, refused again, no second warning
	require.ErrorIs(t, eng.Export(ctx, cfg, events), errFakeBatch)
	assert.Equal(t, int64(4), eng.RoundTrips(), "one trip and no probe")

	mu.Lock()
	assert.Equal(t, 17, txs)
	readOnly = false
	mu.Unlock()

	client.execFn = func(ops []kvusage.Op) kvusage.TxResult {
		client.apply(ops)

		return kvusage.TxResult{ExecElems: make([]error, len(ops))}
	}

	require.NoError(t, eng.Export(ctx, cfg, events))
	assert.False(t, eng.ReadOnly(), "the first accepted write ends the state")
	assert.Equal(t, wantCounts(0, flags), counted(t, client), "every flag once")

	assert.Equal(t, 1, logs.FilterMessageSnippet("read-only endpoint").Len(), "one warning on entering")
	assert.Equal(t, 1, logs.FilterMessageSnippet("accepts writes again").Len(), "one line on leaving")
}

// TestEngine_Export_ReadOnlyRefusal: a refusal with READONLY has its own verdict; other transient codes keep theirs.
func TestEngine_Export_ReadOnlyRefusal(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		result       func(ops []kvusage.Op) kvusage.TxResult
		wantReadOnly bool
	}{
		{name: "queue refusal", result: readOnlyResult, wantReadOnly: true},
		{
			name: "EXEC refusal", wantReadOnly: true,
			result: func([]kvusage.Op) kvusage.TxResult {
				return kvusage.TxResult{ExecErr: kvusage.NewServerError("READONLY", "READONLY replica")}
			},
		},
		{
			name: "LOADING is not read-only",
			result: func([]kvusage.Op) kvusage.TxResult {
				return kvusage.TxResult{ExecErr: kvusage.NewServerError("LOADING", "LOADING")}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			now := time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC)
			client := newFakeClient()
			client.execFn = tt.result

			eng := kvusage.New()
			err := eng.Export(t.Context(), testConfig(client, now), asEvents(flagEvents(now, 0, 3)...))

			require.ErrorIs(t, err, errFakeBatch)
			assert.Equal(t, tt.wantReadOnly, eng.ReadOnly())
		})
	}
}

// TestEngine_Export_ChunkedTwoRelays: two relays flush the same flags into one store at the same time; the sums are
// exact, each with markers of its own.
func TestEngine_Export_ChunkedTwoRelays(t *testing.T) {
	t.Parallel()

	const flags = 2_000

	now := time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC)
	client := newFakeClient()

	var wg sync.WaitGroup

	errs := make([]error, 2)

	for relay := range errs {
		wg.Add(1)

		go func() {
			defer wg.Done()

			errs[relay] = kvusage.New().Export(
				t.Context(), testConfig(client, now), asEvents(flagEvents(now, 0, flags)...))
		}()
	}

	wg.Wait()

	assert.Equal(t, []error{nil, nil}, errs)

	want := wantCounts(0, flags)
	for flag, count := range want {
		want[flag] = 2 * count
	}

	assert.Equal(t, want, counted(t, client))
	assert.Len(t, client.kvValues(), 8, "four chunk markers for each relay")
}
