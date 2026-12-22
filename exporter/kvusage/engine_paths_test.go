package kvusage_test

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/kvusage"
)

var errLost = errors.New("connection lost")

// opTally counts the commands of a flush by kind.
type opTally struct {
	hIncrBy, expireAt, zAdd, persist, zRemRange, setEx int
}

// sentOps is what a flush sent, by kind.
type sentOps struct {
	hashes  map[string]map[string]int64
	expiry  map[string]int64
	members []kvusage.ZMember
	ranges  []kvusage.Op
	persist []kvusage.Op
	markers []kvusage.Op
}

// lostCase is a flush whose first transaction loses its answer.
type lostCase struct {
	getErr      error
	wantErr     error
	name        string
	afterHours  int
	wantCount   int64
	wantDropped int64
	wantExecs   int
	applied     bool
	markerKnown bool
}

func usageAt(now time.Time, flagSet, key string, count int64) *exporter.UsageEvent {
	used := now.Add(-time.Minute)

	return exporter.NewUsageEvent(&exporter.UsageEventParams{
		FlagSet:     flagSet,
		Key:         key,
		Count:       count,
		LastUsed:    used,
		WindowStart: used,
		WindowEnd:   used,
	})
}

func asEvents(records ...*exporter.UsageEvent) []exporter.ExportableEvent {
	out := make([]exporter.ExportableEvent, len(records))
	for i := range records {
		out[i] = records[i]
	}

	return out
}

// hasMarker tells whether a transaction carries a delivery marker.
func hasMarker(ops []kvusage.Op) bool {
	return len(ops) > 0 && ops[len(ops)-1].Kind == kvusage.OpSetEX
}

func TestEngine_Export_Probe(t *testing.T) {
	t.Parallel()

	tests := []struct {
		probeErr error
		wantErr  error
		wantAlso error
		name     string
	}{
		{name: "no permission for MULTI", probeErr: kvusage.NewServerError("NOPERM", "NOPERM"),
			wantErr: errFakeBatch, wantAlso: errFakeTxRefused},
		{name: "another reply", probeErr: kvusage.NewServerError("LOADING", "LOADING"), wantErr: errFakeBatch},
		{name: "no reply at all", probeErr: errLost, wantErr: errFakeBatch},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			now := time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC)
			client := newFakeClient()
			client.probeFn = func() error { return tt.probeErr }
			eng := kvusage.New()
			cfg := testConfig(client, now)

			err := eng.Export(t.Context(), cfg, asEvents(usageAt(now, "s", "a", 1)))
			require.ErrorIs(t, err, tt.wantErr)

			if tt.wantAlso != nil {
				require.ErrorIs(t, err, tt.wantAlso)
			}

			assert.Equal(t, int64(2), eng.RoundTrips(), "the role and the probe are the only calls")
			assert.Empty(t, client.hashes)

			// the store answers again: the same engine writes
			client.probeFn = nil

			require.NoError(t, eng.Export(t.Context(), cfg, asEvents(usageAt(now, "s", "a", 1))))
			assert.Equal(t, int64(4), eng.RoundTrips(), "a probe and one transaction more")
		})
	}
}

func TestEngine_Export_RoundTripsGrowByChunksNotFlags(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		flags int
		sets  int
		want  int64
	}{
		{name: "one flag", flags: 1, sets: 1, want: 3},
		{name: "ten thousand flags in one set: 20 transactions in 3 trips", flags: 10_000, sets: 1, want: 5},
		{name: "ten thousand flags in four sets: 5 transactions each, one trip each", flags: 10_000, sets: 4, want: 6},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			now := time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC)
			client := newFakeClient()

			var maxOps atomic.Int64

			client.execFn = func(ops []kvusage.Op) kvusage.TxResult {
				maxOps.Store(max(maxOps.Load(), int64(len(ops))))
				client.apply(ops)

				return kvusage.TxResult{ExecElems: make([]error, len(ops))}
			}

			records := make([]*exporter.UsageEvent, 0, tt.flags)
			for i := range tt.flags {
				records = append(records, usageAt(now, "set"+strconv.Itoa(i%tt.sets), "flag-"+strconv.Itoa(i), 2))
			}

			eng := kvusage.New()
			require.NoError(t, eng.Export(t.Context(), testConfig(client, now), asEvents(records...)))

			assert.Equal(
				t,
				tt.want,
				eng.RoundTrips(),
				"one role, one probe and one trip for each 8 transactions of a flag set",
			)
			assert.LessOrEqual(
				t,
				maxOps.Load(),
				int64(kvusage.FlagsPerTransaction+10),
				"no transaction holds more than a chunk",
			)
		})
	}
}

func (o *opTally) add(kind kvusage.OpKind) {
	switch kind {
	case kvusage.OpHIncrBy:
		o.hIncrBy++
	case kvusage.OpExpireAt:
		o.expireAt++
	case kvusage.OpZAddGT:
		o.zAdd++
	case kvusage.OpPersist:
		o.persist++
	case kvusage.OpZRemRangeByScore:
		o.zRemRange++
	case kvusage.OpSetEX:
		o.setEx++
	}
}

// TestEngine_Export_CommandsOfTenThousandFlags pins what one flush of 10,000 flags of one set sends: each flag costs
// one HINCRBY in each bucket that is kept, and the last-use set is written by ONE ZADD that carries every flag, so the
// number of commands of the other kinds does not grow with the flags. The commands are read too: the counts of every
// flag in each bucket, the expiry of each key, the members and scores of the ZADD, the prune cutoff and the marker.
func TestEngine_Export_CommandsOfTenThousandFlags(t *testing.T) {
	t.Parallel()

	const (
		flags  = 10_000
		chunks = flags / kvusage.FlagsPerTransaction
	)

	tests := []struct {
		name      string
		wantKinds opTally
		hourly    time.Duration
		daily     time.Duration
		lastUsed  time.Duration
	}{
		{
			name: "hourly buckets, last use pruned", hourly: time.Hour, lastUsed: time.Hour,
			wantKinds: opTally{hIncrBy: flags, expireAt: 2 * chunks, zAdd: chunks, zRemRange: chunks, setEx: chunks},
		},
		{
			name:     "hourly and daily buckets, last use pruned",
			hourly:   time.Hour,
			daily:    time.Hour,
			lastUsed: time.Hour,
			wantKinds: opTally{
				hIncrBy:   2 * flags,
				expireAt:  3 * chunks,
				zAdd:      chunks,
				zRemRange: chunks,
				setEx:     chunks,
			},
		},
		{
			name: "daily buckets, last use kept for ever", daily: time.Hour,
			wantKinds: opTally{hIncrBy: flags, expireAt: chunks, zAdd: chunks, persist: chunks, setEx: chunks},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			now := time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC)
			client := newFakeClient()

			var (
				mu       sync.Mutex
				kinds    opTally
				execs    int
				zaddSize int
				sent     []kvusage.Op
			)

			client.execFn = func(ops []kvusage.Op) kvusage.TxResult {
				mu.Lock()
				defer mu.Unlock()

				execs++

				sent = append(sent, ops...)

				for i := range ops {
					kinds.add(ops[i].Kind)

					if ops[i].Kind == kvusage.OpZAddGT {
						zaddSize += len(ops[i].Members)
					}
				}

				return kvusage.TxResult{ExecElems: make([]error, len(ops))}
			}

			records := make([]*exporter.UsageEvent, 0, flags)
			for i := range flags {
				records = append(records, usageAt(now, "set", "flag-"+strconv.Itoa(i), tenThousandCount(i)))
			}

			cfg := testConfig(client, now)
			cfg.HourlyRetention = tt.hourly
			cfg.DailyRetention = tt.daily
			cfg.LastUsedRetention = tt.lastUsed

			eng := kvusage.New()
			require.NoError(t, eng.Export(t.Context(), cfg, asEvents(records...)))

			mu.Lock()
			defer mu.Unlock()

			assert.Equal(t, tt.wantKinds, kinds)
			assert.Equal(t, chunks, execs, "one transaction for each 500 flags")
			assert.Equal(t, flags, zaddSize, "the ZADDs together carry every flag once")
			assert.Equal(
				t,
				int64(5),
				eng.RoundTrips(),
				"the role, the probe and three trips of up to eight transactions",
			)

			assertTenThousandData(t, sent, now, tt.hourly, tt.daily, tt.lastUsed)
		})
	}
}

// tenThousandCount is the count of the flag number i: it varies, so that a count written to the wrong flag is seen.
func tenThousandCount(i int) int64 { return int64(i%5 + 1) }

// byMember sorts the members of a ZADD by name, the order of the test.
func byMember(a, b kvusage.ZMember) int { return strings.Compare(a.Member, b.Member) }

// sortOps reads what the flush sent: the count of every flag of each key, the expiry of each key and the rest.
func sortOps(t *testing.T, sent []kvusage.Op, lastKey string) sentOps {
	t.Helper()

	got := sentOps{hashes: map[string]map[string]int64{}, expiry: map[string]int64{}}

	for i := range sent {
		cmd := &sent[i]

		switch cmd.Kind {
		case kvusage.OpHIncrBy:
			if got.hashes[cmd.Key] == nil {
				got.hashes[cmd.Key] = map[string]int64{}
			}

			got.hashes[cmd.Key][cmd.Field] += cmd.Increment
		case kvusage.OpExpireAt:
			got.expiry[cmd.Key] = cmd.Timestamp
		case kvusage.OpZAddGT:
			assert.Equal(t, lastKey, cmd.Key)

			got.members = append(got.members, cmd.Members...)
		case kvusage.OpZRemRangeByScore:
			got.ranges = append(got.ranges, *cmd)
		case kvusage.OpPersist:
			got.persist = append(got.persist, *cmd)
		case kvusage.OpSetEX:
			got.markers = append(got.markers, *cmd)
		}
	}

	slices.SortFunc(got.members, byMember)

	return got
}

// assertTenThousandData compares what a flush of the ten thousand flags sent with what the test builds from its own
// events and clock: the hash of each kept bucket whole, the expiry of each key, the whole ZADD, the prune or the
// persist of the last-use key, and the marker.
func assertTenThousandData(t *testing.T, sent []kvusage.Op, now time.Time, hourly, daily, lastUsed time.Duration) {
	t.Helper()

	const markerPrefix = "p:v1:{set}:m:"

	used := now.Add(-time.Minute)
	lastKey := "p:v1:{set}:last"
	counts := make(map[string]int64, len(sent))
	wantMembers := make([]kvusage.ZMember, 0, len(sent))

	for i := range 10_000 {
		flag := "flag-" + strconv.Itoa(i)
		counts[flag] = tenThousandCount(i)
		wantMembers = append(wantMembers, kvusage.ZMember{Member: flag, Score: float64(used.Unix())})
	}

	slices.SortFunc(wantMembers, byMember)

	wantHashes := map[string]map[string]int64{}
	wantExpiry := map[string]int64{}

	if hourly > 0 {
		key := "p:v1:{set}:h:" + used.Format("2006-01-02T15")
		wantHashes[key] = counts
		wantExpiry[key] = used.Truncate(time.Hour).Add(time.Hour + hourly).Unix()
	}

	if daily > 0 {
		key := "p:v1:{set}:d:" + used.Format("2006-01-02")
		wantHashes[key] = counts
		wantExpiry[key] = used.Truncate(24 * time.Hour).Add(24*time.Hour + daily).Unix()
	}

	if lastUsed > 0 {
		wantExpiry[lastKey] = now.Add(lastUsed).Unix()
	}

	got := sortOps(t, sent, lastKey)

	assert.Equal(t, wantHashes, got.hashes, "the count of every flag in each kept bucket")
	assert.Equal(t, wantExpiry, got.expiry, "the expiry of each key, from the clock of the engine, in UTC")
	assert.Equal(t, wantMembers, got.members, "every flag with the last-use time of the clock, in Unix seconds")

	const chunks = 10_000 / kvusage.FlagsPerTransaction

	wantRange, wantPersist := []kvusage.Op(nil), []kvusage.Op(nil)

	for range chunks {
		if lastUsed > 0 {
			cutoff := strconv.FormatInt(now.Add(-lastUsed).Unix(), 10)
			wantRange = append(wantRange,
				kvusage.Op{Kind: kvusage.OpZRemRangeByScore, Key: lastKey, Min: "-inf", Max: "(" + cutoff})
		} else {
			wantPersist = append(wantPersist, kvusage.Op{Kind: kvusage.OpPersist, Key: lastKey})
		}
	}

	assert.Equal(t, wantRange, got.ranges, "each transaction prunes the last-use set")
	assert.Equal(t, wantPersist, got.persist)
	require.Len(t, got.markers, chunks, "a marker for each transaction")

	keys := map[string]struct{}{}
	values := map[string]struct{}{}

	for i := range got.markers {
		marker := &got.markers[i]

		assert.Equal(t, kvusage.OpSetEX, marker.Kind)
		assert.Equal(t, int64(7200), marker.TTLSeconds)
		assert.True(t, strings.HasPrefix(marker.Key, markerPrefix), marker.Key)

		keys[marker.Key] = struct{}{}
		values[marker.Value] = struct{}{}
	}

	assert.Len(t, keys, chunks, "a key of its own for each transaction")
	assert.Len(t, values, chunks, "an id of its own for each transaction")
}

func TestEngine_Export_MultiRefused(t *testing.T) {
	t.Parallel()

	noperm := kvusage.NewServerError("NOPERM", "NOPERM")

	tests := []struct {
		name        string
		result      kvusage.TxResult
		wantErr     bool
		wantDropped int64
	}{
		{
			name:    "nothing was queued: the set is sent again and the flush fails",
			result:  kvusage.TxResult{MultiErr: kvusage.NewServerError("LOADING", "LOADING")},
			wantErr: true,
		},
		{
			name:    "no reply: the answer is unknown, the set is sent again",
			result:  kvusage.TxResult{MultiErr: errLost},
			wantErr: true,
		},
		{
			name: "commands were taken outside the transaction: the refused ones are lost and counted",
			result: kvusage.TxResult{
				MultiErr:     noperm,
				QueueErrs:    []error{noperm},
				QueueReplies: []string{"", "OK", "OK", "OK", "OK"},
			},
			wantErr:     true,
			wantDropped: 3,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			now := time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC)
			client := newFakeClient()
			client.execFn = func([]kvusage.Op) kvusage.TxResult { return tt.result }
			eng := kvusage.New()

			err := eng.Export(t.Context(), testConfig(client, now), asEvents(usageAt(now, "s", "a", 3)))
			if tt.wantErr {
				require.ErrorIs(t, err, errFakeBatch)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantDropped, eng.Dropped())
		})
	}
}

func TestEngine_Export_QueueAndExecReplies(t *testing.T) {
	t.Parallel()

	abort := kvusage.NewServerError("EXECABORT", "EXECABORT Transaction discarded because of previous errors.")
	now := time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC)

	tests := []struct {
		result      func(ops []kvusage.Op) kvusage.TxResult
		wantErr     error
		name        string
		wantDropped int64
	}{
		{
			name: "a command that the server refuses for good while queuing: the set is lost and counted",
			result: func(ops []kvusage.Op) kvusage.TxResult {
				queue := make([]error, len(ops))
				queue[0] = kvusage.NewServerError("ERR", "ERR unknown command")

				return kvusage.TxResult{QueueErrs: queue, ExecErr: abort}
			},
			wantDropped: 6,
		},
		{
			name: "a transient reply while queuing: sent again, the flush fails",
			result: func(ops []kvusage.Op) kvusage.TxResult {
				queue := make([]error, len(ops))
				queue[1] = kvusage.NewServerError("LOADING", "LOADING")

				return kvusage.TxResult{QueueErrs: queue, ExecErr: abort}
			},
			wantErr: errFakeBatch,
		},
		{
			name: "an abort with no cause in the queue: sent again",
			result: func(ops []kvusage.Op) kvusage.TxResult {
				return kvusage.TxResult{QueueErrs: make([]error, len(ops)), ExecErr: abort}
			},
			wantErr: errFakeBatch,
		},
		{
			name:    "fewer answers than commands: the outcome is unknown, sent again",
			result:  func([]kvusage.Op) kvusage.TxResult { return kvusage.TxResult{ExecElems: []error{nil}} },
			wantErr: errFakeBatch,
		},
		{
			name: "the context ends in the answer",
			result: func([]kvusage.Op) kvusage.TxResult {
				return kvusage.TxResult{ExecErr: context.DeadlineExceeded}
			},
			wantErr: context.DeadlineExceeded,
		},
		{
			name: "a refused command inside EXEC that is no permission problem",
			result: func(ops []kvusage.Op) kvusage.TxResult {
				elems := make([]error, len(ops))
				elems[0] = kvusage.NewServerError("NOPERM", "NOPERM")

				return kvusage.TxResult{ExecElems: elems}
			},
			wantDropped: 6,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := newFakeClient()
			client.execFn = tt.result

			eng := kvusage.New()

			err := eng.Export(t.Context(), testConfig(client, now), asEvents(usageAt(now, "s", "a", 6)))
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantDropped, eng.Dropped())
		})
	}
}

func TestEngine_Export_ResendOfWrittenRecords(t *testing.T) {
	t.Parallel()

	now := time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC)
	client := newFakeClient()
	client.execFn = func(ops []kvusage.Op) kvusage.TxResult {
		if containsSet(ops, "bad") {
			return kvusage.TxResult{ExecErr: kvusage.NewServerError("LOADING", "LOADING")}
		}

		client.apply(ops)

		return kvusage.TxResult{ExecElems: make([]error, len(ops))}
	}

	eng := kvusage.New()
	cfg := testConfig(client, now)
	good := usageAt(now, "good", "a", 5)

	require.ErrorIs(t, eng.Export(t.Context(), cfg, asEvents(good, usageAt(now, "bad", "a", 7))), errFakeBatch)
	assert.Equal(t, 1, eng.Remembered())

	// the manager sends back only the record that was written: nothing is left to write, and the memory clears
	trips := eng.RoundTrips()

	require.NoError(t, eng.Export(t.Context(), cfg, asEvents(good)))
	assert.Equal(t, trips, eng.RoundTrips(), "no call for a record that is written")
	assert.Zero(t, eng.Remembered())

	// a batch that is not the one that failed starts clean
	require.ErrorIs(t, eng.Export(t.Context(), cfg, asEvents(usageAt(now, "bad", "a", 1))), errFakeBatch)
	require.NoError(t, eng.Export(t.Context(), cfg, asEvents(usageAt(now, "other", "b", 1))))
	assert.Zero(t, eng.Remembered())
}

// A server that takes the commands of a set outside the transaction cannot be asked again without counting them twice:
// the memory of such a set is released after three flushes in a row over the cap, and the flush then ends.
func TestEngine_Export_AppliedOutsideTransactionReleasesMemory(t *testing.T) {
	t.Parallel()

	now := time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC)
	client := newFakeClient()
	client.execFn = func([]kvusage.Op) kvusage.TxResult {
		return kvusage.TxResult{
			MultiErr:     kvusage.NewServerError("LOADING", "LOADING"),
			QueueReplies: []string{"", "OK", "OK", "OK", "OK"},
		}
	}

	eng := kvusage.New()

	records := append(make([]*exporter.UsageEvent, 0, 5), usageAt(now, "s", "a", 2), usageAt(now, "s", "b", 3))
	results := make([]error, 0, 3)

	// every flush brings one record more, so each one has something to send
	for round := range 3 {
		cfg := testConfig(client, now)
		cfg.MaxRemembered = 1

		results = append(results, eng.Export(t.Context(), cfg, asEvents(records...)))

		records = append(records, usageAt(now, "s", "c"+strconv.Itoa(round), 1))
	}

	require.ErrorIs(t, results[0], errFakeBatch)
	require.ErrorIs(t, results[1], errFakeBatch)
	require.NoError(t, results[2], "the third flush over the cap ends the batch")
	assert.Zero(t, eng.Remembered())
}

func TestEngine_Export_Markers(t *testing.T) {
	t.Parallel()

	noperm := kvusage.NewServerError("NOPERM", "NOPERM")
	now := time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC)

	t.Run("the server refuses the marker in the queue: the set is sent without it", func(t *testing.T) {
		t.Parallel()

		client := newFakeClient()

		var sent []bool

		client.execFn = func(ops []kvusage.Op) kvusage.TxResult {
			sent = append(sent, hasMarker(ops))

			if hasMarker(ops) {
				queue := make([]error, len(ops))
				queue[len(ops)-1] = noperm

				return kvusage.TxResult{
					QueueErrs: queue,
					ExecErr:   kvusage.NewServerError("EXECABORT", "EXECABORT NOPERM"),
				}
			}

			client.apply(ops)

			return kvusage.TxResult{ExecElems: make([]error, len(ops))}
		}

		eng := kvusage.New()
		cfg := testConfig(client, now)
		events := asEvents(usageAt(now, "s", "a", 4))

		require.NoError(t, eng.Export(t.Context(), cfg, events))
		assert.Equal(t, []bool{true, false}, sent)
		assert.True(t, eng.MarkerRefused())
		assert.Zero(t, eng.Dropped())

		// inside the retry window the marker is not tried
		require.NoError(t, eng.Export(t.Context(), cfg, asEvents(usageAt(now, "s", "a", 4))))
		assert.Equal(t, []bool{true, false, false}, sent)

		// after the window it is tried again, and a store that takes it clears the refusal
		client.execFn = func(ops []kvusage.Op) kvusage.TxResult {
			sent = append(sent, hasMarker(ops))
			client.apply(ops)

			return kvusage.TxResult{ExecElems: make([]error, len(ops))}
		}
		later := testConfig(client, now.Add(11*time.Minute))

		require.NoError(t, eng.Export(t.Context(), later, asEvents(usageAt(now, "s", "a", 4))))
		assert.Equal(t, []bool{true, false, false, true}, sent)
		assert.False(t, eng.MarkerRefused())
	})

	t.Run("the server refuses the marker inside EXEC: the counts stay and the refusal is shown", func(t *testing.T) {
		t.Parallel()

		client := newFakeClient()
		client.execFn = func(ops []kvusage.Op) kvusage.TxResult {
			client.apply(ops)

			elems := make([]error, len(ops))
			if hasMarker(ops) {
				elems[len(ops)-1] = noperm
			}

			return kvusage.TxResult{ExecElems: elems}
		}

		eng := kvusage.New()

		require.NoError(t, eng.Export(t.Context(), testConfig(client, now), asEvents(usageAt(now, "s", "a", 4))))
		assert.True(t, eng.MarkerRefused())
		assert.Zero(t, eng.Dropped(), "the marker is no usage count")
	})
}

// lostAnswer is an Exec that applies the commands and loses the answer.
func lostAnswer(client *fakeClient, applied bool) func([]kvusage.Op) kvusage.TxResult {
	return func(ops []kvusage.Op) kvusage.TxResult {
		if applied {
			client.apply(ops)
		}

		return kvusage.TxResult{ExecErr: errLost}
	}
}

// lostRig is a client whose first transaction loses its answer, with the number of transactions that it got, and the
// configuration whose clock reads base the first time and base plus afterHours later.
func lostRig(tt *lostCase, base time.Time) (*fakeClient, *atomic.Int64, *kvusage.Config) {
	client := newFakeClient()

	var execs, reads atomic.Int64

	lost := lostAnswer(client, tt.applied)
	client.execFn = func(ops []kvusage.Op) kvusage.TxResult {
		if execs.Add(1) == 1 {
			return lost(ops)
		}

		client.apply(ops)

		return kvusage.TxResult{ExecElems: make([]error, len(ops))}
	}

	switch {
	case tt.getErr != nil:
		client.getFn = func(string) (string, bool, error) { return "", false, tt.getErr }
	case tt.markerKnown:
		client.getFn = func(string) (string, bool, error) {
			for _, value := range client.kvValues() {
				return value, true, nil
			}

			return "", false, nil
		}
	}

	cfg := testConfig(client, base)
	cfg.Now = func() time.Time {
		if reads.Add(1) == 1 {
			return base
		}

		return base.Add(time.Duration(tt.afterHours) * time.Hour)
	}

	return client, &execs, cfg
}

func TestEngine_Export_LostAnswer(t *testing.T) {
	t.Parallel()

	base := time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC)
	hour := "p:v1:{s}:h:" + base.Add(-time.Minute).Format("2006-01-02T15")

	tests := []lostCase{
		{
			name:        "applied and the marker says so: counted once",
			applied:     true,
			markerKnown: true,
			wantCount:   4,
			wantExecs:   1,
		},
		{name: "not applied and no marker: sent again", wantCount: 4, wantExecs: 2},
		{
			name: "not applied, no marker and too old: lost and counted", afterHours: 3,
			wantDropped: 4, wantExecs: 1,
		},
		{
			name:   "the server refuses the marker read: sent again without a marker",
			getErr: kvusage.NewServerError("NOPERM", "NOPERM"), wantCount: 4, wantExecs: 2,
		},
		{
			name: "the marker read fails: the flush fails and the set stays", getErr: errLost,
			wantErr: errFakeBatch, wantExecs: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client, execs, cfg := lostRig(&tt, base)
			eng := kvusage.New()

			err := eng.Export(t.Context(), cfg, asEvents(usageAt(base, "s", "a", 4)))
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, int64(tt.wantExecs), execs.Load())
			assert.Equal(t, tt.wantDropped, eng.Dropped())
			assert.Equal(t, tt.wantCount, client.hash(hour)["a"])
		})
	}
}

func TestEngine_Export_PartialFlushIsWrittenOnce(t *testing.T) {
	t.Parallel()

	now := time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC)
	client := newFakeClient()

	var failing atomic.Bool

	failing.Store(true)

	client.execFn = func(ops []kvusage.Op) kvusage.TxResult {
		if failing.Load() && ops[0].Key != "" && containsSet(ops, "bad") {
			return kvusage.TxResult{ExecErr: kvusage.NewServerError("LOADING", "LOADING")}
		}

		client.apply(ops)

		return kvusage.TxResult{ExecElems: make([]error, len(ops))}
	}

	eng := kvusage.New()
	cfg := testConfig(client, now)

	events := asEvents(usageAt(now, "good", "a", 5), usageAt(now, "bad", "a", 7))

	require.ErrorIs(t, eng.Export(t.Context(), cfg, events), errFakeBatch)
	assert.Equal(t, 1, eng.Remembered(), "the record of the set that was written is remembered")

	failing.Store(false)

	require.NoError(t, eng.Export(t.Context(), cfg, events))
	assert.Zero(t, eng.Remembered())

	hour := now.Add(-time.Minute).Format("2006-01-02T15")
	assert.Equal(t, map[string]int64{"a": 5}, client.hash("p:v1:{good}:h:"+hour), "counted once")
	assert.Equal(t, map[string]int64{"a": 7}, client.hash("p:v1:{bad}:h:"+hour))
}

func containsSet(ops []kvusage.Op, name string) bool {
	for i := range ops {
		if ops[i].Key != "" && ops[i].Key[:len("p:v1:{"+name+"}")] == "p:v1:{"+name+"}" {
			return true
		}
	}

	return false
}

func TestEngine_Export_PersistentFailureIsDropped(t *testing.T) {
	t.Parallel()

	base := time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC)
	client := newFakeClient()
	client.execFn = func(ops []kvusage.Op) kvusage.TxResult {
		if containsSet(ops, "bad") {
			return kvusage.TxResult{ExecErr: kvusage.NewServerError("LOADING", "LOADING")}
		}

		client.apply(ops)

		return kvusage.TxResult{ExecElems: make([]error, len(ops))}
	}

	eng := kvusage.New()
	events := asEvents(usageAt(base, "good", "a", 1), usageAt(base, "good", "b", 1), usageAt(base, "bad", "a", 9))

	var last error

	// one flush a minute: the third failure that is a minute old drops the set, because the memory is over its cap
	for step := range 4 {
		cfg := testConfig(client, base.Add(time.Duration(step)*2*time.Minute))
		cfg.MaxRemembered = 1

		last = eng.Export(t.Context(), cfg, events)
		if last == nil {
			break
		}

		require.ErrorIs(t, last, errFakeBatch)
	}

	require.NoError(t, last)
	assert.Equal(t, int64(9), eng.Dropped())
	assert.Zero(t, eng.Remembered())
}

func TestEngine_Export_Edges(t *testing.T) {
	t.Parallel()

	now := time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC)

	t.Run("nothing to write", func(t *testing.T) {
		t.Parallel()

		eng := kvusage.New()
		client := newFakeClient()

		require.NoError(t, eng.Export(t.Context(), testConfig(client, now), nil))
		assert.Zero(t, eng.RoundTrips())
		require.NoError(t, eng.Close())
	})

	t.Run("a key prefix that the layout refuses", func(t *testing.T) {
		t.Parallel()

		cfg := testConfig(newFakeClient(), now)
		cfg.KeyPrefix = "{"

		err := kvusage.New().Export(t.Context(), cfg, asEvents(usageAt(now, "s", "a", 1)))
		require.Error(t, err)
		assert.Contains(t, err.Error(), cfg.ErrorPrefix)
	})

	t.Run("a store that cannot be reached", func(t *testing.T) {
		t.Parallel()

		cfg := testConfig(newFakeClient(), now)
		cfg.Dial = func() (kvusage.Client, error) { return nil, errLost }

		eng := kvusage.New()

		err := eng.Export(t.Context(), cfg, asEvents(usageAt(now, "s", "a", 1)))
		require.ErrorIs(t, err, errLost)
		assert.Zero(t, eng.RoundTrips())
	})

	t.Run("the defaults of a configuration that sets no clock, timeout or cap", func(t *testing.T) {
		t.Parallel()

		client := newFakeClient()
		cfg := testConfig(client, now)
		cfg.Now = nil

		//idioms:allow wallclock: usage event timestamp must fall within real retention window
		used := time.Now().UTC().Add(-time.Minute)

		require.NoError(t, kvusage.New().Export(t.Context(), cfg,
			asEvents(exporter.NewUsageEvent(&exporter.UsageEventParams{
				FlagSet:     "s",
				Key:         "a",
				Count:       1,
				LastUsed:    used,
				WindowStart: used,
				WindowEnd:   used,
			}))))
		assert.NotEmpty(t, client.hashes)
	})

	t.Run("a flush that used up its deadline", func(t *testing.T) {
		t.Parallel()

		client := newFakeClient()
		ctx, cancel := context.WithCancel(t.Context())

		client.execFn = func([]kvusage.Op) kvusage.TxResult {
			cancel()

			return kvusage.TxResult{ExecErr: context.Canceled}
		}

		eng := kvusage.New()

		err := eng.Export(ctx, testConfig(client, now), asEvents(usageAt(now, "s", "a", 1)))
		require.ErrorIs(t, err, errFakeBatch)
		require.ErrorIs(t, err, context.Canceled)
		assert.True(t, kvusage.IsContextErr(err))
	})
}

func BenchmarkEngine_Export_TenThousandFlags(b *testing.B) {
	now := time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC)
	records := make([]*exporter.UsageEvent, 0, 10_000)

	for i := range 10_000 {
		records = append(records, usageAt(now, "set", "flag-"+strconv.Itoa(i), 1))
	}

	events := asEvents(records...)
	client := newFakeClient()
	client.execFn = func(ops []kvusage.Op) kvusage.TxResult {
		return kvusage.TxResult{ExecElems: make([]error, len(ops))}
	}

	cfg := testConfig(client, now)
	eng := kvusage.New()

	b.ReportAllocs()

	var trips int64

	for b.Loop() {
		before := eng.RoundTrips()
		err := eng.Export(b.Context(), cfg, events)
		require.NoError(b, err)

		trips = eng.RoundTrips() - before
	}

	// reported, not asserted by time: the calls of one flush of 10,000 flags in one set
	b.ReportMetric(float64(trips), "roundtrips/flush")
}

// A use is counted in an hourly and in a daily counter. What the store refuses of them is lost once: the daily count
// when the daily counter refused it (alone or with the hourly one), the hourly count when only that one refused.
func TestEngine_Export_RefusedCounterLosesTheUseOnce(t *testing.T) {
	t.Parallel()

	now := time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC)

	tests := []struct {
		refuse      func(op *kvusage.Op) bool
		name        string
		wantDropped int64
	}{
		{name: "none refused", refuse: func(*kvusage.Op) bool { return false }},
		{
			name:        "the hourly counter only",
			wantDropped: 5,
			refuse:      func(op *kvusage.Op) bool { return op.Kind == kvusage.OpHIncrBy && strings.Contains(op.Key, ":h:") },
		},
		{
			name:        "the daily counter only",
			wantDropped: 5,
			refuse:      func(op *kvusage.Op) bool { return op.Kind == kvusage.OpHIncrBy && strings.Contains(op.Key, ":d:") },
		},
		{
			name: "both counters", wantDropped: 5,
			refuse: func(op *kvusage.Op) bool { return op.Kind == kvusage.OpHIncrBy },
		},
		{
			name:   "a command with no count only",
			refuse: func(op *kvusage.Op) bool { return op.Kind == kvusage.OpExpireAt },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := newFakeClient()
			client.execFn = func(ops []kvusage.Op) kvusage.TxResult {
				elems := make([]error, len(ops))

				for i := range ops {
					if tt.refuse(&ops[i]) {
						elems[i] = kvusage.NewServerError("WRONGTYPE", "WRONGTYPE")
					}
				}

				return kvusage.TxResult{ExecElems: elems}
			}

			eng := kvusage.New()
			cfg := testConfig(client, now)
			cfg.DailyRetention = 48 * time.Hour

			require.NoError(t, eng.Export(t.Context(), cfg, asEvents(usageAt(now, "s", "a", 5))))
			assert.Equal(t, tt.wantDropped, eng.Dropped())
		})
	}
}
