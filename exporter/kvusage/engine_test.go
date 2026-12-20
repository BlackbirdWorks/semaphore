package kvusage_test

import (
	"context"
	"errors"
	"maps"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/kvusage"
)

var (
	errFakeClosed    = errors.New("fake: closed")
	errFakeUnavail   = errors.New("fake: unavailable")
	errFakeBatch     = errors.New("fake: batch")
	errFakeTxRefused = errors.New("fake: tx refused")
)

type fakeClient struct {
	hashes  map[string]map[string]int64
	kv      map[string]string
	execFn  func(ops []kvusage.Op) kvusage.TxResult
	probeFn func() error
	getFn   func(key string) (string, bool, error)
	roleFn  func() (bool, error)
	closes  int
	mu      sync.Mutex
}

type exportCase struct {
	wantErr     error
	execFn      func(ops []kvusage.Op) kvusage.TxResult
	name        string
	wantCountA  int64
	wantDropped int64
}

func testConfig(client kvusage.Client, now time.Time) *kvusage.Config {
	return &kvusage.Config{
		Dial:                   func() (kvusage.Client, error) { return client, nil },
		Now:                    func() time.Time { return now },
		ErrClosed:              errFakeClosed,
		ErrUnavailable:         errFakeUnavail,
		ErrBatch:               errFakeBatch,
		ErrTransactionsRefused: errFakeTxRefused,
		ErrorPrefix:            "fakeexporter",
		ReplyPrefix:            "fakeexporter: store replied ",
		KeyPrefix:              "p",
		HourlyRetention:        time.Hour,
		DialAnnouncer:          nil,
		Announce:               nil,
		DailyRetention:         0,
		LastUsedRetention:      0,
		Timeout:                0,
		MaxRemembered:          0,
		SequentialExec:         false,
	}
}

func newFakeClient() *fakeClient {
	return &fakeClient{
		hashes: map[string]map[string]int64{},
		kv:     map[string]string{},
	}
}

func (c *fakeClient) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.closes++

	return nil
}

func (c *fakeClient) Probe(context.Context) error {
	if c.probeFn != nil {
		return c.probeFn()
	}

	return nil
}

func (c *fakeClient) Replica(context.Context) (bool, error) {
	if c.roleFn != nil {
		return c.roleFn()
	}

	return false, nil
}

func (c *fakeClient) Set(_ context.Context, key, value string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.kv == nil {
		c.kv = map[string]string{}
	}

	c.kv[key] = value

	return nil
}

func (c *fakeClient) Get(_ context.Context, key string) (string, bool, error) {
	if c.getFn != nil {
		return c.getFn(key)
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	val, ok := c.kv[key]

	return val, ok, nil
}

func (c *fakeClient) Exec(_ context.Context, txs [][]kvusage.Op) []kvusage.TxResult {
	out := make([]kvusage.TxResult, 0, len(txs))

	for _, ops := range txs {
		if c.execFn != nil {
			out = append(out, c.execFn(ops))

			continue
		}

		c.apply(ops)

		out = append(out, kvusage.TxResult{ExecElems: make([]error, len(ops))})
	}

	return out
}

func (c *fakeClient) apply(ops []kvusage.Op) {
	c.mu.Lock()
	defer c.mu.Unlock()

	for i := range ops {
		switch ops[i].Kind {
		case kvusage.OpHIncrBy:
			if c.hashes[ops[i].Key] == nil {
				c.hashes[ops[i].Key] = map[string]int64{}
			}

			c.hashes[ops[i].Key][ops[i].Field] += ops[i].Increment
		case kvusage.OpSetEX:
			c.kv[ops[i].Key] = ops[i].Value
		case kvusage.OpExpireAt, kvusage.OpZAddGT, kvusage.OpPersist, kvusage.OpZRemRangeByScore:
		}
	}
}

func (c *fakeClient) kvValues() []string {
	c.mu.Lock()
	defer c.mu.Unlock()

	out := make([]string, 0, len(c.kv))
	for _, value := range c.kv {
		out = append(out, value)
	}

	return out
}

func (c *fakeClient) hash(key string) map[string]int64 {
	c.mu.Lock()
	defer c.mu.Unlock()

	return maps.Clone(c.hashes[key])
}

func TestOp_Verb(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		want string
		kind kvusage.OpKind
	}{
		{name: "hincrby", kind: kvusage.OpHIncrBy, want: "HINCRBY"},
		{name: "expireat", kind: kvusage.OpExpireAt, want: "EXPIREAT"},
		{name: "zadd", kind: kvusage.OpZAddGT, want: "ZADD"},
		{name: "persist", kind: kvusage.OpPersist, want: "PERSIST"},
		{name: "zremrangebyscore", kind: kvusage.OpZRemRangeByScore, want: "ZREMRANGEBYSCORE"},
		{name: "set", kind: kvusage.OpSetEX, want: "SET"},
		{name: "unknown", kind: kvusage.OpKind(255), want: "UNKNOWN"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, (&kvusage.Op{Kind: tt.kind}).Verb())
		})
	}
}

func TestNewServerError(t *testing.T) {
	t.Parallel()

	const (
		codeExecAbort = "EXECABORT"
		codeWrongType = "WRONGTYPE"
	)

	tests := []struct {
		name string
		code string
		raw  string
	}{
		{
			name: "execabort mentioning NOPERM",
			code: codeExecAbort,
			raw:  codeExecAbort + " Transaction discarded: NOPERM",
		},
		{
			name: "execabort without NOPERM",
			code: codeExecAbort,
			raw:  codeExecAbort + " Transaction discarded",
		},
		{name: "wrongtype reply", code: codeWrongType, raw: codeWrongType},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := kvusage.NewServerError(tt.code, tt.raw)
			assert.Equal(t, tt.code, err.Error())
		})
	}
}

func TestIsContextErr(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err  error
		name string
		want bool
	}{
		{name: "canceled", err: context.Canceled, want: true},
		{name: "deadline exceeded", err: context.DeadlineExceeded, want: true},
		{name: "other", err: errFakeUnavail, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, kvusage.IsContextErr(tt.err))
		})
	}
}

func TestEngine_Export(t *testing.T) {
	t.Parallel()

	now := time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC)
	used := now.Add(-time.Minute)

	tests := []exportCase{
		{
			name:        "commits partial refusal inside EXEC and counts losses",
			wantCountA:  5,
			wantDropped: 7,
			execFn: func(ops []kvusage.Op) kvusage.TxResult {
				elems := make([]error, len(ops))
				elems[1] = kvusage.NewServerError("WRONGTYPE", "WRONGTYPE")

				return kvusage.TxResult{ExecElems: elems}
			},
		},
		{
			name:        "permanent queue error drops the flag set",
			wantDropped: 12,
			execFn: func(ops []kvusage.Op) kvusage.TxResult {
				qErrs := make([]error, len(ops))
				qErrs[0] = kvusage.NewServerError("NOPERM", "NOPERM")

				return kvusage.TxResult{
					QueueErrs: qErrs,
					ExecErr:   kvusage.NewServerError("EXECABORT", "EXECABORT NOPERM"),
				}
			},
		},
		{
			name:    "transient error retries and returns ErrBatch",
			wantErr: errFakeBatch,
			execFn: func(_ []kvusage.Op) kvusage.TxResult {
				return kvusage.TxResult{ExecErr: kvusage.NewServerError("LOADING", "LOADING")}
			},
		},
		{
			name:    "EXECABORT quoting NOPERM without queue errors still reports NOPERM",
			wantErr: errFakeBatch,
			execFn: func(_ []kvusage.Op) kvusage.TxResult {
				return kvusage.TxResult{
					ExecErr: kvusage.NewServerError("EXECABORT", "EXECABORT Transaction discarded: NOPERM"),
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			runExportCase(t, &tt, now, used)
		})
	}
}

func runExportCase(t *testing.T, spec *exportCase, now, used time.Time) {
	t.Helper()

	client := newFakeClient()
	wirePartialExec(client, spec.execFn)

	eng := kvusage.New()
	cfg := testConfig(client, now)

	events := []exporter.ExportableEvent{
		exporter.NewUsageEvent(&exporter.UsageEventParams{
			FlagSet:     "s",
			Key:         "a",
			Count:       5,
			LastUsed:    used,
			WindowStart: used,
			WindowEnd:   used,
		}),
		exporter.NewUsageEvent(&exporter.UsageEventParams{
			FlagSet:     "s",
			Key:         "b",
			Count:       7,
			LastUsed:    used,
			WindowStart: used,
			WindowEnd:   used,
		}),
	}

	err := eng.Export(t.Context(), cfg, events)
	require.ErrorIs(t, err, spec.wantErr)
	assert.Equal(t, spec.wantDropped, eng.Dropped())
	assert.False(t, eng.MarkerRefused())
	assert.Zero(t, eng.Remembered())

	if spec.wantCountA > 0 {
		assert.Equal(t, map[string]int64{"a": spec.wantCountA},
			client.hash("p:v1:{s}:h:"+used.Format("2006-01-02T15")))
	}

	require.NoError(t, eng.Close())
	assert.Equal(t, 1, client.closes)
	require.ErrorIs(t, eng.Export(t.Context(), cfg, events), errFakeClosed)
}

func wirePartialExec(client *fakeClient, execFn func([]kvusage.Op) kvusage.TxResult) {
	if execFn == nil {
		return
	}

	client.execFn = func(ops []kvusage.Op) kvusage.TxResult {
		res := execFn(ops)
		if len(res.ExecElems) == len(ops) && res.ExecErr == nil {
			for i := range ops {
				if ops[i].Kind == kvusage.OpHIncrBy && res.ExecElems[i] == nil {
					client.apply([]kvusage.Op{ops[i]})
				}
			}
		}

		return res
	}
}

// TestEngine_Export_Announce: a client dialled with DialAnnouncer is announced on its first flush, and
// a client dialled with Dial is not announced.
func TestEngine_Export_Announce(t *testing.T) {
	t.Parallel()

	now := time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC)

	tests := []struct {
		name          string
		wantKey       string
		announcerDial bool
	}{
		{name: "dialled as an announcer", announcerDial: true, wantKey: "note"},
		{name: "dialled as a plain client"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := newFakeClient()
			cfg := testConfig(client, now)
			cfg.Announce = func(ctx context.Context, conn kvusage.Announcer) error {
				return conn.Set(ctx, "note", "retentions")
			}

			if tt.announcerDial {
				cfg.DialAnnouncer = func() (kvusage.Announcer, error) { return client, nil }
				cfg.Dial = nil
			}

			eng := kvusage.New()
			events := []exporter.ExportableEvent{
				exporter.NewUsageEvent(&exporter.UsageEventParams{
					FlagSet: "s", Key: "a", Count: 1, LastUsed: now, WindowStart: now,
				}),
			}

			require.NoError(t, eng.Export(t.Context(), cfg, events))
			require.NoError(t, eng.Export(t.Context(), cfg, events))

			client.mu.Lock()
			defer client.mu.Unlock()

			if tt.wantKey == "" {
				assert.NotContains(t, client.kv, "note")

				return
			}

			assert.Equal(t, "retentions", client.kv[tt.wantKey])
		})
	}
}
