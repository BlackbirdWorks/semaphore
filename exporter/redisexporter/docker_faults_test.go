//go:build docker

package redisexporter_test

import (
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/redisexporter"
	"github.com/blackbirdworks/semaphore/internal/testproxy"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

const (
	// faultReadTimeout is the read timeout of the client of a fault row: the held reply outlasts it.
	faultReadTimeout = 300 * time.Millisecond
	// faultBound bounds every wait of a row that needs the server to have done something.
	faultBound = 20 * time.Second
	faultTick  = 20 * time.Millisecond
)

// faultRig is a real server with a proxy in front of it. The exporter dials the proxy, the test reads the server
// directly.
type faultRig struct {
	srv   *segmenttest.Server
	proxy *testproxy.Proxy
	admin *redis.Client
}

func newFaultRig(t *testing.T, image string) *faultRig {
	t.Helper()

	srv := segmenttest.StartServer(t, image)

	proxy, err := testproxy.Start(srv.Addrs[0])
	require.NoError(t, err)
	t.Cleanup(proxy.Close)

	admin := redis.NewClient(&redis.Options{Addr: srv.Addrs[0], MaxRetries: -1})

	t.Cleanup(func() { assert.NoError(t, admin.Close()) })

	return &faultRig{srv: srv, proxy: proxy, admin: admin}
}

// options are the options of the client of the exporter: through the proxy, no retries (the only setting that the
// exporter accepts), a read timeout that a held reply outlasts.
func (r *faultRig) options(username, password string) *redis.Options {
	return &redis.Options{
		Addr: r.proxy.Addr(), Username: username, Password: password, MaxRetries: -1,
		ReadTimeout: faultReadTimeout, ContextTimeoutEnabled: true,
	}
}

func (*faultRig) exporter(opts *redis.Options) *redisexporter.Exporter {
	return &redisexporter.Exporter{
		Dial:      func() (redis.UniversalClient, error) { return redis.NewClient(opts), nil },
		KeyPrefix: "p", HourlyRetention: time.Hour, Now: now, Timeout: faultBound,
	}
}

// counts reads the hourly hash of a flag set from the server itself.
func (r *faultRig) counts(t *testing.T, set string) map[string]string {
	t.Helper()

	got, err := r.admin.HGetAll(t.Context(), hourKey(set, now().Add(-time.Minute))).Result()
	require.NoError(t, err)

	return got
}

// appliedBy is true once the hash of the flag set holds the field with the count: the server did the work.
func (r *faultRig) appliedBy(t *testing.T, set, field, count string) func() bool {
	t.Helper()

	return func() bool {
		return r.admin.HGet(t.Context(), hourKey(set, now().Add(-time.Minute)), field).Val() == count
	}
}

func servers() map[string]string {
	return map[string]string{"redis": segmenttest.RedisImage, "valkey": segmenttest.ValkeyImage}
}

// TestExporter_Export_RealServerReplyHeldPastTheTimeout: the server applies a transaction and its answer is held past
// the read timeout of the client. The client gives up and does not send it again (a resend would leave twice the
// count: with go-redis retries on, one export of 5 left 10, and the exporter was told "applied"), so the hash holds the
// count once; the delivery marker settles the lost answer.
func TestExporter_Export_RealServerReplyHeldPastTheTimeout(t *testing.T) {
	t.Parallel()

	for name, image := range servers() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			rig := newFaultRig(t, image)
			exp := rig.exporter(rig.options("", ""))

			t.Cleanup(func() { assert.NoError(t, exp.Close()) })

			used := now().Add(-time.Minute)

			// the first export opens the connection and settles the probe of the transaction
			require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usage("warm", "w", 1, used)}))

			release := rig.proxy.HoldReplies("EXEC")
			t.Cleanup(release)

			batch := []exporter.ExportableEvent{usage("s", "f", 5, used)}

			// the real wait is the read timeout of the client: the answer of the transaction does not come, the client
			// gives up and drops that connection (it does not send the transaction again), and the second round of this
			// export asks for the delivery marker on a new connection, which is not held, and settles the lost answer
			require.NoError(t, exp.Export(t.Context(), batch))
			assert.Equal(t, map[string]string{"f": "5"}, rig.counts(t, "s"), "applied once, never twice")
			assert.Zero(t, exp.Dropped())
			assert.Zero(t, exp.Remembered())
			assert.GreaterOrEqual(t, exp.RoundTrips(), int64(4), "the transaction and the read of its marker were sent")
		})
	}
}

// TestExporter_Export_RealServerConnectionCutAfterExec: the connection is cut after the server applied the transaction
// and before its answer came. The marker settles it: the count is stored once.
func TestExporter_Export_RealServerConnectionCutAfterExec(t *testing.T) {
	t.Parallel()

	for name, image := range servers() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			rig := newFaultRig(t, image)
			exp := rig.exporter(rig.options("", ""))

			t.Cleanup(func() { assert.NoError(t, exp.Close()) })

			used := now().Add(-time.Minute)

			require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usage("warm", "w", 1, used)}))

			release := rig.proxy.HoldReplies("EXEC")
			batch := []exporter.ExportableEvent{usage("s", "f", 5, used)}
			done := make(chan error, 1)

			go func() { done <- exp.Export(t.Context(), batch) }()

			require.Eventually(t, rig.appliedBy(t, "s", "f", "5"), faultBound, faultTick)

			// the answer is lost with the connection. The hold lasts for that connection only, so the engine's second round
			// asks for the marker on a new one and settles the lost answer within this very export
			rig.proxy.Cut()
			require.NoError(t, <-done, "the marker settles the lost answer")
			release()

			assert.Equal(t, map[string]string{"f": "5"}, rig.counts(t, "s"), "applied once, never twice")
			assert.Zero(t, exp.Dropped())
			assert.Zero(t, exp.Remembered())
		})
	}
}

// TestExporter_Export_RealServerRefusals: what the server refuses, on a real server, is reported as its class, never
// half applied and never counted twice. The batch has two flag sets, "bad" (flag f, 4) and "good" (flag g, 3).
func TestExporter_Export_RealServerRefusals(t *testing.T) {
	t.Parallel()

	user := testsecret.Decode("dGVzdGVy")

	tests := []struct {
		prepare     func(t *testing.T, rig *faultRig)
		wantErr     error
		wantGood    map[string]string
		name        string
		acl         []string
		wantDropped int64
		wantBadKept bool
	}{
		{
			name: "MULTI refused stops at the probe: nothing is sent", acl: []string{"-multi"},
			wantErr: redisexporter.ErrTransactionsRefused, wantGood: map[string]string{},
		},
		{
			// the refusal of EXPIREAT at queue time aborts each transaction (EXECABORT): none runs, the counts are
			// dropped for good, none is applied
			name: "a queued command refused aborts the transaction", acl: []string{"-expireat"},
			wantGood: map[string]string{}, wantDropped: 7,
		},
		{
			name: "WRONGTYPE inside EXEC drops that count and applies the other set once",
			prepare: func(t *testing.T, rig *faultRig) {
				t.Helper()

				require.NoError(t, rig.admin.Set(t.Context(), hourKey("bad", now().Add(-time.Minute)), "x", 0).Err())
			},
			wantGood: map[string]string{"g": "3"}, wantDropped: 4, wantBadKept: true,
		},
	}

	for name, image := range servers() {
		for _, tt := range tests {
			t.Run(name+"/"+tt.name, func(t *testing.T) {
				t.Parallel()

				rig := newFaultRig(t, image)

				if tt.prepare != nil {
					tt.prepare(t, rig)
				}

				rules := append([]any{"ACL", "SETUSER", user, "on", ">pw", "~*", "+@all"}, anys(tt.acl)...)
				require.NoError(t, rig.admin.Do(t.Context(), rules...).Err())

				exp := rig.exporter(rig.options(user, "pw"))

				t.Cleanup(func() { assert.NoError(t, exp.Close()) })

				used := now().Add(-time.Minute)
				batch := []exporter.ExportableEvent{usage("bad", "f", 4, used), usage("good", "g", 3, used)}

				err := exp.Export(t.Context(), batch)
				if tt.wantErr != nil {
					require.ErrorIs(t, err, tt.wantErr)
				} else {
					require.NoError(t, err)
				}

				assert.Equal(t, tt.wantGood, rig.counts(t, "good"))
				assert.Equal(t, tt.wantDropped, exp.Dropped())
				assert.Zero(t, exp.Remembered())

				badKey := hourKey("bad", used)
				if tt.wantBadKept {
					assert.Equal(
						t,
						"x",
						rig.admin.Get(t.Context(), badKey).Val(),
						"the key of the other type is untouched",
					)
				} else {
					assert.Zero(t, rig.admin.Exists(t.Context(), badKey).Val(), "nothing was applied")
				}
			})
		}
	}
}

func anys(in []string) []any {
	out := make([]any, len(in))
	for i, s := range in {
		out[i] = s
	}

	return out
}
