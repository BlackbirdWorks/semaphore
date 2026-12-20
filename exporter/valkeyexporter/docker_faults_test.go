//go:build docker

package valkeyexporter_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/testproxy"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/pkgs/valkeyerr"
)

const (
	// faultTimeout is the time one flush has in a fault row: a held answer outlasts it.
	faultTimeout = 500 * time.Millisecond
	// faultBound bounds every wait of a row that needs the server to have done something.
	faultBound = 20 * time.Second
	faultTick  = 20 * time.Millisecond
)

// faultRig is a real server with a proxy in front of it. The exporter dials the proxy, the test reads the server
// directly.
type faultRig struct {
	proxy *testproxy.Proxy
	admin valkey.Client
	srv   *segmenttest.Server
}

func newFaultRig(t *testing.T, image string) *faultRig {
	t.Helper()

	srv := segmenttest.StartServer(t, image)

	proxy, err := testproxy.Start(srv.Addrs[0])
	require.NoError(t, err)
	t.Cleanup(proxy.Close)

	admin, err := valkey.NewClient(srv.ValkeyOption())
	require.NoError(t, err)
	t.Cleanup(admin.Close)

	return &faultRig{srv: srv, proxy: proxy, admin: admin}
}

// exporter dials the proxy with the client of the library as it is by default: its retries are ON (the worst case for a
// transaction). valkey-go sends a command again only when every command of the call is a read, so a transaction is
// never sent again; these rows show it on a real server.
func (r *faultRig) exporter(username, password string) *valkeyexporter.Exporter {
	option := r.srv.ValkeyOption()
	option.InitAddress = []string{r.proxy.Addr()}
	option.DisableRetry = false
	option.Username, option.Password = username, password

	return &valkeyexporter.Exporter{
		Dial:      func() (valkey.Client, error) { return valkey.NewClient(option) },
		KeyPrefix: "p", HourlyRetention: time.Hour, Now: now, Timeout: faultTimeout,
	}
}

// hash reads the hourly hash of a flag set from the server itself.
func (r *faultRig) hash(t *testing.T, set string) map[string]int64 {
	t.Helper()

	got, err := r.admin.Do(t.Context(),
		r.admin.B().Hgetall().Key(hourKey("p", set, hourOf(now().Add(-time.Minute)))).Build()).AsIntMap()
	if err != nil {
		return map[string]int64{}
	}

	return got
}

// appliedBy is true once the server holds the count: it did the work.
func (r *faultRig) appliedBy(t *testing.T, set, field string, count int64) func() bool {
	t.Helper()

	return func() bool { return r.hash(t, set)[field] == count }
}

func servers() map[string]string {
	return map[string]string{bootstrap.ExporterValkey: segmenttest.ValkeyImage, "redis": segmenttest.RedisImage}
}

// TestExporter_Export_RealServerReplyHeldPastTheTimeout: the server applies a transaction and its answer is held past
// the time of the flush. The count is stored once, and when the answer path is open again the next export finds the
// delivery marker and sends nothing: the count stays once.
func TestExporter_Export_RealServerReplyHeldPastTheTimeout(t *testing.T) {
	t.Parallel()

	for name, image := range servers() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			rig := newFaultRig(t, image)
			exp := rig.exporter("", "")

			t.Cleanup(func() { assert.NoError(t, exp.Close()) })

			used := now().Add(-time.Minute)

			// the first export opens the connection
			require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usage("warm", "w", 1, used)}))

			release := rig.proxy.HoldReplies("EXEC")
			batch := []exporter.ExportableEvent{usage("s", "f", 5, used)}

			require.Error(t, exp.Export(t.Context(), batch), "the answer did not come in time")

			// the real wait: the request was sent before the flush gave up, and the server applies it at once
			require.Eventually(t, rig.appliedBy(t, "s", "f", 5), faultBound, faultTick)

			release()

			require.NoError(t, exp.Export(t.Context(), batch), "the marker settles the lost answer")
			assert.Equal(t, map[string]int64{"f": 5}, rig.hash(t, "s"), "applied once, never twice")
			assert.Zero(t, exp.Dropped())
			assert.Zero(t, exp.Remembered())
		})
	}
}

// TestExporter_Export_RealServerConnectionCutAfterExec: the connection is cut after the server applied the transaction
// and before its answer came, with the retries of the client on and time left in the flush. The client does not send
// the transaction again, and the marker settles it: the count is stored once.
func TestExporter_Export_RealServerConnectionCutAfterExec(t *testing.T) {
	t.Parallel()

	for name, image := range servers() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			rig := newFaultRig(t, image)
			exp := rig.exporter("", "")

			t.Cleanup(func() { assert.NoError(t, exp.Close()) })

			used := now().Add(-time.Minute)

			require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usage("warm", "w", 1, used)}))

			release := rig.proxy.HoldReplies("EXEC")
			batch := []exporter.ExportableEvent{usage("s", "f", 5, used)}
			done := make(chan error, 1)

			go func() { done <- exp.Export(t.Context(), batch) }()

			require.Eventually(t, rig.appliedBy(t, "s", "f", 5), faultBound, faultTick)

			// the answer is lost with the connection. The hold lasts for that connection only, so the engine's second round
			// asks for the marker on a new one and settles the lost answer within this very export
			rig.proxy.Cut()
			require.NoError(t, <-done, "the marker settles the lost answer")
			release()

			assert.Equal(t, map[string]int64{"f": 5}, rig.hash(t, "s"), "applied once, never twice")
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
		wantGood    map[string]int64
		name        string
		acl         []string
		wantDropped int64
		wantBadKept bool
	}{
		{
			name: "MULTI refused stops at the probe: nothing is sent", acl: []string{"-multi"},
			wantErr: valkeyexporter.ErrTransactionsRefused, wantGood: map[string]int64{},
		},
		{
			// the refusal of EXPIREAT at queue time aborts each transaction (EXECABORT): none runs, the counts are
			// dropped for good, none is applied
			name: "a queued command refused aborts the transaction", acl: []string{"-expireat"},
			wantGood: map[string]int64{}, wantDropped: 7,
		},
		{
			name: "WRONGTYPE inside EXEC drops that count and applies the other set once",
			prepare: func(t *testing.T, rig *faultRig) {
				t.Helper()

				key := hourKey("p", "bad", hourOf(now().Add(-time.Minute)))
				require.NoError(t, rig.admin.Do(t.Context(), rig.admin.B().Set().Key(key).Value("x").Build()).Error())
			},
			wantGood: map[string]int64{"g": 3}, wantDropped: 4, wantBadKept: true,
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

				acl := rig.admin.B().Arbitrary("ACL", "SETUSER", user, "on", ">pw", "~*", "+@all").Args(tt.acl...)
				require.NoError(t, rig.admin.Do(t.Context(), acl.Build()).Error())

				exp := rig.exporter(user, "pw")

				t.Cleanup(func() { assert.NoError(t, exp.Close()) })

				used := now().Add(-time.Minute)
				batch := []exporter.ExportableEvent{usage("bad", "f", 4, used), usage("good", "g", 3, used)}

				err := exp.Export(t.Context(), batch)
				if tt.wantErr != nil {
					require.ErrorIs(t, err, tt.wantErr)
				} else {
					require.NoError(t, err)
				}

				assert.Equal(t, tt.wantGood, rig.hash(t, "good"))
				assert.Equal(t, tt.wantDropped, exp.Dropped())
				assert.Zero(t, exp.Remembered())

				badKey := hourKey("p", "bad", hourOf(used))
				held, getErr := rig.admin.Do(t.Context(), rig.admin.B().Get().Key(badKey).Build()).ToString()

				if tt.wantBadKept {
					require.NoError(t, getErr)
					assert.Equal(t, "x", held, "the key of the other type is untouched")
				} else {
					assert.True(t, valkeyerr.IsNil(getErr), fmt.Sprint("nothing was applied: ", getErr))
					assert.Empty(t, rig.hash(t, "bad"))
				}
			})
		}
	}
}

// TestExporter_Export_RealServerRestart: every connection is cut and new ones are refused while a flush runs, then the
// path is restored. The flush during the outage fails and stores nothing; the next flush on the same exporter delivers
// every count exactly once.
func TestExporter_Export_RealServerRestart(t *testing.T) {
	t.Parallel()

	for name, image := range servers() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			rig := newFaultRig(t, image)
			exp := rig.exporter("", "")

			t.Cleanup(func() { assert.NoError(t, exp.Close()) })

			used := now().Add(-time.Minute)

			require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usage("warm", "w", 1, used)}))

			batch := []exporter.ExportableEvent{usage("s", "f", 5, used), usage("s", "g", 2, used)}

			rig.proxy.SetRefuse(true)
			rig.proxy.Cut()

			require.Error(t, exp.Export(t.Context(), batch), "the flush during the outage fails")
			assert.Empty(t, rig.hash(t, "s"), "nothing was stored")

			rig.proxy.SetRefuse(false)

			require.NoError(t, exp.Export(t.Context(), batch), "the next flush on the same exporter works")
			assert.Equal(t, map[string]int64{"f": 5, "g": 2}, rig.hash(t, "s"), "every count once")
			assert.Zero(t, exp.Dropped())
			assert.Zero(t, exp.Remembered())
		})
	}
}
