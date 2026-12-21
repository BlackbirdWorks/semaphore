//go:build docker

package valkeyexporter_test

import (
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// oldACL is the command list that the guide named before the delivery markers: no SET and no GET.
const oldACL = "-@all +multi +exec +discard +hincrby +expireat +zadd +zremrangebyscore +persist ~p:*"

// TestExporter_Export_RealServerOldACL: on a real server, a user with the permissions of the guide before the markers
// (no SET, no GET) loses no count: the set is sent again at once without the marker, one WARN says what to grant, and
// when the permissions are given the exporter writes markers again (one INFO). A user that may SET but not GET counts
// a lost answer twice (at least once) and the exporter says so the same way.
func TestExporter_Export_RealServerOldACL(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// acl is the list of permissions of the user.
		acl string
		// lose makes the first transaction applied and its answer lost.
		lose bool
		// want is the count on the server after the first flush.
		want int64
	}{
		{name: "no SET", acl: oldACL, want: 3},
		{name: "SET but no GET", acl: oldACL + " +set", lose: true, want: 6},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := segmenttest.StartServer(t, segmenttest.ValkeyImage)

			admin, err := valkey.NewClient(srv.ValkeyOption())
			require.NoError(t, err)
			t.Cleanup(admin.Close)

			acl := func(rules string) {
				cmd := admin.B().
					Arbitrary("ACL", "SETUSER", "tester", "reset", "on", ">pw").
					Args(strings.Fields(rules)...)
				require.NoError(t, admin.Do(t.Context(), cmd.Build()).Error())
			}

			acl(tt.acl)

			option := srv.ValkeyOption()
			option.Username, option.Password = testsecret.Decode("dGVzdGVy"), "pw"

			arm := &atomic.Bool{}
			arm.Store(tt.lose)

			clk := &stepClock{}
			exp := hourOnly(env{dial: func() (valkey.Client, error) {
				client, dialErr := valkey.NewClient(option)
				if dialErr != nil {
					return nil, fmt.Errorf("client: %w", dialErr)
				}

				return answerLost{Client: client, arm: arm}, nil
			}})
			exp.Now = clk.now

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = exp.Close() })

			logger, logs := slogutil.NewObserver(-8)
			ctx := logctx.With(t.Context(), logger)
			used := now().Add(-time.Minute)
			key := hourKey("p", "s", hourOf(used))

			require.NoError(t, exp.Export(ctx, []exporter.ExportableEvent{usage("s", "a", 3, used)}))
			assert.Equal(t, tt.want, readAll(t, admin, "p")[key].Hash["a"])
			assert.Zero(t, exp.Dropped(), "nothing is dropped")
			assert.True(t, exp.MarkerRefused())

			require.NoError(t, exp.Export(ctx, []exporter.ExportableEvent{usage("s", "a", 4, used)}))
			assert.Equal(t, tt.want+4, readAll(t, admin, "p")[key].Hash["a"])
			assert.Equal(t, 1, logs.FilterMessageSnippet("runs without delivery markers").Len(), "one WARN")

			acl(tt.acl + " +set +get")
			clk.advance(11 * time.Minute)
			// a refusal of GET clears only when a GET is answered: the next answer is lost, so that the marker is read
			arm.Store(tt.lose)

			require.NoError(t, exp.Export(ctx, []exporter.ExportableEvent{usage("s", "a", 5, used)}))
			assert.Equal(t, tt.want+9, readAll(t, admin, "p")[key].Hash["a"])
			assert.False(t, exp.MarkerRefused(), "the server accepts the marker again")
			assert.Equal(t, 1, logs.FilterMessageSnippet("writes its delivery markers again").Len(), "one INFO")
			assert.Equal(t, 1, logs.FilterMessageSnippet("runs without delivery markers").Len(), "still one WARN")
			assert.Zero(t, exp.Dropped())
		})
	}
}
