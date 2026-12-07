package postgresstore_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/testhelpers/pgfake"
)

func TestStore_Get_StandbyIsFoundBySnapshotWithinTheInterval(t *testing.T) {
	t.Parallel()

	env := newRig(t, pgfake.StampTrigger)
	env.put(flagA, `{"v":"1"}`, baseMs)

	_, err := env.get(t.Context())
	require.NoError(t, err)

	_, err = env.get(t.Context())
	require.ErrorIs(t, err, objectstore.ErrNotModified)
	require.Equal(t, 1, env.stats(t).DeltaPasses)

	// the server is a standby now (a multi-host URI reached another host); the catalog is not asked again before the
	// backstop interval
	env.srv.SetStandby(true)
	env.srv.SetClock(baseMs + minute)
	env.put(flagA, `{"v":"2"}`, baseMs+minute)

	got, err := env.get(t.Context())
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"v":"2"}}`, string(got.Bytes))
	assert.Equal(t, 1, env.stats(t).DeltaPasses, "the delta of a standby is not committed")
	assert.True(t, hasLine(env.logs, "WARN", "hot standby"))

	_, err = env.get(t.Context())
	require.ErrorIs(t, err, objectstore.ErrNotModified)

	statements := env.srv.Statements()
	assert.NotContains(t, statements[len(statements)-1], "updated_at", "the plain statement from now on")
	assert.Len(t, env.srv.Probes(), 1, "no new catalog statement was needed")
}

func TestStore_Get_FailedProbeKeepsTheNewerCapability(t *testing.T) {
	t.Parallel()

	env := newRig(t, pgfake.StampTrigger)
	env.put(flagA, `{"v":"1"}`, baseMs)
	env.srv.Upsert("", table, pgfake.JSON(flagA, `{"v":"other"}`).InFlagset("other").At(baseMs))

	_, err := env.get(t.Context())
	require.NoError(t, err)

	// the interval is over: the next pass of each file asks the catalog
	env.env.advance(time.Hour)

	var first atomic.Bool

	blocked, release := make(chan struct{}), make(chan struct{})

	env.srv.InjectProbe(pgfake.FaultPermission)
	env.srv.Hold(func(ctx context.Context) error {
		if first.CompareAndSwap(false, true) {
			close(blocked)

			select {
			case <-release:
			case <-ctx.Done():
			}
		}

		return nil
	})

	done := make(chan error, 1)

	go func() {
		_, getErr := env.get(context.Background())
		done <- getErr
	}()

	<-blocked

	// the other file asks the catalog while the first probe waits, and finds that the trigger is gone
	env.srv.InjectProbe(pgfake.FaultNone)
	env.srv.SetStamping("", table, pgfake.StampColumn)

	_, err = env.store.Get(t.Context(), objectstore.GetRequest{Key: otherKey, Limit: limit})
	require.NoError(t, err)
	close(release)

	failed := <-done
	if failed != nil {
		require.ErrorIs(t, failed, objectstore.ErrNotModified, "the failed probe keeps a held answer")
	}

	_, err = env.store.Get(t.Context(), objectstore.GetRequest{Key: otherKey, Limit: limit})
	require.NoError(t, err)

	statements := env.srv.Statements()
	assert.NotContains(t, statements[len(statements)-1], "updated_at", "the demotion stands")
}
