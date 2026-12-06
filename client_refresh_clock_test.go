package semaphore_test

import (
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/retriever/fileretriever"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	// refreshWait bounds a wait for the poll to refresh the cache: the poll ticks in real time (one second).
	refreshWait = 30 * time.Second
	// quietWait is how long a test watches for a refresh that must not come.
	quietWait = 500 * time.Millisecond
)

// The cache refresh date is the date of the clock at the last refresh. The clock of these tests moves only when a test
// moves it, so a refresh that happens is seen as a later date, and no real time has to pass for the date to differ.

func TestClient_GetCacheRefreshDate_PollRefreshes(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		gff, err := semaphore.New(&semaphore.Config{
			PollingInterval: time.Second,
			Retriever:       &fileretriever.Retriever{Path: fixtures.FlagConfigYAMLPath},
		})
		require.NoError(t, err)

		defer gff.Close()

		first := gff.GetCacheRefreshDate()
		assert.Equal(t, clocktest.Instant(), first)

		control.StepWall(time.Minute)

		require.Eventually(t, func() bool { return first.Before(gff.GetCacheRefreshDate()) },
			refreshWait, 50*time.Millisecond, "the cache was never refreshed by the background updater")
	})
}

func TestClient_GetCacheRefreshDate_NotBeforeTheInterval(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		gff, err := semaphore.New(&semaphore.Config{
			PollingInterval: 30 * time.Second,
			Retriever:       &fileretriever.Retriever{Path: fixtures.FlagConfigYAMLPath},
		})
		require.NoError(t, err)

		defer gff.Close()

		first := gff.GetCacheRefreshDate()

		control.StepWall(time.Minute)

		require.Never(t, func() bool { return first.Before(gff.GetCacheRefreshDate()) },
			quietWait, 50*time.Millisecond, "the cache was refreshed even though the polling interval had not elapsed")
	})
}

func TestClient_GetCacheRefreshDate_Offline(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		gff, err := semaphore.New(&semaphore.Config{
			PollingInterval: 30 * time.Second,
			Retriever:       &fileretriever.Retriever{Path: fixtures.FlagConfigYAMLPath},
			Offline:         true,
		})
		require.NoError(t, err)

		defer gff.Close()

		first := gff.GetCacheRefreshDate()

		control.StepWall(time.Minute)

		require.Never(t, func() bool { return first.Before(gff.GetCacheRefreshDate()) },
			quietWait, 50*time.Millisecond, "an offline client refreshed its cache")
	})
}

func TestStartWithNegativeIntervalToDisablePolling(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		content, err := os.ReadFile(fixtures.FlagConfigYAMLPath)
		require.NoError(t, err)

		tempFile, err := os.CreateTemp(t.TempDir(), "")
		require.NoError(t, err)

		defer func() { _ = os.Remove(tempFile.Name()) }()

		require.NoError(t, os.WriteFile(tempFile.Name(), content, 0o600))

		goff, err := semaphore.New(&semaphore.Config{
			PollingInterval: -1 * time.Second,
			Retriever:       &fileretriever.Retriever{Path: tempFile.Name()},
			LeveledLogger:   slog.Default(),
		})
		require.NoError(t, err)

		cacheRefresh := goff.GetCacheRefreshDate()

		// the file changes and the clock moves: nothing polls, so nothing refreshes
		newContent, err := os.ReadFile(flagConfigSecondFile)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(tempFile.Name(), newContent, 0o600))

		control.StepWall(time.Minute)

		require.Never(t, func() bool { return !cacheRefresh.Equal(goff.GetCacheRefreshDate()) },
			quietWait, 50*time.Millisecond, "polling is disabled and the cache was refreshed")

		// a forced refresh does refresh it, at the date of the clock
		goff.ForceRefresh()
		assert.Equal(t, cacheRefresh.Add(time.Minute), goff.GetCacheRefreshDate())
	})
}

func Test_ForceRefreshCache(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		tempFile, err := os.CreateTemp(t.TempDir(), "")
		require.NoError(t, err)
		// close the handle before reusing/removing it: Windows cannot write to or delete a file that is still open
		require.NoError(t, tempFile.Close())

		content, err := os.ReadFile(fixtures.FlagConfigYAMLPath)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(tempFile.Name(), content, 0o600))

		gffClient, err := semaphore.New(&semaphore.Config{
			PollingInterval: 15 * time.Minute,
			Retriever:       &fileretriever.Retriever{Path: tempFile.Name()},
			LeveledLogger:   slog.Default(),
			Offline:         false,
		})
		require.NoError(t, err)

		defer gffClient.Close()

		refreshTime := gffClient.GetCacheRefreshDate()

		// modify the file: the cache is not refreshed by it
		newContent, err := os.ReadFile(flagConfigSecondFile)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(tempFile.Name(), newContent, 0o600))
		assert.Equal(t, refreshTime, gffClient.GetCacheRefreshDate())

		// the forced refresh lands on the date of the clock
		control.StepWall(time.Minute)
		gffClient.ForceRefresh()
		assert.Equal(t, refreshTime.Add(time.Minute), gffClient.GetCacheRefreshDate())

		gffClient.SetOffline(true)
		gffClient.ForceRefresh()
		assert.Equal(t, time.Time{}, gffClient.GetCacheRefreshDate())
	})
}
