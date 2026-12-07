package semaphore_test

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/retriever/fileretriever"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const offlineTestInterval = 30 * time.Second

// An offline client reads no retriever on a tick of its poll, and reads again at the first tick after it is back
// online. The time of the tests is the time of the synctest bubble.

func TestClient_SetOffline_StopsAndResumesPolling(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, _ *clocktest.Control) {
				t.Helper()

				synctest.Test(t, func(t *testing.T) {
					retriever := &countingRetriever{file: fileretriever.Retriever{Path: fixtures.FlagConfigYAMLPath}}

					client, err := semaphore.New(&semaphore.Config{PollingInterval: offlineTestInterval, Retriever: retriever})
					require.NoError(t, err)

					defer client.Close()

					require.Equal(t, int64(1), retriever.calls.Load(), "the client reads its retriever once when it starts")

					time.Sleep(offlineTestInterval)
					synctest.Wait()
					require.Equal(t, int64(2), retriever.calls.Load(), "an online client polls at each tick")

					client.SetOffline(true)
					time.Sleep(5 * offlineTestInterval)
					synctest.Wait()
					assert.Equal(t, int64(2), retriever.calls.Load(), "an offline client read its retriever")

					client.SetOffline(false)
					time.Sleep(offlineTestInterval)
					synctest.Wait()
					assert.Equal(t, int64(3), retriever.calls.Load(), "a client back online did not poll again")

					time.Sleep(2 * offlineTestInterval)
					synctest.Wait()
					assert.Equal(t, int64(5), retriever.calls.Load(), "a client back online polls at each tick")
				})
			})
}

func TestClient_CreatedOffline(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, _ *clocktest.Control) {
		t.Helper()

		synctest.Test(t, func(t *testing.T) {
			retriever := &countingRetriever{file: fileretriever.Retriever{Path: fixtures.FlagConfigYAMLPath}}

			client, err := semaphore.New(&semaphore.Config{
				PollingInterval: offlineTestInterval,
				Retriever:       retriever,
				Offline:         true,
			})
			require.NoError(t, err)

			time.Sleep(5 * offlineTestInterval)
			synctest.Wait()

			assert.Zero(t, retriever.calls.Load(), "an offline client read its retriever")
			assert.False(t, client.ForceRefresh(), "an offline client refreshed")
			assert.Zero(t, retriever.calls.Load(), "ForceRefresh of an offline client read its retriever")

			// it has no retriever to give back: going online and offline again changes nothing
			client.SetOffline(false)
			assert.False(t, client.ForceRefresh())
			assert.True(t, client.GetCacheRefreshDate().IsZero())
			client.SetOffline(true)

			time.Sleep(5 * offlineTestInterval)
			synctest.Wait()
			assert.Zero(t, retriever.calls.Load())

			client.Close()
		})
	})
}

func TestClient_ForceRefreshWhileOffline(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, _ *clocktest.Control) {
		t.Helper()

		synctest.Test(t, func(t *testing.T) {
			retriever := &countingRetriever{file: fileretriever.Retriever{Path: fixtures.FlagConfigYAMLPath}}

			client, err := semaphore.New(&semaphore.Config{PollingInterval: offlineTestInterval, Retriever: retriever})
			require.NoError(t, err)

			defer client.Close()

			client.SetOffline(true)

			assert.False(t, client.ForceRefresh(), "an offline client does not refresh")
			assert.Equal(t, int64(1), retriever.calls.Load(), "ForceRefresh of an offline client read its retriever")

			client.SetOffline(false)

			assert.True(t, client.ForceRefresh(), "a client back online refreshes")
			assert.Equal(t, int64(2), retriever.calls.Load())
		})
	})
}

func TestClient_CloseStopsPollingOfAPausedClient(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, _ *clocktest.Control) {
		t.Helper()

		// synctest.Test fails when a goroutine of the client outlives the call: the paused poll must end with Close
		synctest.Test(t, func(t *testing.T) {
			retriever := &countingRetriever{file: fileretriever.Retriever{Path: fixtures.FlagConfigYAMLPath}}

			client, err := semaphore.New(&semaphore.Config{PollingInterval: offlineTestInterval, Retriever: retriever})
			require.NoError(t, err)

			client.SetOffline(true)
			client.Close()

			time.Sleep(5 * offlineTestInterval)
			synctest.Wait()
			assert.Equal(t, int64(1), retriever.calls.Load())
		})
	})
}
