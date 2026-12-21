package semaphore_test

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"sync/atomic"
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

// The cache refresh date is the date of the clock at the last refresh. The clock of these tests moves only when a test
// moves it, so a refresh that happens is seen as a later date, and no real time has to pass for the date to differ.

// The poll ticks on the time of the synctest bubble, so each test moves time with Sleep and settles with Wait: the
// client lives and ends inside the bubble, and the assertions are exact.

// countingRetriever reads a file and counts its reads, so a test can tell whether a client polls at all.
type countingRetriever struct {
	file  fileretriever.Retriever
	calls atomic.Int64
}

func (r *countingRetriever) Retrieve(ctx context.Context) ([]byte, error) {
	r.calls.Add(1)

	body, err := r.file.Retrieve(ctx)
	if err != nil {
		return nil, fmt.Errorf("read the file: %w", err)
	}

	return body, nil
}

func TestClient_CacheRefreshDate_PollRefreshes(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		synctest.Test(t, func(t *testing.T) {
			gff, err := semaphore.New(&semaphore.Config{
				PollingInterval:                 time.Second,
				Retriever:                       &fileretriever.Retriever{Path: fixtures.FlagConfigYAMLPath},
				LeveledLogger:                   nil,
				Name:                            nil,
				EvaluationContextEnrichment:     nil,
				Segments:                        nil,
				SegmentProvider:                 nil,
				PersistentFlagConfigurationFile: "",
				FileFormat:                      "",
				Environment:                     "",
				Notifiers:                       nil,
				DataExporters:                   nil,
				Retrievers:                      nil,
				DataExporter: semaphore.DataExporter{
					Exporter:          nil,
					ExporterEventType: "",
					FlushInterval:     0,
					MaxEventInMemory:  0,
					MaxQueuedEvents:   0,
				},
				EventQueueSize:             0,
				ExporterCleanQueueInterval: 0,
				StartWithRetrieverError:    false,
				Offline:                    false,
				DisableNotifierOnInit:      false,
				EnablePollingJitter:        false,
			})
			require.NoError(t, err)

			defer gff.Close()

			first := gff.CacheRefreshDate()
			assert.Equal(t, clocktest.Instant(), first)

			control.StepWall(time.Minute)
			time.Sleep(time.Second)
			synctest.Wait()

			assert.Equal(t, first.Add(time.Minute), gff.CacheRefreshDate(),
				"the cache was not refreshed by the background updater at the first tick")
		})
	})
}

func TestClient_CacheRefreshDate_NotBeforeTheInterval(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		synctest.Test(t, func(t *testing.T) {
			gff, err := semaphore.New(&semaphore.Config{
				PollingInterval:                 30 * time.Second,
				Retriever:                       &fileretriever.Retriever{Path: fixtures.FlagConfigYAMLPath},
				LeveledLogger:                   nil,
				Name:                            nil,
				EvaluationContextEnrichment:     nil,
				Segments:                        nil,
				SegmentProvider:                 nil,
				PersistentFlagConfigurationFile: "",
				FileFormat:                      "",
				Environment:                     "",
				Notifiers:                       nil,
				DataExporters:                   nil,
				Retrievers:                      nil,
				DataExporter: semaphore.DataExporter{
					Exporter:          nil,
					ExporterEventType: "",
					FlushInterval:     0,
					MaxEventInMemory:  0,
					MaxQueuedEvents:   0,
				},
				EventQueueSize:             0,
				ExporterCleanQueueInterval: 0,
				StartWithRetrieverError:    false,
				Offline:                    false,
				DisableNotifierOnInit:      false,
				EnablePollingJitter:        false,
			})
			require.NoError(t, err)

			defer gff.Close()

			first := gff.CacheRefreshDate()

			control.StepWall(time.Minute)
			// no fake time passed inside New, so the ticker is 30s from now
			time.Sleep(30*time.Second - time.Nanosecond)
			synctest.Wait()

			assert.Equal(t, first, gff.CacheRefreshDate(),
				"the cache was refreshed even though the polling interval had not elapsed")

			time.Sleep(time.Nanosecond)
			synctest.Wait()

			assert.Equal(t, first.Add(time.Minute), gff.CacheRefreshDate(),
				"the cache was not refreshed when the polling interval elapsed")
		})
	})
}

func TestClient_CacheRefreshDate_Offline(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		synctest.Test(t, func(t *testing.T) {
			retriever := &countingRetriever{file: fileretriever.Retriever{Path: fixtures.FlagConfigYAMLPath}}

			gff, err := semaphore.New(&semaphore.Config{
				PollingInterval:                 30 * time.Second,
				Retriever:                       retriever,
				Offline:                         true,
				LeveledLogger:                   nil,
				Name:                            nil,
				EvaluationContextEnrichment:     nil,
				Segments:                        nil,
				SegmentProvider:                 nil,
				PersistentFlagConfigurationFile: "",
				FileFormat:                      "",
				Environment:                     "",
				Notifiers:                       nil,
				DataExporters:                   nil,
				Retrievers:                      nil,
				DataExporter: semaphore.DataExporter{
					Exporter:          nil,
					ExporterEventType: "",
					FlushInterval:     0,
					MaxEventInMemory:  0,
					MaxQueuedEvents:   0,
				},
				EventQueueSize:             0,
				ExporterCleanQueueInterval: 0,
				StartWithRetrieverError:    false,
				DisableNotifierOnInit:      false,
				EnablePollingJitter:        false,
			})
			require.NoError(t, err)

			defer gff.Close()

			first := gff.CacheRefreshDate()

			control.StepWall(time.Minute)
			time.Sleep(5 * time.Minute)
			synctest.Wait()

			// the date of an offline client is always the zero time, so only the reads tell that it does not poll
			assert.Zero(t, retriever.calls.Load(), "an offline client read its retriever")

			assert.Equal(t, first, gff.CacheRefreshDate(), "an offline client refreshed its cache")
		})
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

		defer func() { require.NoError(t, os.Remove(tempFile.Name())) }()

		require.NoError(t, os.WriteFile(tempFile.Name(), content, 0o600))

		synctest.Test(t, func(t *testing.T) {
			goff, newErr := semaphore.New(&semaphore.Config{
				PollingInterval:                 -1 * time.Second,
				Retriever:                       &fileretriever.Retriever{Path: tempFile.Name()},
				LeveledLogger:                   slog.Default(),
				Name:                            nil,
				EvaluationContextEnrichment:     nil,
				Segments:                        nil,
				SegmentProvider:                 nil,
				PersistentFlagConfigurationFile: "",
				FileFormat:                      "",
				Environment:                     "",
				Notifiers:                       nil,
				DataExporters:                   nil,
				Retrievers:                      nil,
				DataExporter: semaphore.DataExporter{
					Exporter:          nil,
					ExporterEventType: "",
					FlushInterval:     0,
					MaxEventInMemory:  0,
					MaxQueuedEvents:   0,
				},
				EventQueueSize:             0,
				ExporterCleanQueueInterval: 0,
				StartWithRetrieverError:    false,
				Offline:                    false,
				DisableNotifierOnInit:      false,
				EnablePollingJitter:        false,
			})
			require.NoError(t, newErr)

			defer goff.Close()

			cacheRefresh := goff.CacheRefreshDate()

			// the file changes and the clock moves: nothing polls, so nothing refreshes
			newContent, readErr := os.ReadFile(flagConfigSecondFile)
			require.NoError(t, readErr)
			require.NoError(t, os.WriteFile(tempFile.Name(), newContent, 0o600))

			control.StepWall(time.Minute)
			time.Sleep(5 * time.Minute)
			synctest.Wait()

			assert.Equal(t, cacheRefresh, goff.CacheRefreshDate(), "polling is disabled and the cache was refreshed")

			// a forced refresh does refresh it, at the date of the clock
			goff.ForceRefresh()
			assert.Equal(t, cacheRefresh.Add(time.Minute), goff.CacheRefreshDate())
		})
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
			PollingInterval:                 15 * time.Minute,
			Retriever:                       &fileretriever.Retriever{Path: tempFile.Name()},
			LeveledLogger:                   slog.Default(),
			Offline:                         false,
			Name:                            nil,
			EvaluationContextEnrichment:     nil,
			Segments:                        nil,
			SegmentProvider:                 nil,
			PersistentFlagConfigurationFile: "",
			FileFormat:                      "",
			Environment:                     "",
			Notifiers:                       nil,
			DataExporters:                   nil,
			Retrievers:                      nil,
			DataExporter: semaphore.DataExporter{
				Exporter:          nil,
				ExporterEventType: "",
				FlushInterval:     0,
				MaxEventInMemory:  0,
				MaxQueuedEvents:   0,
			},
			EventQueueSize:             0,
			ExporterCleanQueueInterval: 0,
			StartWithRetrieverError:    false,
			DisableNotifierOnInit:      false,
			EnablePollingJitter:        false,
		})
		require.NoError(t, err)

		defer gffClient.Close()

		refreshTime := gffClient.CacheRefreshDate()

		// modify the file: the cache is not refreshed by it
		newContent, err := os.ReadFile(flagConfigSecondFile)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(tempFile.Name(), newContent, 0o600))
		assert.Equal(t, refreshTime, gffClient.CacheRefreshDate())

		// the forced refresh lands on the date of the clock
		control.StepWall(time.Minute)
		gffClient.ForceRefresh()
		assert.Equal(t, refreshTime.Add(time.Minute), gffClient.CacheRefreshDate())

		gffClient.SetOffline(true)
		gffClient.ForceRefresh()
		assert.Equal(t, time.Time{}, gffClient.CacheRefreshDate())
	})
}
