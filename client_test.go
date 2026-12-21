package semaphore_test

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/model"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/retriever"
	"github.com/blackbirdworks/semaphore/retriever/fileretriever"
	"github.com/blackbirdworks/semaphore/testhelpers"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/mock"
	"github.com/blackbirdworks/semaphore/testhelpers/mock/mockretriever"
)

const (
	fooFlag              = "foo-flag"
	sdkDefaultUpper      = "SDKdefault"
	flagConfigSecondFile = "testdata/flag-config-2nd-file.yaml"
	unknownFlag          = "unknown-flag"
	userShouldHaveTest   = "User should have test flag"
	userShouldUseDefault = "User should use default value if flag does not exists"
)

var errClientInitSentinel = errors.New("client init sentinel")

// initFailingRetriever cannot be initialised.
type initFailingRetriever struct{}

func TestStartWithoutRetriever(t *testing.T) {
	t.Parallel()

	got, err := semaphore.New(&semaphore.Config{
		PollingInterval:                 60 * time.Second,
		LeveledLogger:                   slog.Default(),
		Retriever:                       nil,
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
	assert.Nil(t, got)
	assert.EqualError(
		t,
		err,
		"impossible to initialize the retrievers, please check your configuration: no retriever in the configuration, i"+
			"mpossible to get the flags",
	)
}

func TestMultipleRetrievers(t *testing.T) {
	t.Parallel()

	client, err := semaphore.New(&semaphore.Config{
		PollingInterval: 60 * time.Second,
		LeveledLogger:   slog.Default(),
		Retrievers: []retriever.Retriever{
			&fileretriever.Retriever{Path: flagConfigSecondFile},
			&fileretriever.Retriever{Path: fixtures.FlagConfigYAMLPath},
		},
		Retriever:                       nil,
		Name:                            nil,
		EvaluationContextEnrichment:     nil,
		Segments:                        nil,
		SegmentProvider:                 nil,
		PersistentFlagConfigurationFile: "",
		FileFormat:                      "",
		Environment:                     "",
		Notifiers:                       nil,
		DataExporters:                   nil,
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

	defer client.Close()

	user := ffcontext.NewEvaluationContext(fixtures.UserKeyRandom)
	flagRes1, err := client.BoolVariationDetails(fooFlag, user, false)
	require.NoError(t, err)
	assert.True(t, flagRes1.Value)
	assert.NotEqual(t, flagdef.ErrorCodeFlagNotFound, flagRes1.ErrorCode)

	flagRes2, err := client.BoolVariationDetails(fixtures.FlagKeyTest, user, false)
	require.NoError(t, err)
	assert.True(t, flagRes2.Value)
	assert.NotEqual(t, flagdef.ErrorCodeFlagNotFound, flagRes2.ErrorCode)
}

func TestMultipleRetrieversWithOverrideFlag(t *testing.T) {
	t.Parallel()

	client, err := semaphore.New(&semaphore.Config{
		PollingInterval: 60 * time.Second,
		LeveledLogger:   slog.Default(),
		Retriever:       &fileretriever.Retriever{Path: "testdata/multiple_files/config-1.yaml"},
		Retrievers: []retriever.Retriever{
			&fileretriever.Retriever{Path: "testdata/multiple_files/config-2.yaml"},
		},
		Name:                            nil,
		EvaluationContextEnrichment:     nil,
		Segments:                        nil,
		SegmentProvider:                 nil,
		PersistentFlagConfigurationFile: "",
		FileFormat:                      "",
		Environment:                     "",
		Notifiers:                       nil,
		DataExporters:                   nil,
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

	defer client.Close()

	user := ffcontext.NewEvaluationContext(fixtures.UserKeyRandom)
	flagRes1, err := client.BoolVariationDetails(fixtures.FlagKeyMy, user, false)
	require.NoError(t, err)
	assert.False(t, flagRes1.Value)
	assert.NotEqual(t, flagdef.ErrorCodeFlagNotFound, flagRes1.ErrorCode)

	flagRes2, err := client.BoolVariationDetails("my-3rd-flag", user, false)
	require.NoError(t, err)
	assert.True(t, flagRes2.Value)
	assert.NotEqual(t, flagdef.ErrorCodeFlagNotFound, flagRes2.ErrorCode)
}

func TestValidUseCase(t *testing.T) {
	t.Parallel()

	cliExport := mock.Exporter{Bulk: false}
	// Valid use case
	client, err := semaphore.New(&semaphore.Config{
		PollingInterval: 5 * time.Second,
		Retriever:       &fileretriever.Retriever{Path: fixtures.FlagConfigYAMLPath},
		LeveledLogger:   slog.Default(),
		DataExporters: []semaphore.DataExporter{
			{
				FlushInterval:    10 * time.Second,
				MaxEventInMemory: 1000,
				Exporter: &mock.Exporter{
					Bulk: true,
				},
			},
			{
				Exporter:          &cliExport,
				ExporterEventType: semaphore.TrackingEventExporter,
			},
		},
		Name:                            nil,
		EvaluationContextEnrichment:     nil,
		Segments:                        nil,
		SegmentProvider:                 nil,
		PersistentFlagConfigurationFile: "",
		FileFormat:                      "",
		Environment:                     "",
		Notifiers:                       nil,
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

	defer client.Close()

	user := ffcontext.NewEvaluationContext(fixtures.UserKeyRandom)
	hasTestFlag, err2 := client.BoolVariation(fixtures.FlagKeyTest, user, false)
	require.NoError(t, err2)
	assert.True(t, hasTestFlag, userShouldHaveTest)

	hasUnknownFlag, err3 := client.BoolVariation(unknownFlag, user, false)
	testhelpers.LogError(t, err3)
	assert.False(t, hasUnknownFlag, userShouldUseDefault)
	assert.NotEqual(t, time.Time{}, client.CacheRefreshDate())

	allFlags := client.AllFlagsState(user)
	assert.Len(t, allFlags.GetFlags(), 2)

	client.SetOffline(true)
	assert.True(t, client.IsOffline())
	assert.False(t, client.ForceRefresh())
	client.SetOffline(false)
	assert.False(t, client.IsOffline())
	assert.True(t, client.ForceRefresh())
	client.Track("toto", user, map[string]any{"key": fixtures.MetadataValue})
	assert.Len(t, cliExport.ExportedEvents, 1)
}

func TestValidUseCaseToml(t *testing.T) {
	t.Parallel()

	// Valid use case
	gffClient, err := semaphore.New(&semaphore.Config{
		PollingInterval:                 5 * time.Second,
		Retriever:                       &fileretriever.Retriever{Path: "testdata/flag-config.toml"},
		LeveledLogger:                   slog.Default(),
		FileFormat:                      "toml",
		Name:                            nil,
		EvaluationContextEnrichment:     nil,
		Segments:                        nil,
		SegmentProvider:                 nil,
		PersistentFlagConfigurationFile: "",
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

	defer gffClient.Close()

	user := ffcontext.NewEvaluationContext(fixtures.UserKeyRandom)
	hasTestFlag, err := gffClient.BoolVariation(fixtures.FlagKeyTest, user, false)
	require.NoError(t, err)
	assert.True(t, hasTestFlag, userShouldHaveTest)

	hasUnknownFlag, err := gffClient.BoolVariation(unknownFlag, user, false)
	testhelpers.LogError(t, err)
	assert.False(t, hasUnknownFlag, userShouldUseDefault)
}

func TestValidUseCaseJson(t *testing.T) {
	t.Parallel()

	// Valid use case
	gffClient, err := semaphore.New(&semaphore.Config{
		PollingInterval:                 5 * time.Second,
		Retriever:                       &fileretriever.Retriever{Path: "testdata/flag-config.json"},
		LeveledLogger:                   slog.Default(),
		FileFormat:                      protocol.FormatJSON,
		Name:                            nil,
		EvaluationContextEnrichment:     nil,
		Segments:                        nil,
		SegmentProvider:                 nil,
		PersistentFlagConfigurationFile: "",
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

	defer gffClient.Close()

	user := ffcontext.NewEvaluationContext(fixtures.UserKeyRandom)
	hasTestFlag, err2 := gffClient.BoolVariation(fixtures.FlagKeyTest, user, false)
	require.NoError(t, err2)
	assert.True(t, hasTestFlag, userShouldHaveTest)

	hasUnknownFlag, err3 := gffClient.BoolVariation(unknownFlag, user, false)
	testhelpers.LogError(t, err3)
	assert.False(t, hasUnknownFlag, userShouldUseDefault)
	assert.NotEqual(t, time.Time{}, gffClient.CacheRefreshDate())
}

func TestValidUseCaseMultilineQueryJson(t *testing.T) {
	t.Parallel()

	// Valid use case
	gffClient, err := semaphore.New(&semaphore.Config{
		PollingInterval: 5 * time.Second,
		Retriever: &fileretriever.Retriever{
			Path: "testdata/flag-config-multiline-query.json",
		},
		LeveledLogger:                   slog.Default(),
		FileFormat:                      protocol.FormatJSON,
		Name:                            nil,
		EvaluationContextEnrichment:     nil,
		Segments:                        nil,
		SegmentProvider:                 nil,
		PersistentFlagConfigurationFile: "",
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

	defer gffClient.Close()

	user := ffcontext.NewEvaluationContext(fixtures.UserKeyRandom)
	hasTestFlag, err2 := gffClient.BoolVariation(fixtures.FlagKeyTest, user, false)
	require.NoError(t, err2)
	assert.True(t, hasTestFlag, userShouldHaveTest)

	hasUnknownFlag, err3 := gffClient.BoolVariation(unknownFlag, user, false)
	testhelpers.LogError(t, err3)
	assert.False(t, hasUnknownFlag, userShouldUseDefault)
	assert.NotEqual(t, time.Time{}, gffClient.CacheRefreshDate())
}

func Test2ClientInstance(t *testing.T) {
	t.Parallel()

	gffClient1, err := semaphore.New(&semaphore.Config{
		PollingInterval:                 5 * time.Second,
		Retriever:                       &fileretriever.Retriever{Path: fixtures.FlagConfigYAMLPath},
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
	require.NoError(t, err)

	defer gffClient1.Close()

	gffClient2, err2 := semaphore.New(&semaphore.Config{
		PollingInterval:                 10 * time.Second,
		Retriever:                       &fileretriever.Retriever{Path: "testdata/test-instance2.yaml"},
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
	require.NoError(t, err2)

	defer gffClient2.Close()

	user := ffcontext.NewEvaluationContext(fixtures.UserKeyRandom)

	// Client1 is supposed to have the flag at true
	hasTestFlagClient1, err := gffClient1.BoolVariation(fixtures.FlagKeyTest, user, false)
	require.NoError(t, err)
	assert.True(t, hasTestFlagClient1, userShouldHaveTest)

	// Client2 is supposed to have the flag at true
	hasTestFlagClient2, err3 := gffClient2.BoolVariation(fixtures.FlagKeyTest, user, false)
	require.NoError(t, err3)
	assert.False(t, hasTestFlagClient2, userShouldHaveTest)
}

func TestUpdateFlag(t *testing.T) {
	t.Parallel()

	initialFileContent := `
test-flag:
  variations:
    true_var: true
    false_var: false
  targeting:
    - query: key eq "random-key"
      percentage:
        true_var: 100
        false_var: 0
  defaultRule:
    variation: false_var`

	synctest.Test(t, func(t *testing.T) {
		flagFile, err := os.CreateTemp(t.TempDir(), "")
		require.NoError(t, err)

		require.NoError(t, os.WriteFile(flagFile.Name(), []byte(initialFileContent), 0o600))

		gffClient1, err2 := semaphore.New(&semaphore.Config{
			PollingInterval:                 1 * time.Second,
			Retriever:                       &fileretriever.Retriever{Path: flagFile.Name()},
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
		require.NoError(t, err2)

		defer gffClient1.Close()

		flagValue, err3 := gffClient1.BoolVariation(
			fixtures.FlagKeyTest,
			ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
			false,
		)
		require.NoError(t, err3)
		assert.True(t, flagValue)

		updatedFileContent := `
test-flag:
  variations:
    true_var: true
    false_var: false
  targeting:
    - query: key eq "random-key2"
      percentage:
        true_var: 100
        false_var: 0
  defaultRule:
    variation: false_var`

		require.NoError(t, os.WriteFile(flagFile.Name(), []byte(updatedFileContent), 0o600))

		flagValue, err = gffClient1.BoolVariation(
			fixtures.FlagKeyTest,
			ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
			false,
		)
		require.NoError(t, err)
		assert.True(t, flagValue)

		// the poller (every second) picks the new content up at its first tick
		time.Sleep(time.Second)
		synctest.Wait()

		got, evalErr := gffClient1.BoolVariation(
			fixtures.FlagKeyTest,
			ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
			false,
		)
		require.NoError(t, evalErr)
		assert.False(t, got, "the updated file was not picked up at the first tick")
	})
}

func TestImpossibleToLoadfile(t *testing.T) {
	t.Parallel()

	initialFileContent := `
test-flag:
  variations:
    true_var: true
    false_var: false
  targeting:
    - query: key eq "random-key"
      percentage:
        true_var: 100
        false_var: 0
  defaultRule:
    variation: false_var`

	synctest.Test(t, func(t *testing.T) {
		flagFile, err := os.CreateTemp(t.TempDir(), "impossible")
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(flagFile.Name(), []byte(initialFileContent), 0o600))

		counted := &countingRetriever{file: fileretriever.Retriever{Path: flagFile.Name()}}

		gffClient1, err := semaphore.New(&semaphore.Config{
			PollingInterval:                 1 * time.Second,
			Retriever:                       counted,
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
		require.NoError(t, err)

		defer gffClient1.Close()

		flagValue, err2 := gffClient1.BoolVariation(
			fixtures.FlagKeyTest,
			ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
			false,
		)
		require.NoError(t, err2)
		assert.True(t, flagValue)

		flagValue, err = gffClient1.BoolVariation(
			fixtures.FlagKeyTest,
			ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
			false,
		)
		require.NoError(t, err)
		assert.True(t, flagValue)

		// remove file we should still take the last version in consideration
		require.NoError(t, os.Remove(flagFile.Name()))

		readsBefore := counted.calls.Load()

		time.Sleep(2 * time.Second)
		synctest.Wait()

		// the polls ran, and failed on the missing file
		assert.GreaterOrEqual(t, counted.calls.Load(), readsBefore+2, "the polling did not read the missing file")

		flagValue, err = gffClient1.BoolVariation(
			fixtures.FlagKeyTest,
			ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
			false,
		)
		require.NoError(t, err)
		assert.True(t, flagValue)
	})
}

func TestFlagFileUnreachable(t *testing.T) {
	t.Parallel()

	initialFileContent := `
test-flag:
  variations:
    true_var: "true"
    false_var: "false"
  targeting:
    - query: key eq "random-key"
      percentage:
        true_var: 100
        false_var: 0
  defaultRule:
    variation: false_var`

	synctest.Test(t, func(t *testing.T) {
		tempDir := t.TempDir()

		flagFilePath := tempDir + "_FlagFileUnreachable.yaml"
		gff, err := semaphore.New(&semaphore.Config{
			PollingInterval:                 1 * time.Second,
			Retriever:                       &fileretriever.Retriever{Path: flagFilePath},
			LeveledLogger:                   slog.Default(),
			StartWithRetrieverError:         true,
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
			Offline:                    false,
			DisableNotifierOnInit:      false,
			EnablePollingJitter:        false,
		})
		require.NoError(t, err, "should not return any error even if we can't retrieve the file")

		defer gff.Close()

		flagValue, err2 := gff.StringVariation(
			fixtures.FlagKeyTest,
			ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
			sdkDefaultUpper,
		)
		testhelpers.LogError(t, err2)
		assert.Equal(t, sdkDefaultUpper, flagValue, "should use the SDK default value")

		err = os.WriteFile(flagFilePath, []byte(initialFileContent), 0o600)
		require.NoError(t, err)

		// the poller picks the file up at its first tick once it exists
		time.Sleep(time.Second)
		synctest.Wait()

		flagValue, err = gff.StringVariation(
			fixtures.FlagKeyTest,
			ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
			sdkDefaultUpper,
		)
		require.NoError(t, err)
		assert.Equal(t, "true", flagValue, "should use the true value")

		// the file becomes unreachable after a good read: the flags of the last good read stay
		require.NoError(t, os.Remove(flagFilePath))
		time.Sleep(3 * time.Second)
		synctest.Wait()

		flagValue, err = gff.StringVariation(
			fixtures.FlagKeyTest,
			ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
			sdkDefaultUpper,
		)
		require.NoError(t, err)
		assert.Equal(t, "true", flagValue, "a file that became unreachable must keep the last good flags")
	})
}

func TestInvalidConf(t *testing.T) {
	t.Parallel()

	gff, err := semaphore.New(&semaphore.Config{
		PollingInterval:                 1 * time.Second,
		Retriever:                       &fileretriever.Retriever{Path: "testdata/invalid-flag-config.json"},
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
	require.Error(t, err)

	defer gff.Close()

	assert.Equal(
		t,
		"impossible to initialize the retrievers, please check your configuration: impossible to retrieve the flags, pl"+
			"ease check your configuration: decoding the flags: yaml: line 43: did not find expected ',' or '}'",
		err.Error(),
	)
}

func (initFailingRetriever) Retrieve(context.Context) ([]byte, error) { return nil, nil }

func (initFailingRetriever) Init(context.Context, *string) error { return errClientInitSentinel }

func (initFailingRetriever) Shutdown(context.Context) error { return nil }

func (initFailingRetriever) Status() retriever.Status { return retriever.RetrieverNotReady }

func TestNewKeepsTheCauseOfAnInitError(t *testing.T) {
	t.Parallel()

	gff, err := semaphore.New(&semaphore.Config{
		PollingInterval:                 1 * time.Second,
		Retriever:                       initFailingRetriever{},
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
	require.Error(t, err)

	defer gff.Close()

	require.ErrorIs(t, err, errClientInitSentinel)
	require.ErrorContains(t, err, errClientInitSentinel.Error())
	assert.NotContains(t, err.Error(), "[{}]")
}

func TestInvalidConfAndRetrieverError(t *testing.T) {
	t.Parallel()

	gff, err := semaphore.New(&semaphore.Config{
		PollingInterval: 1 * time.Second,
		Retriever: &fileretriever.Retriever{
			Path: "testdata/invalid-flag-config.json",
		},
		LeveledLogger:                   slog.Default(),
		StartWithRetrieverError:         true,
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
		Offline:                    false,
		DisableNotifierOnInit:      false,
		EnablePollingJitter:        false,
	})
	require.NoError(t, err)

	defer gff.Close()
	// nothing could be loaded: the flag is unknown and the default value is returned
	got, err := gff.BoolVariationDetails(
		fixtures.FlagKeyTest,
		ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
		false,
	)
	require.EqualError(t, err, "flag test-flag is not present or disabled")
	assert.Equal(t, model.VariationResult[bool]{
		MetadataOwned: false,
		TrackEvents:   true,
		VariationType: "SdkDefault",
		Failed:        true,
		Reason:        flagdef.ReasonError,
		ErrorCode:     flagdef.ErrorCodeFlagNotFound,
		Value:         false,
		Version:       "",
		ErrorDetails:  "",
		Cacheable:     false,
		Metadata:      nil,
		SegmentStatus: 0,
	}, got)
}

func TestValidUseCaseBigFlagFile(t *testing.T) {
	t.Parallel()

	// Valid use case
	gff, err := semaphore.New(&semaphore.Config{
		PollingInterval:                 5 * time.Second,
		Retriever:                       &fileretriever.Retriever{Path: "testdata/flag-config-big.yaml"},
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

	user := ffcontext.NewEvaluationContext(fixtures.UserKeyRandom)
	hasTestFlag, err2 := gff.BoolVariation("test-flag99", user, false)
	require.NoError(t, err2)
	assert.True(t, hasTestFlag, userShouldHaveTest)

	hasUnknownFlag, err3 := gff.BoolVariation(unknownFlag, user, false)
	testhelpers.LogError(t, err3)
	assert.False(t, hasUnknownFlag, userShouldUseDefault)
}

func TestInitializableRetrieverWithRetrieverReady(t *testing.T) {
	t.Parallel()

	tmpFile, err := os.CreateTemp(t.TempDir(), "")
	assert.NoError(t, err)
	// close the handle before removing: Windows cannot delete a file that is still open
	assert.NoError(t, tmpFile.Close())
	// we delete the fileTemp to be sure that the retriever will have to create the file
	err = os.Remove(tmpFile.Name())
	require.NoError(t, err)

	r := mockretriever.NewFileInitializableRetriever(tmpFile.Name(), retriever.RetrieverReady)
	gff, err := semaphore.New(&semaphore.Config{
		PollingInterval:                 5 * time.Second,
		Retriever:                       r,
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

	user := ffcontext.NewEvaluationContext(fixtures.UserKeyRandom)
	hasTestFlag, err2 := gff.BoolVariation("flag-xxxx-123", user, false)
	require.NoError(t, err2)
	assert.True(t, hasTestFlag, userShouldHaveTest)

	gff.Close()

	_, err = os.Stat(tmpFile.Name())
	assert.ErrorIs(t, err, os.ErrNotExist)
}

func TestInitializableRetrieverWithRetrieverNotReady(t *testing.T) {
	t.Parallel()

	tmpFile, err := os.CreateTemp(t.TempDir(), "")
	assert.NoError(t, err)
	// close the handle before removing: Windows cannot delete a file that is still open
	assert.NoError(t, tmpFile.Close())
	// we delete the fileTemp to be sure that the retriever will have to create the file
	err = os.Remove(tmpFile.Name())
	require.NoError(t, err)

	r := mockretriever.NewFileInitializableRetriever(tmpFile.Name(), retriever.RetrieverNotReady)
	gff, err := semaphore.New(&semaphore.Config{
		PollingInterval:                 5 * time.Second,
		Retriever:                       r,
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

	user := ffcontext.NewEvaluationContext(fixtures.UserKeyRandom)
	hasTestFlag, err2 := gff.BoolVariation("flag-xxxx-123", user, false)
	testhelpers.LogError(t, err2)
	assert.False(t, hasTestFlag, "Should resolve to default value if retriever is not ready")
}

func Test_PollingInterval(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		pollingInterval time.Duration
		wantMillis      int64
	}{
		{
			name:            "60 seconds",
			pollingInterval: 60 * time.Second,
			wantMillis:      60_000,
		},
		{
			name:            "6 hour",
			pollingInterval: 6 * time.Hour,
			wantMillis:      21_600_000,
		},
		{
			name:            "an interval below the minimum is raised to one second",
			pollingInterval: 2,
			wantMillis:      1000,
		},
		{
			name:            "no interval uses the default of 60 seconds",
			pollingInterval: 0,
			wantMillis:      60_000,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			goff, err := semaphore.New(&semaphore.Config{
				PollingInterval:                 tt.pollingInterval,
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
			assert.Equal(t, tt.wantMillis, goff.PollingInterval())
		})
	}
}

// readPersistedFlags returns the content of the persistent flag configuration file and the
// flags it contains. The library writes this file from a goroutine, so a read can catch a
// partial write: in that case ok is false and the caller (a require.Eventually) just retries.
func readPersistedFlags(path string) ([]byte, map[string]any, bool) {
	var flags map[string]any

	content, err := os.ReadFile(path)
	if err != nil || len(content) == 0 {
		return nil, nil, false
	}

	unmarshalErr := yaml.Unmarshal(content, &flags)
	if unmarshalErr != nil || len(flags) == 0 {
		return nil, nil, false
	}

	return content, flags, true
}

func Test_PersistFlagConfigurationOnDisk(t *testing.T) {
	t.Parallel()

	// Note: Config.Initialize() raises any polling interval below 1s to 1s (see
	// adjustPollingInterval in config.go), so both clients below really poll once per second.
	// The test runs on the time of a synctest bubble: a sleep of one interval followed by synctest.Wait lets the
	// poll and the goroutine that writes the persistent file finish, so nothing is awaited by polling the disk.
	const pollingInterval = 1 * time.Second

	synctest.Test(t, func(t *testing.T) {
		configFile1, err := os.CreateTemp(t.TempDir(), "")
		require.NoError(t, err)
		// close the handles before reusing/removing them: Windows cannot write to or
		// delete a file that is still open by another handle
		require.NoError(t, configFile1.Close())

		persistFile, err := os.CreateTemp(t.TempDir(), "")
		require.NoError(t, err)
		require.NoError(t, persistFile.Close())
		// t.Cleanup runs after the deferred Close() calls below, so no handle is still open on
		// these files when Windows deletes them.
		t.Cleanup(func() {
			require.NoError(t, os.Remove(configFile1.Name()))

			require.NoError(t, os.Remove(persistFile.Name()))
		})

		content, err := os.ReadFile(fixtures.FlagConfigYAMLPath)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(configFile1.Name(), content, 0o600))

		gffClient, err := semaphore.New(&semaphore.Config{
			PollingInterval:                 pollingInterval,
			Retriever:                       &fileretriever.Retriever{Path: configFile1.Name()},
			LeveledLogger:                   slog.Default(),
			Offline:                         false,
			PersistentFlagConfigurationFile: persistFile.Name(),
			Name:                            nil,
			EvaluationContextEnrichment:     nil,
			Segments:                        nil,
			SegmentProvider:                 nil,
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
		// Close is safe to repeat: step 4 closes the client on purpose, a failed assertion before it closes it here
		t.Cleanup(gffClient.Close)

		// 1. Checking that the persistence happened (the file is written by a goroutine).
		synctest.Wait()

		contentP, flags, ok := readPersistedFlags(persistFile.Name())
		require.True(t, ok, "the initial flag configuration was never persisted on disk")
		require.Len(t, flags, 2) // testdata/flag-config.yaml contains 2 flags

		// 2. Modifying the configuration file
		content2, err := os.ReadFile(flagConfigSecondFile)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(configFile1.Name(), content2, 0o600))

		// 3. Checking that the persistence happened again at the first tick and that the content is different.
		time.Sleep(pollingInterval)
		synctest.Wait()

		contentP2, flags2nd, ok := readPersistedFlags(persistFile.Name())
		require.True(t, ok, "the updated flag configuration was never persisted on disk")
		require.Len(t, flags2nd, 2)
		require.Contains(t, flags2nd, fooFlag)
		assert.NotEqual(t, contentP, contentP2)

		// 4. Stopping Semaphore and restart with a retriever that will fail.
		// Close() stops the polling: without it the background updater of gffClient would keep
		// rewriting persistFile behind the back of gffClient2.
		gffClient.Close()

		configFile2, err := os.CreateTemp(t.TempDir(), "")
		require.NoError(t, err)
		// close the handle before removing: Windows cannot delete a file that is still open
		require.NoError(t, configFile2.Close())
		require.NoError(t, os.Remove(configFile2.Name()))
		t.Cleanup(func() { require.NoError(t, os.Remove(configFile2.Name())) })

		gffClient2, err := semaphore.New(&semaphore.Config{
			PollingInterval:                 pollingInterval,
			Retriever:                       &fileretriever.Retriever{Path: configFile2.Name()},
			LeveledLogger:                   slog.Default(),
			Offline:                         false,
			PersistentFlagConfigurationFile: persistFile.Name(),
			Name:                            nil,
			EvaluationContextEnrichment:     nil,
			Segments:                        nil,
			SegmentProvider:                 nil,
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

		defer gffClient2.Close()

		// 5. Checking that the flags have been loaded from the persistent file. The fallback is
		// done synchronously by semaphore.New (retrievePersistentLocalDisk), nothing to wait for.
		details, err2 := gffClient2.BoolVariationDetails(
			fooFlag,
			ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
			false,
		)
		require.NoError(t, err2)
		assert.NotEqual(t, "ERROR", details.Reason)

		// 5b. The retriever keeps failing: checking that the flags coming from the persistent file
		// survive the failing polls.
		time.Sleep(2 * pollingInterval)
		synctest.Wait()

		kept, errKept := gffClient2.FlagsFromCache()
		require.NoError(t, errKept, "the flags loaded from the persistent file were lost on a failing poll")
		require.Len(t, kept, 2, "the flags loaded from the persistent file were lost on a failing poll")

		// 6. Making the configuration file of the failing retriever available
		content3, err := os.ReadFile("testdata/flag-config-3rd-file.yaml")
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(configFile2.Name(), content3, 0o600))

		// 7. Checking that the polling goes on after a retriever error, and that the flags of the
		// 3rd file are now served (testdata/flag-config-3rd-file.yaml contains 7 flags).
		time.Sleep(pollingInterval)
		synctest.Wait()

		flags7, errCache7 := gffClient2.FlagsFromCache()
		require.NoError(t, errCache7, "the retriever did not recover after the configuration file was restored")
		require.Len(t, flags7, 7, "the retriever did not recover after the configuration file was restored")

		// 8. Checking that the persistence happened and that the file is different from the
		// previous one.
		c, flags3, ok := readPersistedFlags(persistFile.Name())
		require.True(t, ok)
		assert.Len(t, flags3, 7)
		assert.NotEqual(t, contentP2, c, "the new flag configuration was never persisted on disk")
	})
}

func TestUseCustomBucketingKey(t *testing.T) {
	t.Parallel()

	gffClient, err := semaphore.New(&semaphore.Config{
		PollingInterval: 1 * time.Second,
		Retriever: &fileretriever.Retriever{
			Path: "testdata/flag-config-custom-bucketingkey.yaml",
		},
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

	t.Run("should return the default value if the bucketing key is not found", func(t *testing.T) {
		t.Parallel()

		got, stringVariationDetailsErr := gffClient.StringVariationDetails(
			fixtures.FlagKeyMy,
			ffcontext.NewEvaluationContext(fixtures.UserKeyRandom),
			fixtures.FlagsetDefault,
		)
		require.NoError(t, stringVariationDetailsErr)

		want := model.VariationResult[string]{
			MetadataOwned: false,
			Value:         fixtures.FlagsetDefault,
			TrackEvents:   true,
			VariationType: "SdkDefault",
			Failed:        true,
			Reason:        flagdef.ReasonError,
			ErrorCode:     flagdef.ErrorCodeTargetingKeyMissing,
			ErrorDetails:  "impossible to find bucketingKey in context: nested key not found: teamId",
			Version:       "",
			Cacheable:     false,
			Metadata:      nil,
			SegmentStatus: 0,
		}
		assert.Equal(t, want, got)
	})

	t.Run("should return the variation value if the bucketing key is found", func(t *testing.T) {
		t.Parallel()

		got, stringVariationDetailsErr := gffClient.StringVariationDetails(
			fixtures.FlagKeyMy,
			ffcontext.NewEvaluationContextBuilder(fixtures.UserKeyRandom).
				AddCustom("teamId", "team-123").
				Build(),
			fixtures.FlagsetDefault,
		)
		require.NoError(t, stringVariationDetailsErr)

		want := model.VariationResult[string]{
			MetadataOwned: false,
			Value:         "value_A",
			TrackEvents:   true,
			VariationType: "variation_A",
			Failed:        false,
			Reason:        flagdef.ReasonStatic,
			Cacheable:     true,
			Version:       "",
			ErrorCode:     "",
			ErrorDetails:  "",
			Metadata:      nil,
			SegmentStatus: 0,
		}
		assert.Equal(t, want, got)
	})
}

func Test_DisableNotifierOnInit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		config               *semaphore.Config
		name                 string
		disableNotification  bool
		expectedNotifyCalled bool
	}{
		{
			name: "DisableNotifierOnInit is true",
			config: &semaphore.Config{
				PollingInterval:                 60 * time.Second,
				Retriever:                       &fileretriever.Retriever{Path: fixtures.FlagConfigYAMLPath},
				DisableNotifierOnInit:           true,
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
				EnablePollingJitter:        false,
			},
			expectedNotifyCalled: false,
		},
		{
			name: "DisableNotifierOnInit is false",
			config: &semaphore.Config{
				PollingInterval:                 60 * time.Second,
				Retriever:                       &fileretriever.Retriever{Path: fixtures.FlagConfigYAMLPath},
				DisableNotifierOnInit:           false,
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
				EnablePollingJitter:        false,
			},
			expectedNotifyCalled: true,
		},
		{
			name: "DisableNotifierOnInit is not set",
			config: &semaphore.Config{
				PollingInterval:                 60 * time.Second,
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
			},
			expectedNotifyCalled: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				mockNotifier := &mock.Notifier{}
				tt.config.Notifiers = []notifier.Notifier{mockNotifier}

				gffClient, err := semaphore.New(tt.config)
				require.NoError(t, err)

				defer gffClient.Close()

				synctest.Wait() // the goroutine of the client has called Notify() or has nothing to call
				assert.Equal(t, tt.expectedNotifyCalled, mockNotifier.GetNotifyCalls() > 0)
			})
		})
	}
}

func TestClient_EvaluationContextEnrichment(t *testing.T) {
	t.Parallel()

	tests := []struct {
		enrichment     map[string]any
		wantEnrichment map[string]any
		name           string
	}{
		{
			name:       "nil enrichment",
			enrichment: nil, wantEnrichment: nil,
		},
		{
			name:       "empty enrichment",
			enrichment: map[string]any{}, wantEnrichment: map[string]any{},
		},
		{
			name: "non-empty enrichment",
			enrichment: map[string]any{
				"foo": "bar",
				"num": 42,
			},
			wantEnrichment: map[string]any{"foo": "bar", "num": 42},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			gff, err := semaphore.New(&semaphore.Config{
				Retriever:                       &fileretriever.Retriever{Path: fixtures.FlagConfigYAMLPath},
				EvaluationContextEnrichment:     tt.enrichment,
				LeveledLogger:                   nil,
				Name:                            nil,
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
				PollingInterval:            0,
				EventQueueSize:             0,
				ExporterCleanQueueInterval: 0,
				StartWithRetrieverError:    false,
				Offline:                    false,
				DisableNotifierOnInit:      false,
				EnablePollingJitter:        false,
			})
			require.NoError(t, err)

			got := gff.EvaluationContextEnrichment()
			assert.Equal(t, tt.wantEnrichment, got)
		})
	}
}

func TestClient_SetOffline(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		offline         bool
		wantOffline     bool
		wantForceResult bool
	}{
		{name: "going offline", offline: true, wantOffline: true, wantForceResult: false},
		{name: "staying online", offline: false, wantOffline: false, wantForceResult: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client, err := semaphore.New(&semaphore.Config{
				PollingInterval:                 1 * time.Second,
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

			defer client.Close()

			client.SetOffline(tt.offline)

			assert.Equal(t, tt.wantOffline, client.IsOffline())
			assert.Equal(t, tt.wantForceResult, client.ForceRefresh(), "an offline client does not refresh")
		})
	}
}

func TestClient_EvaluationService(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		offline bool
		// wantShared is whether the two clients share their Service
		wantShared bool
	}{
		{name: "online client", offline: false, wantShared: false},
		{name: "offline client", offline: true, wantShared: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			first, err := semaphore.New(&semaphore.Config{
				Offline:                         tt.offline,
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
				PollingInterval:            0,
				EventQueueSize:             0,
				ExporterCleanQueueInterval: 0,
				StartWithRetrieverError:    false,
				DisableNotifierOnInit:      false,
				EnablePollingJitter:        false,
			})
			require.NoError(t, err)

			defer first.Close()

			second, err := semaphore.New(&semaphore.Config{
				Offline:                         tt.offline,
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
				PollingInterval:            0,
				EventQueueSize:             0,
				ExporterCleanQueueInterval: 0,
				StartWithRetrieverError:    false,
				DisableNotifierOnInit:      false,
				EnablePollingJitter:        false,
			})
			require.NoError(t, err)

			defer second.Close()

			require.NotNil(t, first.EvaluationService())
			assert.Equal(t, tt.wantShared, first.EvaluationService() == second.EvaluationService(),
				"two clients never share their Service")
		})
	}
}
