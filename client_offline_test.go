package semaphore_test

import (
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/model"
	"github.com/blackbirdworks/semaphore/retriever/fileretriever"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const offlineTestInterval = 30 * time.Second

// offlineAnswer is what the tests below read of one evaluation.
type offlineAnswer struct {
	err    error
	value  any
	reason flagdef.ResolutionReason
	code   flagdef.ErrorCode
}

// An offline client reads no retriever on a tick of its poll, and reads again at the first tick after it is back
// online. The time of the tests is the time of the synctest bubble.

func TestClient_SetOffline_StopsAndResumesPolling(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		retriever := &countingRetriever{file: fileretriever.Retriever{Path: fixtures.FlagConfigYAMLPath}}

		client, err := semaphore.New(
			&semaphore.Config{
				PollingInterval:                 offlineTestInterval,
				Retriever:                       retriever,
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
		)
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

		// a flip that ends online keeps polling at every tick, whatever the number of flips
		client.SetOffline(true)
		client.SetOffline(false)
		time.Sleep(3 * offlineTestInterval)
		synctest.Wait()
		assert.Equal(t, int64(8), retriever.calls.Load(), "a client set offline and online again stopped polling")
	})
}

func TestClient_CreatedOffline(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		retriever := &countingRetriever{file: fileretriever.Retriever{Path: fixtures.FlagConfigYAMLPath}}

		client, err := semaphore.New(&semaphore.Config{
			PollingInterval:                 offlineTestInterval,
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

		defer client.Close()

		time.Sleep(5 * offlineTestInterval)
		synctest.Wait()

		assert.Zero(t, retriever.calls.Load(), "an offline client read its retriever")
		assert.False(t, client.ForceRefresh(), "an offline client refreshed")
		assert.Zero(t, retriever.calls.Load(), "ForceRefresh of an offline client read its retriever")

		// it has no retriever to give back: going online and offline again changes nothing
		client.SetOffline(false)
		assert.False(t, client.ForceRefresh())
		assert.True(t, client.CacheRefreshDate().IsZero())
		client.SetOffline(true)

		time.Sleep(5 * offlineTestInterval)
		synctest.Wait()
		assert.Zero(t, retriever.calls.Load())
	})
}

func answerOf[T model.JSONType](res model.VariationResult[T], err error) offlineAnswer {
	return offlineAnswer{value: res.Value, reason: res.Reason, code: res.ErrorCode, err: err}
}

// A client created offline has no retriever manager: it stays offline whatever SetOffline says, and no evaluation
// panics.
func TestClient_CreatedOfflineSetOnline(t *testing.T) {
	t.Parallel()

	evalCtx := ffcontext.NewEvaluationContext(fixtures.UserKeyRandom)
	flagKey := fixtures.FlagKeyTest

	tests := []struct {
		eval      func(c *semaphore.Client) offlineAnswer
		wantValue any
		name      string
	}{
		{
			name: "bool",
			eval: func(c *semaphore.Client) offlineAnswer {
				return answerOf(c.BoolVariationDetails(flagKey, evalCtx, true))
			},
			wantValue: true,
		},
		{
			name: "int",
			eval: func(c *semaphore.Client) offlineAnswer {
				return answerOf(c.IntVariationDetails(flagKey, evalCtx, 7))
			},
			wantValue: 7,
		},
		{
			name: "float64",
			eval: func(c *semaphore.Client) offlineAnswer {
				return answerOf(c.Float64VariationDetails(flagKey, evalCtx, 1.5))
			},
			wantValue: 1.5,
		},
		{
			name: "string",
			eval: func(c *semaphore.Client) offlineAnswer {
				return answerOf(c.StringVariationDetails(flagKey, evalCtx, "dflt"))
			},
			wantValue: "dflt",
		},
		{
			name: "json array",
			eval: func(c *semaphore.Client) offlineAnswer {
				return answerOf(c.JSONArrayVariationDetails(flagKey, evalCtx, []any{"a"}))
			},
			wantValue: []any{"a"},
		},
		{
			name: "json object",
			eval: func(c *semaphore.Client) offlineAnswer {
				return answerOf(c.JSONVariationDetails(flagKey, evalCtx, map[string]any{"a": 1}))
			},
			wantValue: map[string]any{"a": 1},
		},
	}

	for _, setOnline := range []bool{false, true} {
		for _, tt := range tests {
			t.Run(fmt.Sprintf("%s/set online %t", tt.name, setOnline), func(t *testing.T) {
				t.Parallel()

				client, err := semaphore.New(&semaphore.Config{
					Retriever:                       &fileretriever.Retriever{Path: fixtures.FlagConfigYAMLPath},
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
					PollingInterval:            0,
					EventQueueSize:             0,
					ExporterCleanQueueInterval: 0,
					StartWithRetrieverError:    false,
					DisableNotifierOnInit:      false,
					EnablePollingJitter:        false,
				})
				require.NoError(t, err)

				defer client.Close()

				if setOnline {
					client.SetOffline(false)
				}

				got := tt.eval(client)
				require.NoError(t, got.err)
				assert.Equal(t, tt.wantValue, got.value)
				assert.Equal(t, flagdef.ReasonOffline, got.reason)
				assert.Empty(t, got.code)
				assert.True(t, client.IsOffline(), "a client created offline stays offline")

				state := client.AllFlagsState(evalCtx)
				assert.Empty(t, state.GetFlags(), "AllFlagsState of an offline client")
				assert.False(t, client.ForceRefresh())
			})
		}
	}
}

// SetOffline is a switch for run time: evaluating and AllFlagsState read the offline state while it flips. The race
// detector reports an unlocked read.
func TestClient_SetOfflineWhileEvaluating(t *testing.T) {
	t.Parallel()

	const rounds = 200

	client, err := semaphore.New(&semaphore.Config{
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
		Offline:                    false,
		DisableNotifierOnInit:      false,
		EnablePollingJitter:        false,
	})
	require.NoError(t, err)

	defer client.Close()

	evalCtx := ffcontext.NewEvaluationContext(fixtures.UserKeyRandom)

	var wg sync.WaitGroup

	wg.Go(func() {
		for i := range rounds {
			client.SetOffline(i%2 == 0)
		}
	})
	wg.Go(func() {
		for range rounds {
			_, evalErr := client.BoolVariationDetails(fixtures.FlagKeyTest, evalCtx, false)
			assert.NoError(t, evalErr)
		}
	})
	wg.Go(func() {
		for range rounds {
			client.AllFlagsState(evalCtx)
		}
	})

	wg.Wait()
}

// Concurrent SetOffline calls leave the polling as the last state says: the flag and the pause never come from two
// different calls.
func TestClient_SetOfflineConcurrentEndsConsistent(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		wantReads    int64
		finalOffline bool
	}{
		{name: "ends online", wantReads: 2, finalOffline: false},
		{name: "ends offline", wantReads: 1, finalOffline: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				retriever := &countingRetriever{file: fileretriever.Retriever{Path: fixtures.FlagConfigYAMLPath}}

				client, err := semaphore.New(&semaphore.Config{
					PollingInterval:                 offlineTestInterval,
					Retriever:                       retriever,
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

				var wg sync.WaitGroup

				for g := range 8 {
					wg.Go(func() {
						for i := range 100 {
							client.SetOffline((g+i)%2 == 0)
						}
					})
				}

				wg.Wait()
				client.SetOffline(tt.finalOffline)

				time.Sleep(offlineTestInterval)
				synctest.Wait()

				assert.Equal(t, tt.finalOffline, client.IsOffline())
				assert.Equal(t, tt.wantReads, retriever.calls.Load(), "the polling does not follow the offline state")
			})
		})
	}
}

func TestClient_ForceRefreshWhileOffline(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		retriever := &countingRetriever{file: fileretriever.Retriever{Path: fixtures.FlagConfigYAMLPath}}

		client, err := semaphore.New(
			&semaphore.Config{
				PollingInterval:                 offlineTestInterval,
				Retriever:                       retriever,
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
		)
		require.NoError(t, err)

		defer client.Close()

		client.SetOffline(true)

		assert.False(t, client.ForceRefresh(), "an offline client does not refresh")
		assert.Equal(t, int64(1), retriever.calls.Load(), "ForceRefresh of an offline client read its retriever")

		client.SetOffline(false)

		assert.True(t, client.ForceRefresh(), "a client back online refreshes")
		assert.Equal(t, int64(2), retriever.calls.Load())
	})
}

func TestClient_CloseStopsPollingOfAPausedClient(t *testing.T) {
	t.Parallel()

	// synctest.Test fails when a goroutine of the client outlives the call: the paused poll must end with Close
	synctest.Test(t, func(t *testing.T) {
		retriever := &countingRetriever{file: fileretriever.Retriever{Path: fixtures.FlagConfigYAMLPath}}

		client, err := semaphore.New(
			&semaphore.Config{
				PollingInterval:                 offlineTestInterval,
				Retriever:                       retriever,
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
		)
		require.NoError(t, err)

		client.SetOffline(true)
		client.Close()

		time.Sleep(5 * offlineTestInterval)
		synctest.Wait()
		assert.Equal(t, int64(1), retriever.calls.Load())
	})
}
