package retrievermanager_test

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/cache"
	"github.com/blackbirdworks/semaphore/internal/notification"
	"github.com/blackbirdworks/semaphore/internal/retrievermanager"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/retriever"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/mock/mockretriever"
)

const (
	simpleName   = "simple"
	standardName = "standard"
)

const singleFlagBody = `{"test-flag":{"variations":{"A":true,"B":false},"defaultRule":{"variation":"A"}}}`

const pollingInterval = 100 * time.Millisecond

// formatHintingRetriever is a local test double that implements
// retriever.FormatHinter so the test can verify that the manager honors the
// retriever-declared output format.
type formatHintingRetriever struct {
	format  string
	content []byte
}

// countingRetriever counts how many times Retrieve was called, and answers with the body it holds. It is read from the
// test goroutine while the background updater writes to it, hence the mutex. Every call is announced on retrieved.
type countingRetriever struct {
	retrieved chan struct{}
	body      string
	mu        sync.Mutex
	calls     int
}

// manualTicker is a Ticker that polls when the test says so: it keeps the interval the manager asked for and counts
// the stops.
type manualTicker struct {
	ticks     chan time.Time
	intervals []time.Duration
	stops     int
	mu        sync.Mutex
}

// TestManagerInit_AllRetrieverTypes tests the Init function with all possible retriever types
// and interface combinations to ensure comprehensive coverage.
func TestManagerInit_AllRetrieverTypes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		expectedInitCalls       map[string]bool
		expectedStatusCalls     map[string]bool
		expectedShutdownCalls   map[string]bool
		name                    string
		retrievers              []retriever.Retriever
		expectError             bool
		startWithRetrieverError bool
	}{
		{
			name: "All retriever interface types - successful initialization",
			retrievers: []retriever.Retriever{
				mockretriever.NewSimpleRetriever(simpleName),
				mockretriever.NewInitializableRetriever(standardName),
				mockretriever.NewInitializableRetriever(fixtures.FlagsetBare),
			},
			expectError: false,
			expectedInitCalls: map[string]bool{
				standardName:         true,
				fixtures.FlagsetBare: true,
			},
			expectedStatusCalls: map[string]bool{
				standardName:         true,
				fixtures.FlagsetBare: true,
			},
			expectedShutdownCalls: map[string]bool{
				standardName:         true,
				fixtures.FlagsetBare: true,
			},
		},
		{
			name: "Mixed retriever types with one initialization failure",
			retrievers: []retriever.Retriever{
				mockretriever.NewSimpleRetriever(simpleName),
				mockretriever.NewInitializableRetriever(standardName),
				mockretriever.NewInitializableRetriever(fixtures.FlagsetBare),
			},
			expectError: false,
			expectedInitCalls: map[string]bool{
				standardName:         true,
				fixtures.FlagsetBare: true,
			},
		},
		{
			name: "All retrievers fail initialization",
			retrievers: []retriever.Retriever{
				func() *mockretriever.InitializableRetriever {
					r := mockretriever.NewInitializableRetriever(standardName)
					r.InitShouldFail = true

					return r
				}(),
				func() *mockretriever.InitializableRetriever {
					r := mockretriever.NewInitializableRetriever(fixtures.FlagsetBare)
					r.InitShouldFail = true

					return r
				}(),
			},
			expectError: true,
			expectedInitCalls: map[string]bool{
				standardName:         true,
				fixtures.FlagsetBare: true,
			},
			expectedShutdownCalls: map[string]bool{
				standardName:         true,
				fixtures.FlagsetBare: true,
			},
		},
		{
			name: "Only simple retrievers (no initialization needed)",
			retrievers: []retriever.Retriever{
				mockretriever.NewSimpleRetriever("simple1"),
				mockretriever.NewSimpleRetriever("simple2"),
				mockretriever.NewSimpleRetriever("simple3"),
			},
			expectError: false,
		},
		{
			name:        "Empty retrievers slice",
			retrievers:  []retriever.Retriever{},
			expectError: false,
		},
		{
			name: "Mixed success and failure with StartWithRetrieverError enabled",
			retrievers: []retriever.Retriever{
				func() *mockretriever.InitializableRetriever {
					r := mockretriever.NewInitializableRetriever(standardName)
					r.InitShouldFail = true

					return r
				}(),
				mockretriever.NewInitializableRetriever(fixtures.FlagsetBare),
			},
			startWithRetrieverError: true,
			// the manager starts without the retriever that failed to initialize, and retries it at each poll
			expectError: false,
			expectedInitCalls: map[string]bool{
				standardName:         true,
				fixtures.FlagsetBare: true,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()
			logger := slog.New(slog.DiscardHandler)
			cacheManager := cache.New(notification.NewDispatcher([]notifier.Notifier{}), "", logger)

			config := retrievermanager.ManagerConfig{
				FileFormat:                      protocol.FormatYAML,
				StartWithRetrieverError:         tt.startWithRetrieverError,
				PollingInterval:                 0, // Disable polling for tests,
				Name:                            nil,
				Ticker:                          nil,
				PersistentFlagConfigurationFile: "",
				DisableNotifierOnInit:           false,
				EnablePollingJitter:             false,
			}

			manager := retrievermanager.NewManager(config, tt.retrievers, cacheManager, logger)
			err := manager.Init(ctx)

			// Assert
			if tt.expectError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			// Verify that Init was called on the expected retrievers
			assertInitCalls(t, tt.retrievers, tt.expectedInitCalls)

			// Verify that the status of the expected retrievers was read during Init
			assertCalls(t, tt.retrievers, tt.expectedStatusCalls, statusCalled, "Status")

			// Clean up
			require.NoError(t, manager.Shutdown(ctx))
			assertCalls(t, tt.retrievers, tt.expectedShutdownCalls, shutdownCalled, "Shutdown")
		})
	}
}

// findRetrieverIndexByName returns the index of the first retriever exposing GetName() == name,
// or -1 when none matches.
func findRetrieverIndexByName(retrievers []retriever.Retriever, name string) int {
	for idx, r := range retrievers {
		if named, ok := r.(interface{ GetName() string }); ok && named.GetName() == name {
			return idx
		}
	}

	return -1
}

// initCalled reports whether Init was recorded as called on a mock retriever.
// The second return value is false when r is not an initializable mock type.
func initCalled(r retriever.Retriever) (bool, bool) {
	switch typed := r.(type) {
	case *mockretriever.InitializableRetriever:
		return typed.InitCalled, true
	default:
		return false, false
	}
}

// statusCalled reports whether Status was recorded as called on a mock retriever.
func statusCalled(r retriever.Retriever) (bool, bool) {
	switch typed := r.(type) {
	case *mockretriever.InitializableRetriever:
		return typed.StatusCalled, true
	default:
		return false, false
	}
}

// shutdownCalled reports whether Shutdown was recorded as called on a mock retriever.
func shutdownCalled(r retriever.Retriever) (bool, bool) {
	switch typed := r.(type) {
	case *mockretriever.InitializableRetriever:
		return typed.ShutdownCalled, true
	default:
		return false, false
	}
}

// assertCalls verifies that the method observed by called was called on each retriever that the test case expects.
func assertCalls(
	t *testing.T,
	retrievers []retriever.Retriever,
	expected map[string]bool,
	called func(retriever.Retriever) (bool, bool),
	method string,
) {
	t.Helper()

	for name := range expected {
		idx := findRetrieverIndexByName(retrievers, name)
		require.NotEqual(t, -1, idx, "Retriever %s should have been found", name)
		got, ok := called(retrievers[idx])
		require.True(t, ok, "%s cannot be observed on %s", method, name)
		assert.True(t, got, "%s should have been called on %s", method, name)
	}
}

// assertInitCalls verifies that Init was called on each retriever that the test
// case expects to have been initialized.
func assertInitCalls(t *testing.T, retrievers []retriever.Retriever, expected map[string]bool) {
	t.Helper()

	for name, shouldBeCalled := range expected {
		if !shouldBeCalled {
			continue
		}

		idx := findRetrieverIndexByName(retrievers, name)
		if !assert.NotEqual(t, -1, idx, "Retriever %s should have been found", name) {
			continue
		}

		if called, ok := initCalled(retrievers[idx]); ok {
			assert.True(t, called, "Init should have been called on %s", name)
		}
	}
}

func (r *formatHintingRetriever) Retrieve(_ context.Context) ([]byte, error) {
	return r.content, nil
}

func (r *formatHintingRetriever) OutputFormat() string {
	return r.format
}

// TestManagerInit_FormatHinterOverridesGlobalFileFormat verifies that a
// Retriever implementing FormatHinter causes the manager to parse its output
// with the declared format, overriding the global ManagerConfig.FileFormat.
//
// The TOML payload below would fail to parse as YAML (the configured global
// format), so a passing Init proves the hinter took effect.
func TestManagerInit_FormatHinterOverridesGlobalFileFormat(t *testing.T) {
	t.Parallel()

	tomlContent := []byte(`["test-flag"]
[test-flag.variations]
A = true
B = false
[test-flag.defaultRule]
variation = "A"
`)

	tests := []struct {
		name       string
		hintFormat string
		globalFmt  string
		wantErr    string
		wantFlags  []string
	}{
		{
			name:       "FormatHinter toml overrides global yaml",
			hintFormat: "toml",
			globalFmt:  protocol.FormatYAML,
			wantFlags:  []string{fixtures.FlagKeyTest},
		},
		{
			name:       "Empty FormatHinter falls back to global yaml and fails on toml content",
			hintFormat: "",
			globalFmt:  protocol.FormatYAML,
			wantErr: "impossible to retrieve the flags, please check your configuration: decoding the flags: " +
				"yaml: unmarshal errors:\n  line 1: cannot unmarshal !!seq into map[string]dto.DTO",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()
			logger := slog.New(slog.DiscardHandler)
			cacheManager := cache.New(notification.NewDispatcher([]notifier.Notifier{}), "", logger)

			r := &formatHintingRetriever{format: tt.hintFormat, content: tomlContent}
			config := retrievermanager.ManagerConfig{
				FileFormat:                      tt.globalFmt,
				PollingInterval:                 0,
				Name:                            nil,
				Ticker:                          nil,
				PersistentFlagConfigurationFile: "",
				DisableNotifierOnInit:           false,
				StartWithRetrieverError:         false,
				EnablePollingJitter:             false,
			}
			manager := retrievermanager.NewManager(config, []retriever.Retriever{r}, cacheManager, logger)
			err := manager.Init(ctx)

			if tt.wantErr != "" {
				require.EqualError(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			flags, allErr := cacheManager.AllFlags()
			require.NoError(t, allErr)
			assert.Equal(t, tt.wantFlags, slices.Sorted(maps.Keys(flags)))

			//nolint:errcheck // best-effort cleanup in test teardown
			_ = manager.Shutdown(ctx)
		})
	}
}

func newCountingRetriever() *countingRetriever {
	return &countingRetriever{retrieved: make(chan struct{}, 64)}
}

func (r *countingRetriever) Retrieve(_ context.Context) ([]byte, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.calls++

	select {
	case r.retrieved <- struct{}{}:
	default: // nobody listens: the retriever of a test that does not poll
	}

	if r.body == "" {
		return []byte(singleFlagBody), nil
	}

	return []byte(r.body), nil
}

func (r *countingRetriever) Calls() int {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.calls
}

func (r *countingRetriever) setBody(body string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.body = body
}

func newManualTicker() *manualTicker { return &manualTicker{ticks: make(chan time.Time, 1)} }

func (m *manualTicker) New(interval time.Duration) (<-chan time.Time, func()) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.intervals = append(m.intervals, interval)

	return m.ticks, func() {
		m.mu.Lock()
		defer m.mu.Unlock()

		m.stops++
	}
}

func (m *manualTicker) asked() []time.Duration {
	m.mu.Lock()
	defer m.mu.Unlock()

	return slices.Clone(m.intervals)
}

func (m *manualTicker) stopped() int {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.stops
}

// poll makes the manager poll once and returns when its retrievers have been called for it. The manager polls from its
// own goroutine, so the call is announced on the retriever.
func poll(t *testing.T, ticker *manualTicker, r *countingRetriever) {
	t.Helper()

	ticker.ticks <- time.Time{}

	<-r.retrieved
}

func newPollingManager(
	t *testing.T, r retriever.Retriever, jitter bool, ticker retrievermanager.Ticker,
) *retrievermanager.Manager {
	t.Helper()

	logger := slog.New(slog.DiscardHandler)
	cacheManager := cache.New(notification.NewDispatcher([]notifier.Notifier{}), "", logger)
	// ManagerConfig.PollingInterval is not clamped, the 1s floor lives in semaphore.Config.
	return retrievermanager.NewManager(retrievermanager.ManagerConfig{
		FileFormat:                      protocol.FormatJSON,
		PollingInterval:                 pollingInterval,
		EnablePollingJitter:             jitter,
		Ticker:                          ticker,
		Name:                            nil,
		PersistentFlagConfigurationFile: "",
		DisableNotifierOnInit:           false,
		StartWithRetrieverError:         false,
	}, []retriever.Retriever{r}, cacheManager, logger)
}

// TestManager_StartPolling: every tick of the ticker polls the retrievers and updates the cache, and the interval of
// the ticker is the polling interval, moved by at most a tenth with the jitter.
func TestManager_StartPolling(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		wantNewFlags []string
		wantMin      time.Duration
		wantMax      time.Duration
		jitter       bool
	}{
		{
			name: "without jitter", wantMin: pollingInterval, wantMax: pollingInterval,
			wantNewFlags: []string{"second-flag"},
		},
		{
			name: "with jitter", jitter: true, wantMin: pollingInterval * 9 / 10, wantMax: pollingInterval * 11 / 10,
			wantNewFlags: []string{"second-flag"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			r := newCountingRetriever()
			ticker := newManualTicker()
			manager := newPollingManager(t, r, tt.jitter, ticker.New)
			require.NoError(t, manager.Init(ctx))
			t.Cleanup(func() { assert.NoError(t, manager.Shutdown(ctx)) })

			<-r.retrieved // the retrieval of Init

			intervals := ticker.asked()
			require.Len(t, intervals, 1)
			assert.GreaterOrEqual(t, intervals[0], tt.wantMin)
			assert.LessOrEqual(t, intervals[0], tt.wantMax)

			for _, key := range tt.wantNewFlags {
				_, err := manager.GetFlag(key)
				require.Error(t, err, "the flag is not there before the poll")
			}

			// a poll that finds a second flag
			r.setBody(`{"test-flag":{"variations":{"A":true,"B":false},"defaultRule":{"variation":"A"}},` +
				`"second-flag":{"variations":{"A":true,"B":false},"defaultRule":{"variation":"B"}}}`)
			poll(t, ticker, r)

			assert.Equal(t, 2, r.Calls())

			require.EventuallyWithT(t, func(c *assert.CollectT) {
				for _, key := range tt.wantNewFlags {
					_, err := manager.GetFlag(key)
					assert.NoError(c, err, "the poll updates the cache")
				}
			}, time.Minute, time.Millisecond)
		})
	}
}

// TestManager_SetPaused: a paused manager reads no retriever on a tick, and a resumed one polls at the next tick.
func TestManager_SetPaused(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	r := newCountingRetriever()
	ticker := newManualTicker()
	manager := newPollingManager(t, r, false, ticker.New)
	require.NoError(t, manager.Init(ctx))
	t.Cleanup(func() { assert.NoError(t, manager.Shutdown(ctx)) })

	<-r.retrieved // the retrieval of Init
	manager.SetPaused(true)

	// the channel of the ticks holds one tick: when the third send returns, the poll has taken the second one, so it
	// has finished handling the first
	for range 3 {
		ticker.ticks <- time.Time{}
	}

	assert.Equal(t, 1, r.Calls(), "a paused manager read its retriever")

	manager.SetPaused(false)

	// same argument as above: after the third send the poll has handled the first tick. It fails by this assertion,
	// not by a hang, when the manager never resumes.
	for range 3 {
		ticker.ticks <- time.Time{}
	}

	assert.GreaterOrEqual(t, r.Calls(), 2, "a resumed manager did not poll")
}

// TestManagerShutdownStopsThePolling makes sure that Shutdown stops the background updater.
// Before this was fixed, the polling goroutine outlived Close() forever and kept retrieving
// flags, updating the cache and rewriting the persistent flag configuration file.
func TestManagerShutdownStopsThePolling(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		jitter bool
	}{
		{name: "without jitter"},
		{name: "with jitter", jitter: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()
			r := newCountingRetriever()
			ticker := newManualTicker()
			manager := newPollingManager(t, r, tt.jitter, ticker.New)
			require.NoError(t, manager.Init(ctx))

			<-r.retrieved // the retrieval of Init
			poll(t, ticker, r)

			require.NoError(t, manager.Shutdown(ctx))

			callsAtShutdown := r.Calls()

			// Shutdown has waited for the polling goroutine: nobody receives this tick any more, so it stays in the
			// channel and the retriever is not called.
			ticker.ticks <- time.Time{}

			assert.Len(t, ticker.ticks, 1, "the tick was not taken")
			assert.Equal(t, callsAtShutdown, r.Calls(), "the background updater is still polling after Shutdown")
			assert.Equal(t, 1, ticker.stopped(), "the ticker is stopped")
		})
	}
}

// TestManagerStopPollingIsIdempotent guards against a "close of closed channel" panic:
// SetOffline() calls StopPolling, and Shutdown() calls it again.
// Observable outcome: stopping the polling twice then shutting down neither panics nor returns an error.
func TestManagerStopPollingIsIdempotent(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	manager := newPollingManager(t, newCountingRetriever(), false, nil)
	require.NoError(t, manager.Init(ctx))

	var shutdownErr error

	assert.NotPanics(t, func() {
		manager.StopPolling()
		manager.StopPolling()
		shutdownErr = manager.Shutdown(ctx)
	})
	assert.NoError(t, shutdownErr)
}

// TestManagerStopPollingWithPollingDisabled makes sure that stopping a manager that never
// started a background updater is a no-op instead of a nil-pointer dereference.
// Observable outcome: starting and stopping a manager without background updater neither panics nor returns an error.
func TestManagerStopPollingWithPollingDisabled(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	logger := slog.New(slog.DiscardHandler)
	cacheManager := cache.New(notification.NewDispatcher([]notifier.Notifier{}), "", logger)
	manager := retrievermanager.NewManager(retrievermanager.ManagerConfig{
		FileFormat:                      protocol.FormatJSON,
		PollingInterval:                 -1 * time.Second,
		Name:                            nil,
		Ticker:                          nil,
		PersistentFlagConfigurationFile: "",
		DisableNotifierOnInit:           false,
		StartWithRetrieverError:         false,
		EnablePollingJitter:             false,
	}, []retriever.Retriever{newCountingRetriever()}, cacheManager, logger)
	require.NoError(t, manager.Init(ctx))

	var shutdownErr error

	assert.NotPanics(t, func() {
		manager.StartPolling(ctx)
		manager.StopPolling()
		shutdownErr = manager.Shutdown(ctx)
	})
	assert.NoError(t, shutdownErr)
}
