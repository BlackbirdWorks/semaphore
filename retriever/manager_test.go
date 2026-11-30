package retriever_test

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
	"github.com/blackbirdworks/semaphore/internal/protocol"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/retriever"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/mock/mockretriever"
)

const (
	simpleName   = "simple"
	standardName = "standard"
)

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
				mockretriever.NewInitializableRetrieverLegacy(fixtures.Legacy),
				mockretriever.NewInitializableRetriever(standardName),
				mockretriever.NewInitializableRetrieverWithFlagset(fixtures.FlagsetBare),
			},
			expectError: false,
			expectedInitCalls: map[string]bool{
				fixtures.Legacy:      true,
				standardName:         true,
				fixtures.FlagsetBare: true,
			},
			expectedStatusCalls: map[string]bool{
				fixtures.Legacy:      true,
				standardName:         true,
				fixtures.FlagsetBare: true,
			},
			expectedShutdownCalls: map[string]bool{
				fixtures.Legacy:      true,
				standardName:         true,
				fixtures.FlagsetBare: true,
			},
		},
		{
			name: "Mixed retriever types with one initialization failure",
			retrievers: []retriever.Retriever{
				mockretriever.NewSimpleRetriever(simpleName),
				mockretriever.NewInitializableRetrieverLegacy(fixtures.Legacy),
				mockretriever.NewInitializableRetriever(standardName),
				mockretriever.NewInitializableRetrieverWithFlagset(fixtures.FlagsetBare),
			},
			expectError: false,
			expectedInitCalls: map[string]bool{
				fixtures.Legacy:      true,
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
				func() *mockretriever.InitializableRetrieverWithFlagset {
					r := mockretriever.NewInitializableRetrieverWithFlagset(fixtures.FlagsetBare)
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
				mockretriever.NewInitializableRetrieverWithFlagset(fixtures.FlagsetBare),
			},
			startWithRetrieverError: true,
			// Still errors during initialization phase, StartWithRetrieverError only applies to retrieval phase
			expectError: true,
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
			cacheManager := cache.New(notification.NewService([]notifier.Notifier{}), "", logger)

			config := retriever.ManagerConfig{
				FileFormat:              protocol.FormatYAML,
				StartWithRetrieverError: tt.startWithRetrieverError,
				PollingInterval:         0, // Disable polling for tests
			}

			manager := retriever.NewManager(config, tt.retrievers, cacheManager, logger)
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
	case *mockretriever.InitializableRetrieverLegacy:
		return typed.InitCalled, true
	case *mockretriever.InitializableRetriever:
		return typed.InitCalled, true
	case *mockretriever.InitializableRetrieverWithFlagset:
		return typed.InitCalled, true
	default:
		return false, false
	}
}

// statusCalled reports whether Status was recorded as called on a mock retriever.
func statusCalled(r retriever.Retriever) (bool, bool) {
	switch typed := r.(type) {
	case *mockretriever.InitializableRetrieverLegacy:
		return typed.StatusCalled, true
	case *mockretriever.InitializableRetriever:
		return typed.StatusCalled, true
	case *mockretriever.InitializableRetrieverWithFlagset:
		return typed.StatusCalled, true
	default:
		return false, false
	}
}

// shutdownCalled reports whether Shutdown was recorded as called on a mock retriever.
func shutdownCalled(r retriever.Retriever) (bool, bool) {
	switch typed := r.(type) {
	case *mockretriever.InitializableRetrieverLegacy:
		return typed.ShutdownCalled, true
	case *mockretriever.InitializableRetriever:
		return typed.ShutdownCalled, true
	case *mockretriever.InitializableRetrieverWithFlagset:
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

// formatHintingRetriever is a local test double that implements
// retriever.FormatHinter so the test can verify that the manager honors the
// retriever-declared output format.
type formatHintingRetriever struct {
	format  string
	content []byte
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
			cacheManager := cache.New(notification.NewService([]notifier.Notifier{}), "", logger)

			r := &formatHintingRetriever{format: tt.hintFormat, content: tomlContent}
			config := retriever.ManagerConfig{
				FileFormat:      tt.globalFmt,
				PollingInterval: 0,
			}
			manager := retriever.NewManager(config, []retriever.Retriever{r}, cacheManager, logger)
			err := manager.Init(ctx)

			if tt.wantErr != "" {
				require.EqualError(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			flags, allErr := cacheManager.AllFlags()
			require.NoError(t, allErr)
			assert.Equal(t, tt.wantFlags, slices.Sorted(maps.Keys(flags)))

			_ = manager.Shutdown(ctx)
		})
	}
}

// countingRetriever counts how many times Retrieve was called. It is read from the test
// goroutine while the background updater writes to it, hence the mutex.
type countingRetriever struct {
	mu    sync.Mutex
	calls int
}

func (r *countingRetriever) Retrieve(_ context.Context) ([]byte, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.calls++

	return []byte(`{"test-flag":{"variations":{"A":true,"B":false},` +
		`"defaultRule":{"variation":"A"}}}`), nil
}

func (r *countingRetriever) Calls() int {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.calls
}

func newPollingManager(t *testing.T, r retriever.Retriever, jitter bool) *retriever.Manager {
	t.Helper()

	logger := slog.New(slog.DiscardHandler)
	cacheManager := cache.New(notification.NewService([]notifier.Notifier{}), "", logger)
	// ManagerConfig.PollingInterval is not clamped, the 1s floor lives in ffclient.Config.
	return retriever.NewManager(retriever.ManagerConfig{
		FileFormat:          protocol.FormatJSON,
		PollingInterval:     10 * time.Millisecond,
		EnablePollingJitter: jitter,
	}, []retriever.Retriever{r}, cacheManager, logger)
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
			r := &countingRetriever{}
			manager := newPollingManager(t, r, tt.jitter)
			require.NoError(t, manager.Init(ctx))

			require.Eventually(t, func() bool { return r.Calls() > 1 },
				time.Second, 10*time.Millisecond, "the polling never started")

			require.NoError(t, manager.Shutdown(ctx))

			callsAtShutdown := r.Calls()

			require.Never(t, func() bool { return r.Calls() > callsAtShutdown },
				200*time.Millisecond, 10*time.Millisecond,
				"the background updater is still polling after Shutdown")
		})
	}
}

// TestManagerStopPollingIsIdempotent guards against a "close of closed channel" panic:
// SetOffline() calls StopPolling, and Shutdown() calls it again.
// Observable outcome: stopping the polling twice then shutting down neither panics nor returns an error.
func TestManagerStopPollingIsIdempotent(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	manager := newPollingManager(t, &countingRetriever{}, false)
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
	cacheManager := cache.New(notification.NewService([]notifier.Notifier{}), "", logger)
	manager := retriever.NewManager(retriever.ManagerConfig{
		FileFormat:      protocol.FormatJSON,
		PollingInterval: -1 * time.Second,
	}, []retriever.Retriever{&countingRetriever{}}, cacheManager, logger)
	require.NoError(t, manager.Init(ctx))

	var shutdownErr error

	assert.NotPanics(t, func() {
		manager.StartPolling(ctx)
		manager.StopPolling()
		shutdownErr = manager.Shutdown(ctx)
	})
	assert.NoError(t, shutdownErr)
}
