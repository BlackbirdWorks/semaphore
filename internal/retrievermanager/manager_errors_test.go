package retrievermanager_test

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/cache"
	"github.com/blackbirdworks/semaphore/internal/notification"
	"github.com/blackbirdworks/semaphore/internal/retrievermanager"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/retriever"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const persistedFlags = `test-flag:
  variations:
    A: true
    B: false
  defaultRule:
    variation: A
`

var (
	errTheSourceIsDown = errors.New("the source is down")
	errCannotClose     = errors.New("cannot close")
	errNo              = errors.New("no")
)

// failingRetriever never retrieves anything.
type failingRetriever struct{}

// shutdownFailingRetriever retrieves flags but cannot be shut down.
type shutdownFailingRetriever struct{ countingRetriever }

// secretRetriever holds a credential in a field that a "%v" of the struct would print, and cannot be shut down.
type secretRetriever struct{ Token string }

type initFailingRetriever struct{ countingRetriever }

func (failingRetriever) Retrieve(context.Context) ([]byte, error) {
	return nil, errTheSourceIsDown
}

func (*shutdownFailingRetriever) Init(context.Context, *string) error { return nil }

func (*shutdownFailingRetriever) Shutdown(context.Context) error { return errCannotClose }

func (*shutdownFailingRetriever) Status() retriever.Status { return retriever.RetrieverReady }

func newErrorManager(r retriever.Retriever, conf retrievermanager.ManagerConfig) *retrievermanager.Manager {
	logger := slog.New(slog.DiscardHandler)
	cacheManager := cache.New(notification.NewDispatcher([]notifier.Notifier{}), "", logger)

	return retrievermanager.NewManager(conf, []retriever.Retriever{r}, cacheManager, logger)
}

func TestManagerInit_FirstRetrieverError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		persisted   *string // content of the persistent flag configuration file, nil when there is none
		name        string
		format      string // the format of the retrievers: the persistent file is YAML whatever it is
		wantErr     string
		withFile    bool
		startAnyway bool
		wantFlag    bool
	}{
		{name: "no persistent file and no tolerance fails", wantErr: "impossible to retrieve the flags"},
		{name: "starts without flags when the retriever error is tolerated", startAnyway: true},
		{name: "serves the persisted flags", withFile: true, persisted: new(persistedFlags), wantFlag: true},
		{
			name:      "serves the persisted flags when the retrievers are JSON",
			withFile:  true,
			persisted: new(persistedFlags),
			format:    protocol.FormatJSON,
			wantFlag:  true,
		},
		{
			name:      "serves the persisted flags when the retrievers are TOML",
			withFile:  true,
			persisted: new(persistedFlags),
			format:    protocol.FormatTOML,
			wantFlag:  true,
		},
		{
			name:     "missing persistent file fails",
			withFile: true,
			wantErr:  "impossible to use the persistent flag configuration file",
		},
		{name: "missing persistent file is tolerated", withFile: true, startAnyway: true},
		{name: "unreadable persistent content fails", withFile: true, persisted: new("{not: [yaml"),
			wantErr: "impossible to use the persistent flag configuration file"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			conf := retrievermanager.ManagerConfig{
				FileFormat:                      cmp.Or(tt.format, protocol.FormatYAML),
				StartWithRetrieverError:         tt.startAnyway,
				Name:                            nil,
				Ticker:                          nil,
				PersistentFlagConfigurationFile: "",
				PollingInterval:                 0,
				DisableNotifierOnInit:           false,
				EnablePollingJitter:             false,
			}
			if tt.withFile {
				conf.PersistentFlagConfigurationFile = filepath.Join(t.TempDir(), "persist.yaml")
				if tt.persisted != nil {
					require.NoError(t, os.WriteFile(conf.PersistentFlagConfigurationFile, []byte(*tt.persisted), 0o600))
				}
			}

			mgr := newErrorManager(failingRetriever{}, conf)

			err := mgr.Init(context.Background())
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)

			//nolint:errcheck // best-effort cleanup in defer
			defer func() { _ = mgr.Shutdown(context.Background()) }()

			flags, err := mgr.GetFlagsFromCache(context.Background())
			readOnly, errReadOnly := mgr.GetFlagsFromCacheReadOnly(context.Background())
			require.NoError(t, errReadOnly)
			assert.Len(t, readOnly, len(flags))

			if tt.wantFlag {
				require.NoError(t, err)
				assert.Contains(t, flags, fixtures.FlagKeyTest)

				f, getFlagErr := mgr.GetFlag(fixtures.FlagKeyTest)
				require.NoError(t, getFlagErr)
				assert.NotNil(t, f)
				assert.False(t, mgr.GetCacheRefreshDate().IsZero())
			} else {
				require.NoError(t, err)
				assert.Empty(t, flags, "the relay starts, every flag evaluates to its default")
			}
		})
	}
}

func TestManagerForceRefresh(t *testing.T) {
	t.Parallel()

	tests := []struct {
		retriever retriever.Retriever
		name      string
		want      bool
	}{
		{name: "refreshes from a working retriever", retriever: &countingRetriever{}, want: true},
		{name: "reports a failing retriever", retriever: failingRetriever{}, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mgr := newErrorManager(
				tt.retriever,
				retrievermanager.ManagerConfig{FileFormat: protocol.FormatJSON, StartWithRetrieverError: true,
					Name:                            nil,
					Ticker:                          nil,
					PersistentFlagConfigurationFile: "",
					PollingInterval:                 0,
					DisableNotifierOnInit:           false,
					EnablePollingJitter:             false,
				},
			)

			require.NoError(t, mgr.Init(context.Background()))
			//nolint:errcheck // best-effort cleanup in defer
			defer func() { _ = mgr.Shutdown(context.Background()) }()

			assert.Equal(t, tt.want, mgr.ForceRefresh(context.Background()))
		})
	}
}

func TestManagerGetFlagsFromCacheWithoutManager(t *testing.T) {
	t.Parallel()

	var m *retrievermanager.Manager

	_, err := m.GetFlagsFromCache(context.Background())
	require.ErrorContains(t, err, "cache is not initialized")
	_, err = m.GetFlagsFromCacheReadOnly(context.Background())
	assert.ErrorContains(t, err, "cache is not initialized")
}

func TestManagerShutdownReportsTheRetrieversThatFail(t *testing.T) {
	t.Parallel()

	mgr := newErrorManager(&shutdownFailingRetriever{}, retrievermanager.ManagerConfig{FileFormat: protocol.FormatJSON,
		Name:                            nil,
		Ticker:                          nil,
		PersistentFlagConfigurationFile: "",
		PollingInterval:                 0,
		DisableNotifierOnInit:           false,
		StartWithRetrieverError:         false,
		EnablePollingJitter:             false,
	})
	require.NoError(t, mgr.Init(context.Background()))
	assert.ErrorContains(t, mgr.Shutdown(context.Background()), "error while shutting down the retrievers")
}

func (secretRetriever) Retrieve(context.Context) ([]byte, error) { return []byte(singleFlagBody), nil }

func (secretRetriever) Init(context.Context, *string) error { return nil }

func (secretRetriever) Shutdown(context.Context) error { return errCannotClose }

func (secretRetriever) Status() retriever.Status { return retriever.RetrieverReady }

// TestManagerShutdownErrorNamesTheTypeNotTheValue: the error of a failed shutdown and the log of the manager never
// carry the fields of the retriever that failed.
func TestManagerShutdownErrorNamesTheTypeNotTheValue(t *testing.T) {
	t.Parallel()

	token := testsecret.Decode("c2hoLW5vdC1hLXJlYWwtdG9rZW4=")

	var logs bytes.Buffer

	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	cacheManager := cache.New(notification.NewDispatcher([]notifier.Notifier{}), "", logger)
	manager := retrievermanager.NewManager(retrievermanager.ManagerConfig{FileFormat: protocol.FormatJSON,
		Name:                            nil,
		Ticker:                          nil,
		PersistentFlagConfigurationFile: "",
		PollingInterval:                 0,
		DisableNotifierOnInit:           false,
		StartWithRetrieverError:         false,
		EnablePollingJitter:             false,
	},
		[]retriever.Retriever{secretRetriever{Token: token}}, cacheManager, logger)

	require.NoError(t, manager.Init(context.Background()))

	err := manager.Shutdown(context.Background())

	require.ErrorContains(t, err, "error while shutting down the retrievers: [retrievermanager_test.secretRetriever]")
	assert.NotContains(t, err.Error(), token)
	assert.NotContains(t, logs.String(), token)
}

func TestManagerInitFailsWhenARetrieverCannotInitialise(t *testing.T) {
	t.Parallel()

	mgr := newErrorManager(&initFailingRetriever{}, retrievermanager.ManagerConfig{FileFormat: protocol.FormatJSON,
		Name:                            nil,
		Ticker:                          nil,
		PersistentFlagConfigurationFile: "",
		PollingInterval:                 0,
		DisableNotifierOnInit:           false,
		StartWithRetrieverError:         false,
		EnablePollingJitter:             false,
	})
	err := mgr.Init(context.Background())
	require.ErrorContains(t, err, "error while initializing the retrievers")
	// the cause and the retriever that failed are in the error, and errors.Is reaches the cause.
	require.ErrorIs(t, err, errNo)
	assert.ErrorContains(t, err, "retriever *retrievermanager_test.initFailingRetriever: no")
}

func (*initFailingRetriever) Init(context.Context, *string) error { return errNo }

func (*initFailingRetriever) Shutdown(context.Context) error { return nil }

func (*initFailingRetriever) Status() retriever.Status { return retriever.RetrieverNotReady }

// TestManagerShutdown_ClosesTheCacheWhenARetrieverFails: a retriever that cannot be shut down is reported, and
// the cache manager is closed all the same.
func TestManagerShutdown_ClosesTheCacheWhenARetrieverFails(t *testing.T) {
	t.Parallel()

	conf := retrievermanager.ManagerConfig{FileFormat: protocol.FormatJSON,
		Name:                            nil,
		Ticker:                          nil,
		PersistentFlagConfigurationFile: "",
		PollingInterval:                 0,
		DisableNotifierOnInit:           false,
		StartWithRetrieverError:         false,
		EnablePollingJitter:             false,
	}
	manager := newErrorManager(&shutdownFailingRetriever{}, conf)
	require.NoError(t, manager.Init(context.Background()))

	_, err := manager.GetFlagsFromCache(context.Background())
	require.NoError(t, err)

	require.ErrorContains(t, manager.Shutdown(context.Background()), "error while shutting down the retrievers")

	_, err = manager.GetFlagsFromCache(context.Background())
	assert.Error(t, err, "the cache was closed")
}
