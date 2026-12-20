package retrievermanager_test

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/cache"
	"github.com/blackbirdworks/semaphore/internal/notification"
	"github.com/blackbirdworks/semaphore/internal/retrievermanager"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/retriever"
)

const (
	flagA    = "flag-a"
	flagB    = "flag-b"
	twoFlags = `{"flag-a":{"variations":{"A":true,"B":false},"defaultRule":{"variation":"A"}},` +
		`"flag-b":{"variations":{"A":true,"B":false},"defaultRule":{"variation":"B"}}}`
	oneFlag = `{"flag-a":{"variations":{"A":true,"B":false},"defaultRule":{"variation":"A"}}}`
)

// scriptedRetriever returns its contents one per call, and the last one for the calls after.
type scriptedRetriever struct {
	contents []string
	mu       sync.Mutex
	next     int
}

// deletionRecorder records the keys that the notifications report as deleted.
type deletionRecorder struct {
	deleted []string
	mu      sync.Mutex
}

func (r *scriptedRetriever) Retrieve(_ context.Context) ([]byte, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	idx := min(r.next, len(r.contents)-1)
	r.next++

	return []byte(r.contents[idx]), nil
}

func (n *deletionRecorder) Notify(_ context.Context, diff notifier.DiffCache) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.deleted = append(n.deleted, slices.Sorted(maps.Keys(diff.Deleted))...)

	return nil
}

func (n *deletionRecorder) Deleted() []string {
	n.mu.Lock()
	defer n.mu.Unlock()

	return slices.Sorted(slices.Values(n.deleted))
}

func TestManager_ForceRefresh(t *testing.T) {
	t.Parallel()

	type step struct {
		content   string
		wantFlags []string
		wantOK    bool
	}

	tests := []struct {
		name        string
		format      string
		first       string
		wantInitErr string
		wantFirst   []string
		steps       []step
		wantDeleted []string
	}{
		{
			format:    protocol.FormatYAML,
			name:      "zero bytes keep the flags and report an error",
			first:     twoFlags,
			wantFirst: []string{flagA, flagB},
			steps: []step{
				{content: "", wantOK: false, wantFlags: []string{flagA, flagB}},
				{content: twoFlags, wantOK: true, wantFlags: []string{flagA, flagB}},
			},
			wantDeleted: nil,
		},
		{
			format:    protocol.FormatYAML,
			name:      "white space only keeps the flags and reports an error",
			first:     twoFlags,
			wantFirst: []string{flagA, flagB},
			steps: []step{
				{content: " \n\t\r\n", wantOK: false, wantFlags: []string{flagA, flagB}},
				{content: oneFlag, wantOK: true, wantFlags: []string{flagA}},
			},
			wantDeleted: []string{flagB},
		},
		{
			format:    protocol.FormatYAML,
			name:      "an explicitly empty document still means no flags",
			first:     twoFlags,
			wantFirst: []string{flagA, flagB},
			steps: []step{
				{content: "{}", wantOK: true, wantFlags: []string{}},
				{content: twoFlags, wantOK: true, wantFlags: []string{flagA, flagB}},
			},
			wantDeleted: []string{flagA, flagB},
		},
		{
			format:    protocol.FormatYAML,
			name:      "a document of only comments keeps the flags",
			first:     twoFlags,
			wantFirst: []string{flagA, flagB},
			steps: []step{
				{content: "# flags go here\n", wantOK: false, wantFlags: []string{flagA, flagB}},
				{content: "---\n", wantOK: false, wantFlags: []string{flagA, flagB}},
				{content: "---\n# nothing", wantOK: false, wantFlags: []string{flagA, flagB}},
				{content: "null", wantOK: false, wantFlags: []string{flagA, flagB}},
				{content: "\ufeff", wantOK: false, wantFlags: []string{flagA, flagB}},
				{content: "\x00\x00", wantOK: false, wantFlags: []string{flagA, flagB}},
			},
			wantDeleted: nil,
		},
		{
			format:    protocol.FormatJSON,
			name:      "JSON null keeps the flags",
			first:     twoFlags,
			wantFirst: []string{flagA, flagB},
			steps: []step{
				{content: "null", wantOK: false, wantFlags: []string{flagA, flagB}},
				{content: "{}", wantOK: true, wantFlags: []string{}},
			},
			wantDeleted: []string{flagA, flagB},
		},
		{
			format:    protocol.FormatTOML,
			name:      "a TOML file of only comments means no flags",
			first:     "[flag-a.variations]\nA = true\nB = false\n[flag-a.defaultRule]\nvariation = \"A\"\n",
			wantFirst: []string{flagA},
			steps: []step{
				{content: "", wantOK: false, wantFlags: []string{flagA}},
				{content: "# no flags\n", wantOK: true, wantFlags: []string{}},
			},
			wantDeleted: []string{flagA},
		},
		{
			format: protocol.FormatJSON,
			name:   "a first load with zero bytes fails to decode as JSON",
			first:  "",
			wantInitErr: "impossible to retrieve the flags, please check your configuration: decoding the flags: " +
				"jsontext: unexpected EOF",
			wantFirst: nil,
		},
		{
			format:    protocol.FormatTOML,
			name:      "a first load with zero bytes means no flags in TOML",
			first:     "",
			wantFirst: []string{},
			steps: []step{
				{content: "", wantOK: false, wantFlags: []string{}},
			},
			wantDeleted: nil,
		},
		{
			format:    protocol.FormatYAML,
			name:      "a first load with zero bytes means no flags",
			first:     "",
			wantFirst: []string{},
			steps: []step{
				{content: twoFlags, wantOK: true, wantFlags: []string{flagA, flagB}},
				{content: "", wantOK: false, wantFlags: []string{flagA, flagB}},
			},
			wantDeleted: nil,
		},
		{
			format:    protocol.FormatYAML,
			name:      "a document that does not parse keeps the flags",
			first:     twoFlags,
			wantFirst: []string{flagA, flagB},
			steps: []step{
				{content: twoFlags[:40], wantOK: false, wantFlags: []string{flagA, flagB}},
			},
			wantDeleted: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()
			logger := slog.New(slog.DiscardHandler)
			recorder := &deletionRecorder{}
			cacheManager := cache.New(notification.NewDispatcher([]notifier.Notifier{recorder}), "", logger)

			contents := []string{tt.first}
			for _, s := range tt.steps {
				contents = append(contents, s.content)
			}

			manager := retrievermanager.NewManager(
				retrievermanager.ManagerConfig{FileFormat: tt.format, DisableNotifierOnInit: true,
					Name:                            nil,
					Ticker:                          nil,
					PersistentFlagConfigurationFile: "",
					PollingInterval:                 0,
					StartWithRetrieverError:         false,
					EnablePollingJitter:             false,
				},
				[]retriever.Retriever{&scriptedRetriever{contents: contents}}, cacheManager, logger)
			flagKeys := func() []string {
				flags, err := cacheManager.AllFlags()
				require.NoError(t, err)

				return append([]string{}, slices.Sorted(maps.Keys(flags))...)
			}

			if tt.wantInitErr != "" {
				require.EqualError(t, manager.Init(ctx), tt.wantInitErr)
				assert.Equal(t, []string{}, flagKeys())

				return
			}

			require.NoError(t, manager.Init(ctx))

			assert.Equal(t, tt.wantFirst, flagKeys())

			for _, s := range tt.steps {
				assert.Equal(t, s.wantOK, manager.ForceRefresh(ctx), s.content)
				assert.Equal(t, s.wantFlags, flagKeys(), s.content)
			}

			// Shutdown waits for the notifications in flight.
			require.NoError(t, manager.Shutdown(ctx))
			assert.Equal(t, tt.wantDeleted, recorder.Deleted())
		})
	}
}

func TestManager_ForceRefresh_SeveralRetrievers(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		second    []string
		wantFlags []string
		wantOK    bool
	}{
		{name: "one empty retriever fails the whole refresh", second: []string{oneFlag, ""}, wantOK: false,
			wantFlags: []string{flagA, flagB}},
		{name: "all retrievers with content are merged", second: []string{oneFlag, oneFlag}, wantOK: true,
			wantFlags: []string{flagA, flagB}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()
			logger := slog.New(slog.DiscardHandler)
			cacheManager := cache.New(notification.NewDispatcher(nil), "", logger)
			manager := retrievermanager.NewManager(
				retrievermanager.ManagerConfig{FileFormat: protocol.FormatJSON,
					Name:                            nil,
					Ticker:                          nil,
					PersistentFlagConfigurationFile: "",
					PollingInterval:                 0,
					DisableNotifierOnInit:           false,
					StartWithRetrieverError:         false,
					EnablePollingJitter:             false,
				},
				[]retriever.Retriever{
					&scriptedRetriever{contents: []string{twoFlags, twoFlags}},
					&scriptedRetriever{contents: tt.second},
				}, cacheManager, logger)

			require.NoError(t, manager.Init(ctx))
			assert.Equal(t, tt.wantOK, manager.ForceRefresh(ctx))

			flags, err := cacheManager.AllFlags()
			require.NoError(t, err)
			assert.Equal(t, tt.wantFlags, slices.Sorted(maps.Keys(flags)))
			require.NoError(t, manager.Shutdown(ctx))
		})
	}
}
