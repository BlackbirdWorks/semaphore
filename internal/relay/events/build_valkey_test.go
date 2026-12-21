package events_test

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
)

const connStore = "store"

const envPass = "VK_PASS"

const passwordSetting = "connection.password: "

const valkeyConnections = `version: 2
connections:
  store: {type: valkey, addresses: ["127.0.0.1:1"], password: {fromEnv: VK_PASS}}
  other: {type: valkey, addresses: ["127.0.0.1:2"]}
  cache: {type: redis, addresses: ["127.0.0.1:3"]}
`

func TestBuilder_ValkeyExporter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		body          string
		wantPrefix    string
		wantEventType string
		wantHourly    time.Duration
		wantDaily     time.Duration
	}{
		{
			name:       "defaults",
			body:       "exporters:\n  e: {kind: valkey, connection: store, eventType: usage}\n",
			wantPrefix: valkeyexporter.DefaultKeyPrefix, wantHourly: 7 * 24 * time.Hour, wantDaily: 30 * 24 * time.Hour,
			wantEventType: events.EventTypeUsage,
		},
		{
			name: "every setting",
			body: "exporters:\n  e: {kind: valkey, connection: store, eventType: usage, keyPrefix: acme, " +
				"hourlyRetention: 12h, dailyRetention: 48h}\n",
			wantPrefix:    "acme",
			wantHourly:    12 * time.Hour,
			wantDaily:     48 * time.Hour,
			wantEventType: events.EventTypeUsage,
		},
		{
			name: "hourly buckets off",
			body: "exporters:\n  e: {kind: valkey, connection: store, eventType: usage, hourlyBuckets: false, " +
				"hourlyRetention: 12h}\n",
			wantPrefix:    valkeyexporter.DefaultKeyPrefix,
			wantHourly:    0,
			wantDaily:     30 * 24 * time.Hour,
			wantEventType: events.EventTypeUsage,
		},
		{
			name:          "daily buckets off",
			body:          "exporters:\n  e: {kind: valkey, connection: store, eventType: usage, dailyBuckets: false}\n",
			wantPrefix:    valkeyexporter.DefaultKeyPrefix,
			wantHourly:    7 * 24 * time.Hour,
			wantDaily:     0,
			wantEventType: events.EventTypeUsage,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, opts := parseDoc(t, valkeyConnections+tt.body, map[string]string{envPass: "s3cret-pass"})

			built, err := events.Builder{Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
			require.NoError(t, err)
			require.Len(t, built, 1)

			got, ok := built[0].Inner.Reveal().(*valkeyexporter.Exporter)
			require.True(t, ok)

			assert.Equal(t, tt.wantPrefix, got.KeyPrefix)
			assert.Equal(t, tt.wantHourly, got.HourlyRetention)
			assert.Equal(t, tt.wantDaily, got.DailyRetention)
			assert.Equal(t, tt.wantEventType, built[0].EventType)
			assert.Equal(t, bootstrap.ExporterValkey, built[0].Kind)
			assert.Same(t, got, built[0].Closer)
			require.NotNil(t, built[0].ReadOnly, "the kind tells its read-only state")
			assert.Equal(t, got.ReadOnly(), built[0].ReadOnly())
		})
	}
}

func TestBuilder_ValkeyExporter_Clock(t *testing.T) {
	t.Parallel()

	cfg, opts := parseDoc(
		t,
		valkeyConnections+"exporters:\n  e: {kind: valkey, connection: other, eventType: usage}\n",
		nil,
	)
	instant := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)

	built, err := events.Builder{Secrets: opts, Now: func() time.Time { return instant }}.
		Exporters(t.Context(), events.SpecsFrom(cfg))
	require.NoError(t, err)

	got, ok := built[0].Inner.Reveal().(*valkeyexporter.Exporter)
	require.True(t, ok)
	assert.Equal(t, instant, got.Now())
}

func TestBuilder_ValkeyExporter_Errors(t *testing.T) {
	t.Parallel()

	conns := func() map[string]bootstrap.Connection {
		cfg, _ := parseDoc(t, valkeyConnections+"exporters:\n  e: {kind: log}\n", map[string]string{envPass: "x"})

		return cfg.Connections
	}

	tests := []struct {
		name    string
		wantErr error
		exp     bootstrap.Exporter
	}{
		{
			name:    "the feature event type",
			wantErr: events.ErrInvalidSettings,
			exp: bootstrap.Exporter{
				Kind:       bootstrap.ExporterValkey,
				Connection: connStore,
				EventType:  events.EventTypeFeature,
			},
		},
		{
			name: "no event type", wantErr: events.ErrInvalidSettings,
			exp: bootstrap.Exporter{Kind: bootstrap.ExporterValkey, Connection: connStore},
		},
		{
			name: "no connection", wantErr: events.ErrInvalidSettings,
			exp: bootstrap.Exporter{Kind: bootstrap.ExporterValkey, EventType: events.EventTypeUsage},
		},
		{
			name:    "an unknown connection",
			wantErr: events.ErrUnknownConnection,
			exp: bootstrap.Exporter{
				Kind:       bootstrap.ExporterValkey,
				Connection: "nope",
				EventType:  events.EventTypeUsage,
			},
		},
		{
			name:    "a connection of another type",
			wantErr: events.ErrWrongConnectionKind,
			exp: bootstrap.Exporter{
				Kind:       bootstrap.ExporterValkey,
				Connection: "cache",
				EventType:  events.EventTypeUsage,
			},
		},
		{
			name: "both bucket kinds off", wantErr: events.ErrInvalidSettings,
			exp: bootstrap.Exporter{
				Kind: bootstrap.ExporterValkey, Connection: connStore, EventType: events.EventTypeUsage,
				HourlyBuckets: new(false), DailyBuckets: new(false),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			specs := events.Specs{Connections: conns(), Exporters: map[string]bootstrap.Exporter{"e": tt.exp}}

			_, err := events.Builder{Secrets: bootstrap.LoadOptions{
				LookupEnv:          func(string) (string, bool) { return "x", true },
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			}}.Exporters(t.Context(), specs)
			require.ErrorIs(t, err, tt.wantErr)
		})
	}
}

func TestBuilder_ValkeyExporter_Identity(t *testing.T) {
	t.Parallel()

	build := func(prefix, pass string) string {
		cfg, opts := parseDoc(t, valkeyConnections+
			"exporters:\n  e: {kind: valkey, connection: store, eventType: usage, keyPrefix: "+prefix+"}\n",
			map[string]string{envPass: pass})

		built, err := events.Builder{Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
		require.NoError(t, err)

		return built[0].Identity
	}

	same := build("a", "one")
	assert.Equal(t, same, build("a", "one"), "the same entry is the same exporter")
	assert.NotEqual(t, same, build("b", "one"), "another prefix is another exporter")
	assert.NotEqual(t, same, build("a", "two"), "a rotated password rebuilds the exporter")
}

// TestBuilder_ValkeyExporter_UnreachableStore: building never dials; the flush fails with the class of the
// failure, with no address and no secret in it.
func TestBuilder_ValkeyExporter_UnreachableStore(t *testing.T) {
	t.Parallel()

	cfg, opts := parseDoc(t, valkeyConnections+"exporters:\n  e: {kind: valkey, connection: store, eventType: usage}\n",
		map[string]string{envPass: "s3cret-pass-value"})

	built, err := events.Builder{Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
	require.NoError(t, err, "a store that is down does not stop the build")

	t.Cleanup(func() { assert.NoError(t, built[0].Closer.Close()) })

	used := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
	record := exporter.NewUsageEvent(&exporter.UsageEventParams{
		FlagSet:     "s",
		Key:         "f",
		Count:       1,
		LastUsed:    used,
		WindowStart: used,
		WindowEnd:   used,
	})

	err = built[0].Config.Exporter.Export(context.Background(), []exporter.ExportableEvent{record})
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "127.0.0.1")
	assert.NotContains(t, err.Error(), "s3cret-pass-value")
}

// The open of the reader store ends with its context while the dial is still waiting for the server: the open timeout
// is the one of the context, not the connect timeout of the client.
func TestBuilder_ValkeyExporter_OpenHonoursContext(t *testing.T) {
	t.Parallel()

	// a server that takes the connection and never answers
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, listener.Close()) })

	accepted := make(chan struct{})

	go func() {
		conn, acceptErr := listener.Accept()
		if acceptErr != nil {
			return
		}

		defer func() { assert.NoError(t, conn.Close()) }()

		close(accepted)

		// the peer holds the connection open and silent until the test ends: a peer that closed it when the client
		// spoke would fail the dial by itself, and the test would race the failure of the dial against the cancel
		<-t.Context().Done()
	}()

	cfg, opts := parseDoc(t, "version: 2\nconnections:\n  store: {type: valkey, addresses: [\""+
		listener.Addr().String()+"\"]}\nexporters:\n  e: {kind: valkey, connection: store, eventType: usage}\n", nil)

	defs, err := events.Builder{Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
	require.NoError(t, err)
	require.NotNil(t, defs[0].Usage)

	ctx, cancel := context.WithCancel(t.Context())
	failed := make(chan error, 1)

	go func() {
		_, _, openErr := defs[0].Usage.Open(ctx)
		failed <- openErr
	}()

	bound, stop := context.WithTimeout(t.Context(), 20*time.Second)
	defer stop()

	select {
	case <-accepted:
	case <-bound.Done():
		require.FailNow(t, "the server did not take the connection")
	}

	cancel()

	select {
	case openErr := <-failed:
		require.ErrorIs(t, openErr, context.Canceled)
	case <-bound.Done():
		require.FailNow(t, "the open did not end with its context")
	}
}

// A password that the connection names and that reads as nothing is refused when the exporter is built, with the
// setting named, as the dial refuses it.
func TestBuilder_ValkeyExporter_EmptyPasswordIsRefused(t *testing.T) {
	t.Parallel()

	tests := []struct {
		env     map[string]string
		name    string
		wantErr string
	}{
		{name: "empty", env: map[string]string{envPass: ""}, wantErr: passwordSetting},
		{name: "white space", env: map[string]string{envPass: "  "}, wantErr: passwordSetting},
		{name: "unset", env: map[string]string{}, wantErr: passwordSetting},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			body := "exporters:\n  e: {kind: valkey, connection: store, eventType: usage}\n"
			cfg, opts := parseDoc(t, valkeyConnections+body, tt.env)

			_, err := events.Builder{Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
			require.ErrorIs(t, err, events.ErrUnresolvedSecret)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}
