package events_test

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
)

// silentServer is a server that takes connections and never answers, and counts them.
type silentServer struct {
	accepted chan struct{}
	addr     string
	count    atomic.Int64
}

func startSilentServer(t *testing.T) *silentServer {
	t.Helper()

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })

	srv := &silentServer{addr: listener.Addr().String(), accepted: make(chan struct{}, 16)}

	go func() {
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}

			srv.count.Add(1)

			srv.accepted <- struct{}{}

			go func() {
				defer conn.Close()

				<-t.Context().Done()
			}()
		}
	}()

	return srv
}

// openUsage opens the usage reader of the exporter and cancels the open once the server named got the connection.
func openUsage(t *testing.T, defs []events.ExporterDef, reached *silentServer) {
	t.Helper()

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
	case <-reached.accepted:
	case <-bound.Done():
		require.FailNow(t, "the reader did not connect to the server that it should")
	}

	cancel()

	select {
	case openErr := <-failed:
		require.ErrorIs(t, openErr, context.Canceled)
	case <-bound.Done():
		require.FailNow(t, "the open did not end with its context")
	}
}

// The usage reader dials the readConnection when the exporter names one, and the connection of the exporter when it
// does not or names it itself: the reader never goes to a server that the setting does not name.
func TestBuilder_ValkeyExporter_ReadConnection(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		readConnection string
		wantRead       bool
	}{
		{name: "unset: the connection of the exporter", readConnection: "", wantRead: false},
		{name: "the connection of the exporter itself", readConnection: "primary", wantRead: false},
		{name: "another connection", readConnection: "local", wantRead: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			primary, local := startSilentServer(t), startSilentServer(t)

			body := "version: 2\nconnections:\n  primary: {type: valkey, addresses: [\"" + primary.addr + "\"]}\n" +
				"  local: {type: valkey, addresses: [\"" + local.addr + "\"]}\n" +
				"exporters:\n  e: {kind: valkey, connection: primary, eventType: usage"

			if tt.readConnection != "" {
				body += ", readConnection: " + tt.readConnection
			}

			cfg, opts := parseDoc(t, body+"}\n", nil)

			defs, err := events.Builder{Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
			require.NoError(t, err)

			reached, other := primary, local
			if tt.wantRead {
				reached, other = local, primary
			}

			openUsage(t, defs, reached)

			assert.Equal(t, int64(1), reached.count.Load(), "the reader dialled the server it should")
			assert.Zero(t, other.count.Load(), "and no other one")
		})
	}
}

func TestBuilder_ValkeyExporter_ReadConnectionErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		read    string
	}{
		{name: "the readConnection names no connection", read: kindNope, wantErr: events.ErrUnknownConnection},
		{name: "the readConnection is of another type", read: "cache", wantErr: events.ErrWrongConnectionKind},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, _ := parseDoc(t, valkeyConnections+"exporters:\n  e: {kind: log}\n", map[string]string{envPass: "x"})

			specs := events.Specs{Connections: cfg.Connections, Exporters: map[string]bootstrap.Exporter{"e": {
				Kind:           bootstrap.ExporterValkey,
				Connection:     connStore,
				EventType:      events.EventTypeUsage,
				ReadConnection: tt.read,
			}}}

			_, err := events.Builder{Secrets: bootstrap.LoadOptions{
				LookupEnv: func(string) (string, bool) { return "x", true },
			}}.Exporters(t.Context(), specs)
			require.ErrorIs(t, err, tt.wantErr)
		})
	}
}

// The same for a redis usage exporter: the reader pings the readConnection, not the connection of the exporter.
func TestBuilder_RedisExporter_ReadConnection(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		readConnection string
		wantRead       bool
	}{
		{name: "unset: the connection of the exporter", readConnection: "", wantRead: false},
		{name: "another connection", readConnection: "local", wantRead: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			primary, local := startSilentServer(t), startSilentServer(t)

			body := "version: 2\nconnections:\n  primary: {type: redis, addresses: [\"" + primary.addr + "\"]}\n" +
				"  local: {type: redis, addresses: [\"" + local.addr + "\"]}\n" +
				"exporters:\n  e: {kind: redis, connection: primary, eventType: usage"

			if tt.readConnection != "" {
				body += ", readConnection: " + tt.readConnection
			}

			cfg, opts := parseDoc(t, body+"}\n", nil)

			defs, err := events.Builder{Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
			require.NoError(t, err)

			reached, other := primary, local
			if tt.wantRead {
				reached, other = local, primary
			}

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
			case <-reached.accepted:
			case <-bound.Done():
				require.FailNow(t, "the reader did not connect to the server that it should")
			}

			cancel()

			require.ErrorIs(t, <-failed, context.Canceled)

			assert.Zero(t, other.count.Load(), "no other server was dialled")
		})
	}
}

func TestBuilder_ReadConnection_SettingErrors(t *testing.T) {
	t.Parallel()

	const doc = "version: 2\nconnections:\n  a: {type: redis, addresses: [\"127.0.0.1:1\"]}\n" +
		"  retrying: {type: redis, addresses: [\"127.0.0.1:2\"], maxRetries: 3}\n" +
		"  rpass: {type: redis, addresses: [\"127.0.0.1:5\"], password: {fromEnv: RC_PASS}}\n" +
		"  v: {type: valkey, addresses: [\"127.0.0.1:3\"]}\n" +
		"  vpass: {type: valkey, addresses: [\"127.0.0.1:4\"], password: {fromEnv: RC_PASS}}\n" +
		"exporters:\n  e: {kind: log}\n"

	tests := []struct {
		wantErr error
		name    string
		kind    string
		conn    string
		read    string
	}{
		{
			name: "a redis readConnection that is unknown", kind: bootstrap.ExporterRedis, conn: "a", read: kindNope,
			wantErr: events.ErrUnknownConnection,
		},
		{
			name: "a redis readConnection of another type", kind: bootstrap.ExporterRedis, conn: "a", read: "v",
			wantErr: events.ErrWrongConnectionKind,
		},
		{
			name: "a redis readConnection that retries", kind: bootstrap.ExporterRedis, conn: "a", read: "retrying",
			wantErr: events.ErrInvalidSettings,
		},
		{
			name: "a redis readConnection whose password reads as nothing", kind: bootstrap.ExporterRedis,
			conn: "a", read: "rpass", wantErr: events.ErrUnresolvedSecret,
		},
		{
			name: "a valkey readConnection whose password reads as nothing", kind: bootstrap.ExporterValkey,
			conn: "v", read: "vpass", wantErr: events.ErrUnresolvedSecret,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, _ := parseDoc(t, doc, map[string]string{"RC_PASS": "x"})

			specs := events.Specs{Connections: cfg.Connections, Exporters: map[string]bootstrap.Exporter{"e": {
				Kind: tt.kind, Connection: tt.conn, EventType: events.EventTypeUsage, ReadConnection: tt.read,
			}}}

			_, err := events.Builder{Secrets: bootstrap.LoadOptions{
				LookupEnv: func(string) (string, bool) { return "", false },
			}}.Exporters(t.Context(), specs)
			require.ErrorIs(t, err, tt.wantErr)
		})
	}
}

// A definition shows its name, its kind and a short identity, however it is printed, and never the connections.
func TestExporterDef_GoString(t *testing.T) {
	t.Parallel()

	cfg, opts := parseDoc(t, valkeyConnections+
		"exporters:\n  e: {kind: valkey, connection: store, readConnection: other, eventType: usage}\n",
		map[string]string{envPass: "x"})

	defs, err := events.Builder{Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
	require.NoError(t, err)
	require.Len(t, defs, 1)

	text := defs[0].GoString()

	assert.Equal(t, defs[0].String(), text)
	assert.Contains(t, text, "name=e kind=valkey identity=")
	assert.NotContains(t, text, "127.0.0.1")
}
