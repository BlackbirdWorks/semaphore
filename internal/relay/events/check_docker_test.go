//go:build docker

package events_test

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
	"github.com/blackbirdworks/semaphore/testhelpers/untrustedtls"
)

// the documented ACL line of the exporter user (docs/userguide/integrations/exporters/valkey.md).
const exporterACL = "~semaphore:usage:* -@all +multi +exec +discard +hincrby +expireat +zadd +zremrangebyscore " +
	"+persist +set +get"

// TestDocker_ValkeyExporter_StartupCheckAndStateLines: one real Valkey, users with different ACLs; the startup check
// line names what is wrong, and the state lines of the flush tell the first delivery, the failure once, the recovery.
func TestDocker_ValkeyExporter_StartupCheckAndStateLines(t *testing.T) {
	t.Parallel()

	server := segmenttest.StartServer(t, "valkey/valkey:9-alpine")
	admin, err := valkey.NewClient(server.ValkeyOption())
	require.NoError(t, err)

	t.Cleanup(admin.Close)

	password := testsecret.Decode("cGFzc3dvcmQtb2YtdGhlLXRlc3Q=")

	require.NoError(t, admin.Do(t.Context(), admin.B().Arbitrary("ACL", "SETUSER", userRelay, "on", ">"+password).
		Args(strings.Fields(exporterACL)...).Build()).Error())
	require.NoError(t, admin.Do(t.Context(), admin.B().Arbitrary("ACL", "SETUSER", "pingonly", "on", ">"+password,
		"~*", "-@all", "+ping").Build()).Error())

	tests := []struct {
		name      string
		addr      string
		user      string
		password  string
		wantClass connectcheck.Class
		// kind is valkey unless set; tls turns TLS on for the connection; untrusted serves a certificate the client does
		// not trust instead of the container
		kind      string
		tls       bool
		untrusted bool
	}{
		{name: "working", addr: server.Addrs[0], user: userRelay, password: password},
		{
			name: "wrong password", addr: server.Addrs[0], user: userRelay, password: password + "x",
			wantClass: connectcheck.ClassAuth,
		},
		{
			name: "acl without transactions", addr: server.Addrs[0], user: "pingonly", password: password,
			wantClass: connectcheck.ClassPermission,
		},
		{name: "redis exporter working", addr: server.Addrs[0], user: "pingonly", password: password, kind: kindRedis},
		{
			name: "redis exporter wrong password", addr: server.Addrs[0], user: userRelay, password: password + "x",
			kind: kindRedis, wantClass: connectcheck.ClassAuth,
		},
		{
			name:      "plaintext server answered by a tls client",
			addr:      server.Addrs[0],
			user:      userRelay,
			password:  password,
			tls:       true,
			wantClass: connectcheck.ClassTLS,
		},
		{
			name: "certificate the client does not trust", user: userRelay, password: password, tls: true,
			untrusted: true, wantClass: connectcheck.ClassTLS,
		},
		{
			name: "refused", addr: "127.0.0.1:1", user: userRelay, password: password,
			wantClass: connectcheck.ClassRefused,
		},
		{
			name: "dns", addr: "no-such-host.invalid:6379", user: userRelay, password: password,
			wantClass: connectcheck.ClassDNS,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			if tt.untrusted {
				tt.addr = untrustedtls.Serve(t)
			}

			kind := kindValkey
			if tt.kind != "" {
				kind = tt.kind
			}

			// a failed handshake ends the check at once, so a generous connect timeout (it sets the bound of the check)
			// costs nothing, and a runner that is busy with the heavy tests of this package cannot turn the TLS
			// failure into a timeout of the bound
			tlsText := ""
			if tt.tls {
				tlsText = ", tls: {enable: true}, timeouts: {connect: 1m}"
			}

			cfg, opts := parseDoc(t, fmt.Sprintf(`version: 2
connections:
  store: {type: %[5]s, addresses: ["%[1]s"], username: %[2]s, password: {fromEnv: VK_PASS}%[4]s%[6]s}
exporters:
  usage-out: {kind: %[5]s, connection: store, eventType: usage}
`, tt.addr, tt.user, "", tlsText, kind, singleClient(kind)), map[string]string{"VK_PASS": tt.password})

			runtime := events.NewRuntime(&events.RuntimeConfig{Builder: events.Builder{Secrets: opts}})
			_, reloadErr := runtime.Reload(t.Context(), events.SpecsFrom(cfg))
			require.NoError(t, reloadErr)

			t.Cleanup(func() {
				_, shutErr := runtime.Shutdown(context.WithoutCancel(t.Context()))
				assert.NoError(t, shutErr)
			})

			logger, logs := slogutil.NewObserver(slog.LevelInfo)
			ctx := logctx.With(t.Context(), logger)

			connectcheck.Run(ctx, runtime.CheckTargets(), nil)

			all := logs.All()
			require.Len(t, all, 2, "one line for the exporter and the summary")

			line := all[0]
			attrs := line.ContextMap()
			delete(attrs, "duration")
			assert.Positive(t, attrs["attempts"], "a store that is not routeable yet is tried again")
			delete(attrs, "attempts")

			want := map[string]any{
				"use": "exporter", "exporter": "usage-out", "exporterKind": kind, "checked": checkedOf(kind),
				"connection": "store", labelKind: kind, "endpoint": tt.addr,
			}

			if tt.wantClass == "" {
				assert.Equal(t, "connection check passed", line.Message)
				assert.Equal(t, slog.LevelInfo, line.Level)
			} else {
				assert.Equal(t, "connection check failed", line.Message)
				assert.Equal(t, slog.LevelWarn, line.Level)

				want["error"], want["cause"] = string(tt.wantClass), connectcheck.Cause(tt.wantClass)
			}

			assert.Equal(t, want, attrs)

			for _, entry := range all {
				assert.NotContains(t, fmt.Sprint(entry.Attrs), password, "no secret in a log line")
			}
		})
	}
}

// TestDocker_ValkeyExporter_StateLines: the first delivery is told once, a failure that goes on is told once, and the
// recovery once.
func TestDocker_ValkeyExporter_StateLines(t *testing.T) {
	t.Parallel()

	server := segmenttest.StartServer(t, "valkey/valkey:9-alpine")
	admin, err := valkey.NewClient(server.ValkeyOption())
	require.NoError(t, err)

	t.Cleanup(admin.Close)

	password := testsecret.Decode("cGFzc3dvcmQtb2YtdGhlLXRlc3Q=")
	acl := func(on string) {
		require.NoError(t, admin.Do(t.Context(), admin.B().Arbitrary("ACL", "SETUSER", userRelay, on, ">"+password).
			Args(strings.Fields(exporterACL)...).Build()).Error())
	}

	acl("on")

	cfg, opts := parseDoc(t, fmt.Sprintf(`version: 2
connections:
  store: {type: valkey, addresses: ["%s"], username: relay, password: {fromEnv: VK_PASS}, forceSingleClient: true}
exporters:
  usage-out: {kind: valkey, connection: store, eventType: usage, retry: {maxAttempts: 1}}
`, server.Addrs[0]), map[string]string{"VK_PASS": password})

	used := time.Date(2099, time.December, 1, 12, 0, 0, 0, time.UTC)
	defs, err := events.Builder{Secrets: opts, Now: func() time.Time { return used }}.Exporters(
		t.Context(), events.SpecsFrom(cfg))
	require.NoError(t, err)
	require.Len(t, defs, 1)

	if defs[0].Closer != nil {
		t.Cleanup(func() { assert.NoError(t, defs[0].Closer.Close()) })
	}

	logger, logs := slogutil.NewObserver(slog.LevelInfo)
	ctx := logctx.With(t.Context(), logger)
	batch := []exporter.ExportableEvent{exporter.NewUsageEvent(&exporter.UsageEventParams{
		FlagSet:     "s",
		Key:         usageTheFlag,
		Count:       3,
		LastUsed:    used,
		WindowStart: used,
		WindowEnd:   used,
	})}

	require.NoError(t, defs[0].Config.Exporter.Export(ctx, batch))
	require.NoError(t, defs[0].Config.Exporter.Export(ctx, batch))
	assert.Equal(t, 1, logs.FilterMessage("the exporter delivered its first batch").Len(), "told once")

	require.NoError(t, admin.Do(t.Context(), admin.B().Arbitrary("ACL", "SETUSER", userRelay, "resetpass", ">"+password,
		"-@all", "+ping").Build()).Error())
	require.NoError(t, admin.Do(t.Context(), admin.B().Arbitrary("CLIENT", "KILL", "USER", userRelay).Build()).Error())

	for range 1000 {
		require.Error(t, defs[0].Config.Exporter.Export(ctx, batch))
	}

	failing := logs.FilterMessageSnippet("kept for the next flush")
	assert.Equal(t, 1, failing.Len(), "1,000 failing flushes are told once")

	require.NoError(t, admin.Do(t.Context(), admin.B().Arbitrary("ACL", "SETUSER", userRelay, "on", "reset", "on",
		">"+password).Args(strings.Fields(exporterACL)...).Build()).Error())
	require.NoError(t, defs[0].Config.Exporter.Export(ctx, batch))
	assert.Equal(t, 1, logs.FilterMessageSnippet("exports again").Len(), "the recovery is told once")

	again := logs.FilterMessageSnippet("exports again").All()[0].ContextMap()
	assert.Equal(t, int64(1000), again["failedFlushes"])
}

func singleClient(kind string) string {
	if kind == kindValkey {
		return ", forceSingleClient: true"
	}

	return ""
}

func checkedOf(kind string) string {
	if kind == kindRedis {
		return "connect"
	}

	return "connect,transactions"
}
