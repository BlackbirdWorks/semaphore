//go:build docker

package valkeyexporter_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

const (
	oldPassword = "rotation-old-A"
	newPassword = "rotation-new-B"
)

// TestExporter_Export_RotatedPassword: the password of the server changes while the file still holds the old one. The
// flush fails and nothing is dropped; when the file is updated the next flush delivers the counts once.
func TestExporter_Export_RotatedPassword(t *testing.T) {
	t.Parallel()

	container, err := testcontainers.GenericContainer(t.Context(), testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        segmenttest.ValkeyImage,
			Cmd:          []string{"valkey-server", "--requirepass", oldPassword},
			ExposedPorts: []string{"6379/tcp"},
			WaitingFor:   wait.ForLog("Ready to accept connections"),
		}, Started: true,
	})
	testcontainers.CleanupContainer(t, container)
	require.NoError(t, err)

	address, err := container.PortEndpoint(t.Context(), "6379/tcp", "")
	require.NoError(t, err)

	file := filepath.Join(t.TempDir(), "valkey-password")
	require.NoError(t, os.WriteFile(file, []byte(oldPassword+"\n"), 0o600))

	option := func(password func() (valkey.AuthCredentials, error)) valkey.ClientOption {
		return valkey.ClientOption{
			InitAddress: []string{address}, ForceSingleClient: true, DisableCache: true, DisableRetry: true,
			AuthCredentialsFn: func(valkey.AuthCredentialsContext) (valkey.AuthCredentials, error) { return password() },
		}
	}

	fromFile := func() (valkey.AuthCredentials, error) {
		data, readErr := os.ReadFile(file)

		return valkey.AuthCredentials{Password: strings.TrimSpace(string(data))}, readErr
	}

	exp := &valkeyexporter.Exporter{
		Dial: func() (valkey.Client, error) { return valkey.NewClient(option(fromFile)) }, KeyPrefix: "p",
		HourlyRetention: time.Hour, Now: now,
	}

	t.Cleanup(func() { _ = exp.Close() })

	used := now().Add(-time.Minute)
	require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usage("s", "a", 5, used)}))

	admin := func(password string) valkey.Client {
		client, adminErr := valkey.NewClient(valkey.ClientOption{
			InitAddress: []string{address}, Password: password, ForceSingleClient: true, DisableCache: true,
		})
		require.NoError(t, adminErr)
		t.Cleanup(client.Close)

		return client
	}

	old := admin(oldPassword)
	require.NoError(t, old.Do(t.Context(), old.B().ConfigSet().ParameterValue().
		ParameterValue("requirepass", newPassword).Build()).Error())

	fresh := admin(newPassword)
	require.NoError(t, fresh.Do(t.Context(), fresh.B().Arbitrary("CLIENT", "KILL", "TYPE", "normal").Build()).Error())

	events := []exporter.ExportableEvent{usage("s", "a", 3, used)}

	require.Error(t, exp.Export(t.Context(), events), "the file still holds the old password")
	assert.Zero(t, exp.Dropped(), "the counts stay with the event store")

	require.NoError(t, os.WriteFile(file, []byte(newPassword+"\n"), 0o600))
	require.NoError(t, exp.Export(t.Context(), events), "the new password is read at the new connection")

	counts, err := fresh.Do(t.Context(), fresh.B().Hgetall().Key(hourKey("p", "s", hourOf(used))).Build()).AsStrMap()
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"a": "8"}, counts, "5 before the rotation and 3 once after it")
	assert.Zero(t, exp.Dropped())
}
