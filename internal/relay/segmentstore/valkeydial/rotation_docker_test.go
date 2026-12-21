//go:build docker

package valkeydial_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/valkeydial"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	rotationWait = 30 * time.Second
	rotationTick = 100 * time.Millisecond
)

// A server that requires a password has it rotated while the relay holds a client: the server password changes, the
// secret file is rewritten and the connections are killed. The same client, never rebuilt, reads again with the new
// password, because it reads the file at each connection. The passwords are in no error.
func TestDialer_RotatedPasswordIsPickedUpOnReconnect(t *testing.T) {
	t.Parallel()

	request := testcontainers.ContainerRequest{
		Image:        segmenttest.ValkeyImage,
		Cmd:          []string{"valkey-server", "--requirepass", oldPassword()},
		ExposedPorts: []string{"6379/tcp"},
		WaitingFor:   wait.ForLog("Ready to accept connections"),
	}

	container, err := testcontainers.GenericContainer(t.Context(), testcontainers.GenericContainerRequest{
		ContainerRequest: request, Started: true,
	})
	testcontainers.CleanupContainer(t, container)
	require.NoError(t, err)

	address, err := container.PortEndpoint(t.Context(), "6379/tcp", "")
	require.NoError(t, err)

	file := filepath.Join(t.TempDir(), "valkey-password")
	require.NoError(t, os.WriteFile(file, []byte(oldPassword()+"\n"), 0o600))

	conn := valkeyConn(t, `addresses: ["`+address+`"], forceSingleClient: true, password: {fromFile: `+file+`}`)
	secrets := bootstrap.LoadOptions{
		ReadFile:           os.ReadFile,
		LookupEnv:          nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}

	client, err := valkeydial.Dialer(conn.Valkey, secrets, tracing.Providers{})()
	require.NoError(t, err)
	t.Cleanup(client.Close)

	require.NoError(t, client.Do(t.Context(), client.B().Set().Key("k").Value("v").Build()).Error())

	admin := func(password string) valkey.Client {
		conn, adminErr := valkey.NewClient(valkey.ClientOption{
			InitAddress: []string{address}, Password: password, ForceSingleClient: true, DisableCache: true,
		})
		require.NoError(t, adminErr)
		t.Cleanup(conn.Close)

		return conn
	}

	old := admin(oldPassword())
	require.NoError(t, old.Do(t.Context(), old.B().ConfigSet().ParameterValue().
		ParameterValue("requirepass", newPassword()).Build()).Error())
	require.NoError(t, os.WriteFile(file, []byte(newPassword()+"\n"), 0o600))

	fresh := admin(newPassword())
	require.NoError(t, fresh.Do(t.Context(), fresh.B().Arbitrary("CLIENT", "KILL", "TYPE", "normal").Build()).Error())

	ctx, cancel := context.WithTimeout(t.Context(), rotationWait)
	defer cancel()

	var failures []string

	read := func() bool {
		value, readErr := client.Do(ctx, client.B().Get().Key("k").Build()).ToString()
		if readErr != nil {
			failures = append(failures, readErr.Error())
		}

		return readErr == nil && value == "v"
	}

	require.Eventually(t, read, rotationWait, rotationTick, "the client did not log in again with the new password")

	// every failure on the way holds neither password
	for _, failure := range failures {
		assert.NotContains(t, failure, oldPassword())
		assert.NotContains(t, failure, newPassword())
	}
}

func oldPassword() string {
	return testsecret.Decode("cm90YXRpb24tb2xkLUE=")
}

func newPassword() string {
	return testsecret.Decode("cm90YXRpb24tbmV3LUI=")
}
