package storebuild_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/configmapstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/gcsstore"
	"github.com/blackbirdworks/semaphore/internal/relay/storebuild"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	envEmulatorHost = "STORAGE_EMULATOR_HOST"
	envServiceHost  = "KUBERNETES_SERVICE_HOST"
	envServicePort  = "KUBERNETES_SERVICE_PORT"
)

func environmentOf(values map[string]string) func(string) string {
	return func(name string) string { return values[name] }
}

// The googleStorage store reads STORAGE_EMULATOR_HOST through the getenv that the relay gives it, not through the
// variables of the process: the injected value decides, whatever the process has. It sets variables of the process,
// so it cannot run in parallel.
func TestGCS_InjectedEnvironment(t *testing.T) {
	cfg, err := bootstrap.Parse([]byte(gcsDocHead+"    endpoint: http://127.0.0.1:1/\n"), nil, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	})
	require.NoError(t, err)

	conn := cfg.Connections["g"].Cloud.Google

	// the injected environment names an emulator and the process does not: refused
	_, err = storebuild.GCS(
		t.Context(), conn, bootstrap.LoadOptions{
			LookupEnv:          nil,
			ReadFile:           nil,
			AllowInlineSecrets: false,
			SkipRelayChecks:    false,
		}, tracing.Providers{},
		environmentOf(map[string]string{envEmulatorHost: "localhost:1"}),
	)
	require.ErrorIs(t, err, gcsstore.ErrCloudEmulatorEnv)

	// the process names an emulator and the injected environment does not: still refused, the library reads the
	// process and would send the requests to that host
	t.Setenv(envEmulatorHost, "localhost:1")

	_, err = storebuild.GCS(
		t.Context(), conn, bootstrap.LoadOptions{
			LookupEnv:          nil,
			ReadFile:           nil,
			AllowInlineSecrets: false,
			SkipRelayChecks:    false,
		}, tracing.Providers{}, environmentOf(nil),
	)
	require.ErrorIs(t, err, gcsstore.ErrCloudEmulatorEnv)

	// with no injection the process environment is read, as before
	_, err = storebuild.GCS(t.Context(), conn, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}, tracing.Providers{}, nil)
	require.ErrorIs(t, err, gcsstore.ErrCloudEmulatorEnv)
}

// The ConfigMap store finds the cluster by the service address of the getenv that the relay gives it. An address found
// builds the store, or ends in ErrServiceAccount where the pod has no service account files; none ends in
// ErrNotInCluster.
func TestConfigMap_InjectedEnvironment(t *testing.T) {
	cfg, err := bootstrap.Parse([]byte(cmDocHead), nil, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	})
	require.NoError(t, err)

	conn := cfg.Connections["cm"].Cloud.ConfigMap
	inCluster := map[string]string{envServiceHost: "10.0.0.1", envServicePort: "443"}

	// the injected environment has the address and the process does not
	assertFoundCluster(t, conn, environmentOf(inCluster))

	// the process has the address and the injected environment does not
	t.Setenv(envServiceHost, "10.0.0.1")
	t.Setenv(envServicePort, "443")

	_, err = storebuild.ConfigMap(conn, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}, tracing.Providers{}, environmentOf(nil))
	require.ErrorIs(t, err, configmapstore.ErrNotInCluster)

	// with no injection the process environment is read, as before
	assertFoundCluster(t, conn, nil)
}

// assertFoundCluster checks that the cluster was found through getenv: the store is built (a pod with service account
// files) or the build ends in ErrServiceAccount (none), and never in ErrNotInCluster.
func assertFoundCluster(t *testing.T, conn *bootstrap.KubernetesConfigMapConnection, getenv func(string) string) {
	t.Helper()

	store, err := storebuild.ConfigMap(conn, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}, tracing.Providers{}, getenv)
	if err == nil {
		require.NoError(t, store.Close(t.Context()))

		return
	}

	require.ErrorIs(t, err, configmapstore.ErrServiceAccount)
}
