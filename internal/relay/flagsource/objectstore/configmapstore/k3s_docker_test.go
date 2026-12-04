//go:build docker

package configmapstore_test

import (
	"context"
	"encoding/base64"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/configmapstore"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// k3sImage is the real API server of the rows: k3s runs in a privileged container.
const k3sImage = "docker.io/rancher/k3s:v1.36.6-k3s1"

// waitBound bounds a wait for a state that the real API server brings; it is a failure bound, never a pause.
const waitBound = 60 * time.Second

const k3sKubeFile = "/etc/rancher/k3s/k3s.yaml"

var authorityLine = regexp.MustCompile(`certificate-authority-data:\s*(\S+)`)

// cluster is a k3s container and the way to reach it.
type cluster struct {
	box        testcontainers.Container
	kubeconfig string
	server     string
	authority  []byte
}

// startCluster starts k3s and makes the namespace of the rows; it writes a kubeconfig that reaches the cluster from the
// test, as its admin.
func startCluster(t *testing.T) *cluster {
	t.Helper()

	request := testcontainers.ContainerRequest{
		Image:        k3sImage,
		ExposedPorts: []string{"6443/tcp"},
		Cmd: []string{
			// the API server and its store only: no kubelet, so no cgroup or container runtime of the host is needed
			"server", "--disable-agent", "--disable=traefik", "--disable=servicelb", "--disable=metrics-server",
			"--disable=coredns", "--disable-network-policy", "--disable-helm-controller",
		},
		Privileged: true,
		WaitingFor: wait.ForExec([]string{"kubectl", "get", "--raw=/readyz"}).
			WithExitCodeMatcher(func(code int) bool { return code == 0 }),
	}

	box, err := testcontainers.GenericContainer(t.Context(), testcontainers.GenericContainerRequest{
		ContainerRequest: request, Started: true,
	})
	testcontainers.CleanupContainer(t, box)
	require.NoError(t, err)

	host, err := box.Host(t.Context())
	require.NoError(t, err)

	port, err := box.MappedPort(t.Context(), "6443/tcp")
	require.NoError(t, err)

	reader, err := box.CopyFileFromContainer(t.Context(), k3sKubeFile)
	require.NoError(t, err)

	raw, err := io.ReadAll(reader)
	require.NoError(t, err)

	match := authorityLine.FindSubmatch(raw)
	require.NotNil(t, match, "the kubeconfig of k3s names its CA")

	authority, err := base64.StdEncoding.DecodeString(string(match[1]))
	require.NoError(t, err)

	server := "https://" + host + ":" + port.Port()
	text := strings.ReplaceAll(string(raw), "https://127.0.0.1:6443", server)
	path := filepath.Join(t.TempDir(), "kubeconfig")
	require.NoError(t, os.WriteFile(path, []byte(text), 0o600))

	kube := &cluster{box: box, kubeconfig: path, server: server, authority: authority}
	kube.kubectl(t, "create", "namespace", nsName)

	return kube
}

// kubectl runs a command of kubectl in the container, as the admin of the cluster, and returns what it printed.
func (kube *cluster) kubectl(t *testing.T, args ...string) string {
	t.Helper()

	code, out, err := kube.box.Exec(t.Context(), append([]string{"kubectl"}, args...), tcexec.Multiplexed())
	require.NoError(t, err)

	text, err := io.ReadAll(out)
	require.NoError(t, err)
	require.Zero(t, code, string(text))

	return string(text)
}

// configMap makes a ConfigMap of the namespace of the rows, with the key of the rows set to value.
func (kube *cluster) configMap(t *testing.T, name, value string) {
	t.Helper()

	kube.kubectl(t, "-n", nsName, "create", "configmap", name, "--from-literal="+keyFlags+"="+value)
}

// patch merges the data into the ConfigMap.
func (kube *cluster) patch(t *testing.T, name, data string) {
	t.Helper()

	kube.kubectl(t, "-n", nsName, "patch", "configmap", name, "--type=merge", "-p", `{"data":`+data+`}`)
}

// grant makes a service account that may do the verbs on the one ConfigMap, and returns a token file of it.
func (kube *cluster) grant(t *testing.T, name, configMap, verbs string) string {
	t.Helper()

	kube.kubectl(t, "-n", nsName, "create", "serviceaccount", name)
	kube.kubectl(t, "-n", nsName, "create", "role", name, "--verb="+verbs, "--resource=configmaps",
		"--resource-name="+configMap)
	kube.kubectl(t, "-n", nsName, "create", "rolebinding", name, "--role="+name, "--serviceaccount="+nsName+":"+name)

	token := strings.TrimSpace(kube.kubectl(t, "-n", nsName, "create", "token", name))

	return writeFile(t, t.TempDir(), "token", token)
}

// storeOf is a store of the ConfigMap on the cluster, with the token of a token file.
func (kube *cluster) storeOf(
	t *testing.T,
	configMap, tokenFile string,
	mod func(*configmapstore.Config),
) *configmapstore.Store {
	t.Helper()

	return storeOn(t, kube.server, func(cfg *configmapstore.Config) {
		cfg.ConfigMap, cfg.TokenFile, cfg.CABundlePEM = configMap, tokenFile, kube.authority

		if mod != nil {
			mod(cfg)
		}
	})
}

// watching runs the watch of the store; it returns the events and the logs, and stops with the test.
func watching(t *testing.T, store *configmapstore.Store) (chan struct{}, *slogutil.ObservedLogs) {
	t.Helper()

	events := make(chan struct{}, 64)
	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	ctx, stop := context.WithCancel(logctx.With(t.Context(), logger))
	done := make(chan struct{})

	go func() {
		defer close(done)

		store.Watch(ctx, func() {
			select {
			case events <- struct{}{}:
			default:
			}
		})
	}()

	t.Cleanup(func() {
		stop()
		<-done
	})

	return events, logs
}

func awaitEvent(t *testing.T, events <-chan struct{}) {
	t.Helper()

	select {
	case <-events:
	case <-t.Context().Done():
		require.FailNow(t, "the test ended before the event")
	}
}

// TestConfigMapStore_RealCluster runs the store against a real API server (k3s), one ConfigMap for each row: the
// kubeconfig access, a change told by the watch (the test waits for the event, never for a time), a deleted key and a
// deleted ConfigMap gone at once, and the RBAC of the docs: a role with get and watch (and no list) watches, one with
// get only is refused the watch with one warning and still reads.
func TestConfigMapStore_RealCluster(t *testing.T) {
	t.Parallel()

	kube := startCluster(t)

	t.Run("kubeconfig access and the watch", func(t *testing.T) {
		t.Parallel()

		const name = "by-kubeconfig"

		kube.configMap(t, name, "first\n")

		store, err := onKubeconfig(t, kube.kubeconfig, "", func(cfg *configmapstore.Config) { cfg.ConfigMap = name })
		require.NoError(t, err)

		events, _ := watching(t, store)
		awaitEvent(t, events) // the state at the start

		got, err := read(t.Context(), store, keyFlags, "")
		require.NoError(t, err)
		assert.Equal(t, "first\n", string(got.Bytes))

		kube.patch(t, name, `{"`+keyFlags+`":"second\n","other.yaml":"x\n"}`)
		awaitEvent(t, events)

		got, err = read(t.Context(), store, keyFlags, "")
		require.NoError(t, err)
		assert.Equal(t, "second\n", string(got.Bytes), "the change is read after its event")

		kube.kubectl(t, "-n", nsName, "patch", "configmap", name, "--type=json",
			"-p", `[{"op":"remove","path":"/data/`+keyFlags+`"}]`)
		awaitEvent(t, events)

		_, err = read(t.Context(), store, keyFlags, "")
		require.ErrorIs(t, err, objectstore.ErrNotFound, "a deleted key is gone at once")

		kube.kubectl(t, "-n", nsName, "delete", "configmap", name)
		awaitEvent(t, events)

		_, err = read(t.Context(), store, "other.yaml", "")
		require.ErrorIs(t, err, objectstore.ErrNotFound, "a deleted ConfigMap is gone at once")

		kube.configMap(t, name, "again\n")
		awaitEvent(t, events)

		got, err = read(t.Context(), store, keyFlags, "")
		require.NoError(t, err)
		assert.Equal(t, "again\n", string(got.Bytes))
		assert.Equal(t, configmapstore.WatchWatching, store.WatchStatus().State)
	})

	t.Run("get and watch, no list", func(t *testing.T) {
		t.Parallel()

		const name = "with-watch"

		kube.configMap(t, name, "first\n")

		store := kube.storeOf(t, name, kube.grant(t, "watcher", name, "get,watch"), nil)
		events, logs := watching(t, store)
		awaitEvent(t, events)

		kube.patch(t, name, `{"`+keyFlags+`":"watched\n"}`)
		awaitEvent(t, events)

		got, err := read(t.Context(), store, keyFlags, "")
		require.NoError(t, err)
		assert.Equal(t, "watched\n", string(got.Bytes))
		assert.Equal(t, configmapstore.WatchWatching, store.WatchStatus().State)
		assert.Empty(t, warnings(logs))
	})

	t.Run("get only: the watch is refused, the reads go on", func(t *testing.T) {
		t.Parallel()

		const name = "without-watch"

		kube.configMap(t, name, "kept\n")

		tokenFile := kube.grant(t, "reader", name, "get")
		store := kube.storeOf(t, name, tokenFile, func(cfg *configmapstore.Config) {
			cfg.Wait = func(ctx context.Context, _ time.Duration, _ <-chan struct{}) error {
				<-ctx.Done() // the retry of a refused watch is for the end of the test

				return context.Cause(ctx)
			}
		})

		_, logs := watching(t, store)

		got, err := read(t.Context(), store, keyFlags, "")
		require.NoError(t, err, "get is enough for the reads")
		assert.Equal(t, "kept\n", string(got.Bytes))

		require.Eventually(t, func() bool {
			return store.WatchStatus().State == configmapstore.WatchPollingOnly
		}, waitBound, time.Millisecond)

		assert.Equal(t, configmapstore.WatchReasonForbidden, store.WatchStatus().Reason)
		assert.Len(t, warnings(logs), 1)

		token, err := os.ReadFile(tokenFile)
		require.NoError(t, err)

		for _, line := range texts(logs) {
			assert.NotContains(t, line, string(token), "no token in the logs")
		}
	})
}
