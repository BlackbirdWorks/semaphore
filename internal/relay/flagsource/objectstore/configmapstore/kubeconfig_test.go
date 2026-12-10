package configmapstore_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/configmapstore"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/kubefake"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// clusterOf is the cluster entry of a kubeconfig for a test server; authority is its CA, base64, when it has TLS.
// The names and values of the kubeconfig files of the tests.
const (
	valueOne = "one\n"
	valueTwo = "two\n"
	kubeCtx  = "ctx"
)

func clusterOf(name, server, authority string) string {
	entry := fmt.Sprintf("- name: %s\n  cluster:\n    server: %s\n", name, server)
	if authority != "" {
		entry += "    certificate-authority-data: " + authority + "\n"
	}

	return entry
}

// encode is a PEM bundle as the certificate-authority-data of a kubeconfig.
func encode(pem string) string { return base64.StdEncoding.EncodeToString([]byte(pem)) }

// userOf is the user entry of a kubeconfig that sends a token.
func userOf(name, token string) string {
	return fmt.Sprintf("- name: %s\n  user:\n    token: %s\n", name, token)
}

// kubeconfigOf writes a kubeconfig of the given entries and returns its path; contexts are pairs of context name and
// the cluster and user it joins.
func kubeconfigOf(t *testing.T, current, clusters, users string, contexts ...[3]string) string {
	t.Helper()

	var text bytes.Buffer

	_, _ = text.WriteString(
		"apiVersion: v1\nkind: Config\ncurrent-context: " + current + "\nclusters:\n" + clusters + "users:\n" + users,
	)
	_, _ = text.WriteString("contexts:\n")

	for _, c := range contexts {
		fmt.Fprintf(&text, "- name: %s\n  context:\n    cluster: %s\n    user: %s\n", c[0], c[1], c[2])
	}

	return writeFile(t, t.TempDir(), "kubeconfig", text.String())
}

// onKubeconfig builds a store from a kubeconfig.
func onKubeconfig(
	t *testing.T,
	path, kubeContext string,
	mod func(*configmapstore.Config),
) (*configmapstore.Store, error) {
	t.Helper()

	cfg := &configmapstore.Config{Namespace: nsName, ConfigMap: cmName, Kubeconfig: path, KubeContext: kubeContext}
	if mod != nil {
		mod(cfg)
	}

	store, err := configmapstore.New(cfg)
	if err != nil {
		return nil, fmt.Errorf("new: %w", err)
	}

	t.Cleanup(func() { assert.NoError(t, store.Close(t.Context())) })

	return store, nil
}

func TestNewConfigMapStore_Kubeconfig_Contexts(t *testing.T) {
	t.Parallel()

	// the credentials of a kubeconfig are used for a TLS server only: client-go drops them for a plain http one
	one, srvOne, caOne := startTLS(t)
	one.Create(nsName, cmName, map[string]string{keyFlags: valueOne})

	two, srvTwo, caTwo := startTLS(t)
	two.Create(nsName, cmName, map[string]string{keyFlags: valueTwo})

	path := kubeconfigOf(t, "first",
		clusterOf("c1", srvOne.URL, encode(caOne))+clusterOf("c2", srvTwo.URL, encode(caTwo)),
		userOf("u1", "token-one")+userOf("u2", "token-two"),
		[3]string{"first", "c1", "u1"}, [3]string{"second", "c2", "u2"})

	tests := []struct {
		name        string
		kubeContext string
		want        string
		wantToken   string
	}{
		{name: "the current context", want: valueOne, wantToken: "Bearer " + testsecret.Decode("dG9rZW4tb25l")},
		{
			name:        "the named context",
			kubeContext: "second",
			want:        valueTwo,
			wantToken:   "Bearer " + testsecret.Decode("dG9rZW4tdHdv"),
		},
		{
			name:        "the named context that is the current one",
			kubeContext: "first",
			want:        valueOne,
			wantToken:   "Bearer " + testsecret.Decode("dG9rZW4tb25l"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, err := onKubeconfig(t, path, tt.kubeContext, nil)
			require.NoError(t, err)

			got, err := read(t.Context(), store, keyFlags, "")
			require.NoError(t, err)
			assert.Equal(t, tt.want, string(got.Bytes))

			servers := map[string]*kubefake.Server{valueOne: one, valueTwo: two}
			seen := servers[tt.want].Requests()
			require.NotEmpty(t, seen)
			assert.Equal(t, tt.wantToken, seen[len(seen)-1].Authorization)
		})
	}
}

func TestNewConfigMapStore_Kubeconfig_Errors(t *testing.T) {
	t.Parallel()

	secret := testsecret.Decode("c2VjcmV0LXRva2VuLW9mLXRoZS1rdWJlY29uZmln")

	_, srv := startAPI(t)
	good := kubeconfigOf(t, kubeCtx, clusterOf("c", srv.URL, ""), userOf("u", secret), [3]string{kubeCtx, "c", "u"})
	noCurrent := kubeconfigOf(t, "", clusterOf("c", srv.URL, ""), userOf("u", secret), [3]string{kubeCtx, "c", "u"})
	remote := kubeconfigOf(t, kubeCtx, clusterOf("c", "http://203.0.113.9:6443", ""), userOf("u", secret),
		[3]string{kubeCtx, "c", "u"})
	broken := writeFile(t, t.TempDir(), "kubeconfig", "clusters: [not, a, kubeconfig\nuser: "+secret+"\n")
	empty := writeFile(t, t.TempDir(), "kubeconfig", "")
	locked := writeFile(t, t.TempDir(), "kubeconfig", "apiVersion: v1\n")
	require.NoError(t, os.Chmod(locked, 0))

	tests := []struct {
		mod         func(*configmapstore.Config)
		wantErr     error
		name        string
		path        string
		kubeContext string
	}{
		{
			name:    "a missing file",
			path:    filepath.Join(t.TempDir(), "nothing"),
			wantErr: configmapstore.ErrKubeconfigMissing,
		},
		{name: "a file that cannot be read", path: locked, wantErr: configmapstore.ErrKubeconfigUnreadable},
		{name: "a file that is no kubeconfig", path: broken, wantErr: configmapstore.ErrKubeconfigInvalid},
		{name: "an empty file", path: empty, wantErr: configmapstore.ErrKubeconfigContext},
		{
			name: "a context that the file lacks", path: good, kubeContext: "other",
			wantErr: configmapstore.ErrKubeconfigContext,
		},
		{name: "no current context", path: noCurrent, wantErr: configmapstore.ErrKubeconfigContext},
		{name: "an http server that is not loopback", path: remote, wantErr: configmapstore.ErrKubeconfigInvalid},
		{
			name: "with an endpoint", path: good, wantErr: configmapstore.ErrKubeconfigMode,
			mod: func(c *configmapstore.Config) { c.Endpoint = "https://example.test" },
		},
		{
			name: "with a token file", path: good, wantErr: configmapstore.ErrKubeconfigMode,
			mod: func(c *configmapstore.Config) { c.TokenFile = testsecret.Decode("L3Rva2Vu") },
		},
		{
			name: "with a CA bundle", path: good, wantErr: configmapstore.ErrKubeconfigMode,
			mod: func(c *configmapstore.Config) { c.CABundlePEM = []byte("x") },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := onKubeconfig(t, tt.path, tt.kubeContext, tt.mod)
			require.ErrorIs(t, err, tt.wantErr)
			require.ErrorIs(t, err, objectstore.ErrInvalidConfig)

			assert.NotContains(t, err.Error(), secret, "no credential of the file in the error")
			assert.NotContains(t, err.Error(), srv.URL, "no address of the file in the error")
		})
	}
}

func TestNewConfigMapStore_KubeContextAlone(t *testing.T) {
	t.Parallel()

	_, err := configmapstore.New(&configmapstore.Config{Namespace: nsName, ConfigMap: cmName, KubeContext: "x"})
	require.ErrorIs(t, err, configmapstore.ErrKubeContextAlone)
}

// TestNewConfigMapStore_Kubeconfig_ExplicitOnly: the KUBECONFIG variable and the home directory are never read, and a
// missing explicit file is no reason to fall back to them or to the cluster of the pod. Not parallel: it sets the
// environment.
func TestNewConfigMapStore_Kubeconfig_ExplicitOnly(t *testing.T) {
	api, srv := startAPI(t)
	api.Create(nsName, cmName, map[string]string{keyFlags: "env\n"})

	decoy := kubeconfigOf(t, kubeCtx, clusterOf("c", srv.URL, ""), userOf("u", "decoy"), [3]string{kubeCtx, "c", "u"})

	home := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(home, ".kube"), 0o700))

	homeConfig, err := os.ReadFile(decoy)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(home, ".kube", "config"), homeConfig, 0o600))

	t.Setenv("KUBECONFIG", decoy)
	t.Setenv("HOME", home)
	t.Setenv("KUBERNETES_SERVICE_HOST", "127.0.0.1")
	t.Setenv("KUBERNETES_SERVICE_PORT", "6443")

	_, err = onKubeconfig(t, filepath.Join(t.TempDir(), "nothing"), "", nil)
	require.ErrorIs(t, err, configmapstore.ErrKubeconfigMissing, "no fallback to the variable, the home or the pod")
	assert.Empty(t, api.Requests())

	// the file that the operator names is the one used, whatever the variable says
	_, other := startAPI(t)
	named := kubeconfigOf(t, kubeCtx, clusterOf("c", other.URL, ""), userOf("u", "named"), [3]string{kubeCtx, "c", "u"})

	store, err := onKubeconfig(t, named, "", nil)
	require.NoError(t, err)

	_, err = read(t.Context(), store, keyFlags, "")
	require.ErrorIs(
		t,
		err,
		configmapstore.ErrConfigMapMissing,
		"the named cluster has no ConfigMap; the decoy was not asked",
	)
	assert.Empty(t, api.Requests())
}

func TestConfigMapStore_Kubeconfig_TLS(t *testing.T) {
	t.Parallel()

	api, srv, authority := startTLS(t)
	api.Create(nsName, cmName, map[string]string{keyFlags: "tls\n"})

	encoded := encode(authority)
	path := kubeconfigOf(t, kubeCtx, clusterOf("c", srv.URL, encoded), userOf("u", "t"), [3]string{kubeCtx, "c", "u"})
	withoutCA := kubeconfigOf(t, kubeCtx, clusterOf("c", srv.URL, ""), userOf("u", "t"), [3]string{kubeCtx, "c", "u"})

	store, err := onKubeconfig(t, path, "", nil)
	require.NoError(t, err)

	got, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err, "the CA of the cluster entry signs the server")
	assert.Equal(t, "tls\n", string(got.Bytes))

	bare, err := onKubeconfig(t, withoutCA, "", nil)
	require.NoError(t, err)

	_, err = read(t.Context(), bare, keyFlags, "")
	require.Error(t, err, "a server that no CA vouches for is refused")
}

// TestConfigMapStore_Kubeconfig_ExecPlugin: the exec plugin of a user entry runs and its token is sent.
func TestConfigMapStore_Kubeconfig_ExecPlugin(t *testing.T) {
	t.Parallel()

	api, srv, authority := startTLS(t)
	api.Create(nsName, cmName, map[string]string{keyFlags: "exec\n"})

	dir := t.TempDir()
	script := filepath.Join(dir, "credential.sh")
	require.NoError(t, os.WriteFile(script, []byte(`#!/bin/sh
echo '{"apiVersion":"client.authentication.k8s.io/v1","kind":"ExecCredential",`+
		`"status":{"token":"`+testsecret.Decode("ZnJvbS10aGUtcGx1Z2lu")+`"}}'
`), 0o700))

	text := "apiVersion: v1\nkind: Config\ncurrent-context: ctx\nclusters:\n" + clusterOf(
		"c",
		srv.URL,
		encode(authority),
	) +
		"users:\n- name: u\n  user:\n    exec:\n      apiVersion: client.authentication.k8s.io/v1\n" +
		"      command: " + script + "\n      interactiveMode: Never\n" +
		"contexts:\n- name: ctx\n  context:\n    cluster: c\n    user: u\n"
	path := writeFile(t, dir, "kubeconfig", text)

	store, err := onKubeconfig(t, path, "", nil)
	require.NoError(t, err)

	got, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)
	assert.Equal(t, "exec\n", string(got.Bytes))

	seen := api.Requests()
	require.NotEmpty(t, seen)
	assert.Equal(t, "Bearer "+testsecret.Decode("ZnJvbS10aGUtcGx1Z2lu"), seen[0].Authorization)
}

// TestConfigMapStore_Kubeconfig_Traced: with a kubeconfig the requests are traced as with the other ways, the watch is
// the work of a root background span, and the token of the file is in no attribute, no log line and no printed form.
func TestConfigMapStore_Kubeconfig_Traced(t *testing.T) {
	t.Parallel()

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	api, srv, authority := startTLS(t)
	api.Create(nsName, cmName, map[string]string{keyFlags: bodyFlags})

	path := kubeconfigOf(t, kubeCtx, clusterOf("c", srv.URL, encode(authority)), userOf("u", planted),
		[3]string{kubeCtx, "c", "u"})
	providers := tracing.New(provider, nil, nil)

	r := &rig{events: make(chan struct{}, 8)}
	logger, logs := slogutil.NewObserver(slog.LevelDebug)

	store, err := onKubeconfig(t, path, "", func(c *configmapstore.Config) { c.Tracing = providers })
	require.NoError(t, err)

	watchCtx, stop := context.WithCancel(logctx.With(t.Context(), logger))
	done := make(chan struct{})

	go func() {
		defer close(done)

		store.Watch(watchCtx, func() { r.events <- struct{}{} })
	}()

	<-api.WatchOpened()
	api.SetKey(nsName, cmName, keyFlags, []byte("flags: [changed]\n"))
	<-r.events // the stream tells the change, and the pass that it asks for reads

	ctx, parent := providers.Start(t.Context(), "test", "pass", trace.SpanKindInternal)
	_, err = read(ctx, store, keyFlags, "")

	parent.End()
	require.NoError(t, err)

	stop()
	<-done

	var gets, watches []sdktrace.ReadOnlySpan

	for _, span := range sink.Ended() {
		if span.SpanKind() != trace.SpanKindClient {
			continue
		}

		if strings.HasSuffix(attrOf(span, "url.full"), "/configmaps") {
			watches = append(watches, span)
		} else {
			gets = append(gets, span)
		}

		for _, attr := range span.Attributes() {
			assert.NotContains(t, attr.Value.String(), planted, string(attr.Key))
		}
	}

	require.Len(t, gets, 1)
	assert.Equal(t, parent.SpanContext().SpanID(), gets[0].Parent().SpanID(), "the read is a child of its pass")
	assert.NotContains(t, attrOf(gets[0], "url.full"), "?")

	require.Len(t, watches, 1, "the stream is one client span")
	assert.NotContains(
		t,
		attrOf(watches[0], "url.full"),
		"?",
		"no query in the attributes: no field selector, no version",
	)
	assert.Contains(t, attrOf(watches[0], "url.full"), "/api/v1/namespaces/"+nsName+"/configmaps")

	var root sdktrace.ReadOnlySpan

	for _, span := range sink.Ended() {
		if span.Name() == "flagsource kubernetes watch" {
			root = span
		}
	}

	require.NotNil(t, root, "the stream has a background span of its own")
	assert.False(t, root.Parent().IsValid(), "a root span: not a child of anything")
	assert.Equal(t, root.SpanContext().SpanID(), watches[0].Parent().SpanID())
	assert.Equal(t, "background", attrOf(root, tracing.AttrWork))

	for _, line := range texts(logs) {
		assert.NotContains(t, line, planted)
	}

	assert.NotContains(t, fmt.Sprintf("%v %+v %#v", store, store, store), planted)
}
