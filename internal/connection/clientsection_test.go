package connection_test

import (
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/pkgs/optyaml"
)

// clientS3 is a valid S3 spec on the AWS endpoint of the region, with the client section given.
func clientS3(client map[string]any) *connection.S3Spec {
	spec := testS3()
	spec.Endpoint, spec.PathStyle, spec.Client = "", false, client

	return spec
}

// getFirst reads one object through the S3 client of a spec and returns the request that the transport saw first.
func getFirst(t *testing.T, spec *connection.S3Spec) *http.Request {
	t.Helper()

	script := newScripted(step{status: http.StatusOK, body: valueHello})
	factory := connection.New(connection.WithRoundTripper(script))
	require.NoError(t, factory.Set("c", spec))

	client, err := factory.S3(t.Context(), "c")
	require.NoError(t, err)

	out, err := client.GetObject(t.Context(), &s3.GetObjectInput{Bucket: aws.String("bucket"), Key: aws.String("k")})
	require.NoError(t, err)

	body, err := io.ReadAll(out.Body)
	require.NoError(t, err)
	require.NoError(t, out.Body.Close())
	assert.Equal(t, valueHello, string(body))

	require.Equal(t, 1, script.count())

	return script.requests[0]
}

// The settings of the client section reach the AWS client: the endpoint variants and the S3 addressing choose the host.
func TestFactory_ClientSectionReachesTheClient(t *testing.T) {
	t.Parallel()

	tests := []struct {
		client   map[string]any
		name     string
		wantHost string
	}{
		{name: "none", wantHost: "bucket.s3.us-east-1.amazonaws.com"},
		{
			name: "dual stack", client: map[string]any{"useDualStackEndpoint": true},
			wantHost: "bucket.s3.dualstack.us-east-1.amazonaws.com",
		},
		{name: "fips", client: map[string]any{"UseFIPSEndpoint": true}, wantHost: "bucket.s3-fips.us-east-1.amazonaws.com"},
		{
			name: "accelerate", client: map[string]any{"useAccelerate": true},
			wantHost: "bucket.s3-accelerate.amazonaws.com",
		},
		{
			name:     "serving settings",
			client:   map[string]any{"retryMode": "adaptive", "disableRequestCompression": true, "requestMinCompressSizeBytes": 1},
			wantHost: "bucket.s3.us-east-1.amazonaws.com",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.wantHost, getFirst(t, clientS3(tt.client)).URL.Host)
		})
	}
}

// A client section that the policy refuses stops the spec when it is accepted, with the path of the key and no value.
func TestFactory_Set_ClientSectionRefused(t *testing.T) {
	t.Parallel()

	tests := []struct {
		spec    connection.Spec
		name    string
		wantErr string
	}{
		{name: "typed retry", spec: clientS3(map[string]any{"retryMaxAttempts": 9}), wantErr: "client.retryMaxAttempts: invalid client setting: refused: use retry.maxAttempts"},
		{name: "typed path style", spec: clientS3(map[string]any{"usePathStyle": true}), wantErr: "refused: use pathStyle"},
		{name: "endpoint", spec: clientS3(map[string]any{"baseEndpoint": "http://x"}), wantErr: "client.baseEndpoint: invalid client setting: unknown key"},
		{name: "credentials", spec: clientS3(map[string]any{"credentials": "x"}), wantErr: "unknown key"},
		{name: "region", spec: clientS3(map[string]any{"region": "x"}), wantErr: "unknown key"},
		{name: "retry mode", spec: clientS3(map[string]any{"retryMode": "bogus"}), wantErr: "client.retryMode: invalid client setting: expected standard or adaptive"},
		{name: "compress range", spec: clientS3(map[string]any{"requestMinCompressSizeBytes": 99999999}), wantErr: "expected an integer from 0 to 10485760"},
		{name: "wrong type", spec: clientS3(map[string]any{"useFIPSEndpoint": "yes"}), wantErr: "client.useFIPSEndpoint: invalid client setting: expected a boolean"},
		{name: "http not a mapping", spec: clientS3(map[string]any{"http": 3}), wantErr: "client.http: invalid client setting: expected a mapping"},
		{name: "http twice", spec: clientS3(map[string]any{"http": map[string]any{}, "HTTP": map[string]any{}}), wantErr: "names the same field"},
		{name: "http proxy", spec: clientS3(map[string]any{"http": map[string]any{"proxy": "x"}}), wantErr: "client.http.proxy: invalid client setting: refused"},
		{name: "http tls", spec: clientS3(map[string]any{"http": map[string]any{"tlsClientConfig": map[string]any{}}}), wantErr: "refused: use caBundleFile"},
		{name: "http header timeout", spec: clientS3(map[string]any{"http": map[string]any{"responseHeaderTimeout": "1s"}}), wantErr: "refused: use timeouts.request"},
		{name: "http range", spec: clientS3(map[string]any{"http": map[string]any{"tlsHandshakeTimeout": "10m"}}), wantErr: "expected a duration from 0s to 1m0s"},
		{
			name:    "s3 key on another kind",
			spec:    &connection.AWSSpec{Common: clientS3(map[string]any{"useAccelerate": true}).Common, Type: connection.KindSQS},
			wantErr: "client.useAccelerate: invalid client setting: refused: only an s3 connection has it",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := connection.New().Set("c", tt.spec)

			require.ErrorIs(t, err, optyaml.ErrSetting)
			require.ErrorContains(t, err, tt.wantErr)
			assert.NotContains(t, err.Error(), "http://x")
		})
	}
}

// A different client section is a different identity: a reload rebuilds the client.
func TestS3Spec_Identity_ClientSection(t *testing.T) {
	t.Parallel()

	base := clientS3(nil).Identity()

	assert.NotEqual(t, base, clientS3(map[string]any{"useAccelerate": true}).Identity())
	assert.NotEqual(t, clientS3(map[string]any{"useAccelerate": true}).Identity(), clientS3(map[string]any{"useAccelerate": false}).Identity())
	assert.Equal(t, clientS3(map[string]any{"a": 1, "b": 2}).Identity(), clientS3(map[string]any{"b": 2, "a": 1}).Identity())
	assert.Equal(t, base, clientS3(nil).Identity())
}

// With a section in force the guards of the client stay: the transport is the factory's own, a redirect is not
// followed, and the request is counted by the observer.
func TestFactory_ClientSectionKeepsTheGuards(t *testing.T) {
	t.Parallel()

	var elsewhere, served atomic.Int64

	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { elsewhere.Add(1) }))
	t.Cleanup(other.Close)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		served.Add(1)
		http.Redirect(w, r, other.URL+"/x", http.StatusFound)
	}))
	t.Cleanup(srv.Close)

	spec := testS3()
	spec.Endpoint = srv.URL
	spec.Client = map[string]any{"http": map[string]any{
		"maxIdleConns": 1, "maxIdleConnsPerHost": 1, "maxConnsPerHost": 1, "idleConnTimeout": "1s",
		"tlsHandshakeTimeout": "1s", "expectContinueTimeout": "1s", "disableKeepAlives": true,
		"forceAttemptHTTP2": true, "readBufferSize": 4096, "writeBufferSize": 4096,
	}}

	obs := &recorder{}
	factory := connection.New(connection.WithObserver(obs))
	require.NoError(t, factory.Set("c", spec))

	client, err := factory.S3(t.Context(), "c")
	require.NoError(t, err)

	_, err = client.GetObject(t.Context(), &s3.GetObjectInput{Bucket: aws.String("bucket"), Key: aws.String("k")})
	require.Error(t, err)

	assert.Positive(t, served.Load())
	assert.Zero(t, elsewhere.Load(), "the redirect was not followed")
	assert.NotEmpty(t, obs.all(), "the request was observed")
}

// A key of the http section reaches the transport that the factory builds: with the keep-alives off every request opens
// a connection.
func TestFactory_ClientSectionHTTPReachesTheTransport(t *testing.T) {
	t.Parallel()

	tests := []struct {
		client    map[string]any
		name      string
		wantConns int64
	}{
		{name: "default", wantConns: 1},
		{name: "keep alives off", client: map[string]any{"http": map[string]any{"disableKeepAlives": true}}, wantConns: 3},
		{name: "pool", client: map[string]any{"http": map[string]any{"maxIdleConns": 4, "idleConnTimeout": "1m"}}, wantConns: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var conns atomic.Int64

			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(valueHello))
			}))
			srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
				if state == http.StateNew {
					conns.Add(1)
				}
			}
			srv.Start()
			t.Cleanup(srv.Close)

			spec := testS3()
			spec.Endpoint, spec.Client = srv.URL, tt.client
			factory := connection.New()
			require.NoError(t, factory.Set("c", spec))

			client, err := factory.S3(t.Context(), "c")
			require.NoError(t, err)

			for range 3 {
				out, getErr := client.GetObject(t.Context(), &s3.GetObjectInput{Bucket: aws.String("bucket"), Key: aws.String("k")})
				require.NoError(t, getErr)
				_, _ = io.Copy(io.Discard, out.Body)
				require.NoError(t, out.Body.Close())
			}

			assert.Equal(t, tt.wantConns, conns.Load())
		})
	}
}

func TestClientPolicy_SettableKeys(t *testing.T) {
	t.Parallel()

	typ := reflect.TypeFor[connection.ClientSettings]()

	assert.Equal(t, []string{
		"DisableMultiRegionAccessPoints", "DisableRequestCompression", "RequestMinCompressSizeBytes", "RetryMode",
		"UseARNRegion", "UseAccelerate", "UseDualStackEndpoint", "UseFIPSEndpoint",
	}, slices.Sorted(slices.Values(optyaml.Settable(typ, connection.ClientPolicy(connection.KindS3)))))
	assert.Equal(t, []string{
		"DisableRequestCompression", "RequestMinCompressSizeBytes", "RetryMode", "UseDualStackEndpoint", "UseFIPSEndpoint",
	}, slices.Sorted(slices.Values(optyaml.Settable(typ, connection.ClientPolicy(connection.KindSQS)))))
}

// A new field of the settings with a credential-like name fails here until it is classified.
func TestClientPolicy_ClassifiesEveryCredentialField(t *testing.T) {
	t.Parallel()

	for _, kind := range []string{connection.KindS3, connection.KindKinesis} {
		unclassified, stale := optyaml.Unclassified(reflect.TypeFor[connection.ClientSettings](), connection.ClientPolicy(kind))

		assert.Empty(t, unclassified, kind)
		assert.Empty(t, stale, kind)
	}
}

// No number that the section accepts breaks the client: every numeric key is bounded, and a client serves with the
// smallest and the largest value of every range.
func TestClientPolicy_BoundsAreSafe(t *testing.T) {
	t.Parallel()

	policy := connection.ClientPolicy(connection.KindS3)

	unbounded, stale := optyaml.Unbounded(reflect.TypeFor[connection.ClientSettings](), policy)
	assert.Empty(t, unbounded, "give these numeric fields a range in ClientPolicy")
	assert.Empty(t, stale)

	for _, path := range slices.Sorted(maps.Keys(policy.Bounds)) {
		for name, value := range map[string]int64{"minimum": policy.Bounds[path].Min, "maximum": policy.Bounds[path].Max} {
			t.Run(path+" "+name, func(t *testing.T) {
				t.Parallel()

				req := getFirst(t, clientS3(map[string]any{path: value}))
				assert.Equal(t, "bucket.s3.us-east-1.amazonaws.com", req.URL.Host)
			})
		}
	}
}
