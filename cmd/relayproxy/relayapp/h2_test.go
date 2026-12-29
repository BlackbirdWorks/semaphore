package relayapp_test

import (
	"bufio"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json/v2"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
	"github.com/blackbirdworks/semaphore/testhelpers/tlstest"
)

const sourceSelfSigned = "selfSigned"

const h2Listener = "server:\n  listeners:\n    - {name: api, address: \"127.0.0.1:1031\", protocols: [http1, h2]"

const (
	ofrepBulkPath = "/ofrep/v1/evaluate/flags"
	v1EvalPath    = "/v1/feature/" + flagKey + "/eval"
)

// tlsClient is a client that trusts the given certificate only, and speaks HTTP/2 when h2 is set.
func tlsClient(trusted *x509.Certificate, withH2 bool) *http.Client {
	pool := x509.NewCertPool()
	pool.AddCert(trusted)

	var protocols http.Protocols

	protocols.SetHTTP1(true)
	protocols.SetHTTP2(withH2)

	return &http.Client{Transport: &http.Transport{
		TLSClientConfig: &tls.Config{
			RootCAs: pool, ServerName: "localhost", Time: clocktest.Instant, MinVersion: tls.VersionTLS12,
		},
		Protocols: &protocols,
	}}
}

func (r *relayRig) tlsURL() string {
	return "https://localhost:" + r.url[strings.LastIndex(r.url, ":")+1:]
}

// presented is the certificate that the listener presents, read from the failure of a client that trusts nothing.
func (r *relayRig) presented(t *testing.T) *x509.Certificate {
	t.Helper()

	client := &http.Client{Transport: &http.Transport{
		TLSClientConfig: &tls.Config{Time: clocktest.Instant, MinVersion: tls.VersionTLS12},
	}}
	defer client.CloseIdleConnections()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, r.tlsURL()+readyPath, http.NoBody)
	require.NoError(t, err)

	resp, err := client.Do(req)
	if err == nil {
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = resp.Body.Close()
	}

	var verifyErr *tls.CertificateVerificationError
	require.ErrorAs(t, err, &verifyErr)
	require.NotEmpty(t, verifyErr.UnverifiedCertificates)

	return verifyErr.UnverifiedCertificates[0]
}

// h2 works end to end with no certificate files: a relay with the protocols http1 and h2 and no tls block serves a
// generated certificate; the certificate pair of the environment and of files work the same; the default listener
// stays cleartext HTTP/1.1.
func TestRunServesH2WithoutCertificateFiles(t *testing.T) {
	t.Parallel()

	pair := tlstest.NewPair(t, 91)
	files := t.TempDir()
	certFile, keyFile := pair.WriteFiles(t, files)
	env := map[string]string{"CERT_PEM": string(pair.CertPEM), "KEY_PEM": string(pair.KeyPEM)}
	envB64 := map[string]string{
		"CERT_B64": base64.StdEncoding.EncodeToString(pair.CertPEM),
		"KEY_B64":  base64.StdEncoding.EncodeToString(pair.KeyPEM),
	}

	tests := []struct {
		env        map[string]string
		name       string
		extra      string
		wantSource string
		wantTLS    bool
	}{
		{
			name: "no tls block: self-signed", extra: h2Listener + "}\n",
			wantTLS: true, wantSource: sourceSelfSigned,
		},
		{
			name: "tls block without a pair: self-signed", extra: h2Listener + ", tls: {minVersion: \"1.3\"}}\n",
			wantTLS: true, wantSource: sourceSelfSigned,
		},
		{
			name: "cert and key from the environment", env: env,
			extra:   h2Listener + ", tls: {cert: {fromEnv: CERT_PEM}, key: {fromEnv: KEY_PEM}}}\n",
			wantTLS: true, wantSource: "env",
		},
		{
			name: "cert and key from the environment, base64", env: envB64,
			extra:   h2Listener + ", tls: {cert: {fromEnvB64: CERT_B64}, key: {fromEnvB64: KEY_B64}}}\n",
			wantTLS: true, wantSource: "env",
		},
		{
			name:    "certificate files",
			extra:   h2Listener + ", tls: {certFile: " + certFile + ", keyFile: " + keyFile + "}}\n",
			wantTLS: true, wantSource: "files",
		},
		{name: "default listener is cleartext HTTP/1.1", extra: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			extra := "auth:\n  adminKeys: [" + adminKey + "]\n" + tt.extra
			rig := startRelay(t, &rigOptions{inProcess: true,
				extra: extra,
				lookupEnv: func(name string) (string, bool) {
					v, ok := tt.env[name]

					return v, ok
				},
			})
			rig.awaitGeneration(1)

			if !tt.wantTLS {
				plain, err := http.NewRequestWithContext(
					t.Context(),
					http.MethodGet,
					rig.url+"/v1/flag/change",
					http.NoBody,
				)
				require.NoError(t, err)

				resp, err := testclient.New(t).Do(plain)
				require.NoError(t, err)

				//nolint:errcheck // best-effort cleanup in defer
				defer func() { _ = resp.Body.Close() }()

				assert.Nil(t, resp.TLS)
				assert.Equal(t, 1, resp.ProtoMajor)
				// the flag set has keys: a request without one is refused, by the API listener
				assert.Equal(t, http.StatusUnauthorized, resp.StatusCode)

				return
			}

			served := rig.presented(t)
			sum := sha256.Sum256(served.Raw)

			// HTTP/2 over TLS, a verified OFREP evaluation
			client2 := tlsClient(served, true)
			defer client2.CloseIdleConnections()

			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, rig.tlsURL()+evalPath,
				strings.NewReader(`{"context":{"targetingKey":"u"}}`))
			require.NoError(t, err)

			req.Header.Set("X-Api-Key", tenantKey)
			req.Header.Set("Content-Type", "application/json")

			resp, err := client2.Do(req)
			require.NoError(t, err)

			//nolint:errcheck // best-effort cleanup in defer
			defer func() { _ = resp.Body.Close() }()

			var out struct {
				Value any `json:"value"`
			}

			require.NoError(t, json.UnmarshalRead(resp.Body, &out, jsonkit.Lenient()))
			assert.Equal(t, 2, resp.ProtoMajor)
			assert.Equal(t, http.StatusOK, resp.StatusCode)
			assert.InDelta(t, 1, out.Value, 0)

			// an HTTP/1.1 client works on the same listener
			client1 := tlsClient(served, false)
			defer client1.CloseIdleConnections()

			req1, err := http.NewRequestWithContext(t.Context(), http.MethodGet, rig.opsURL+"/info", http.NoBody)
			require.NoError(t, err)

			resp1, err := client1.Do(req1)
			require.NoError(t, err)

			//nolint:errcheck // best-effort cleanup in defer
			defer func() { _ = resp1.Body.Close() }()

			raw, err := io.ReadAll(resp1.Body)
			require.NoError(t, err)

			var info model.InfoResponse
			require.NoError(t, json.Unmarshal(raw, &info, jsonkit.Lenient()))
			assert.Equal(t, 1, resp1.ProtoMajor)

			// /info names the source and the fingerprint of what the listener serves
			require.Len(t, info.Listeners, 1)
			assert.Equal(t, tt.wantSource, info.Listeners[0].Source)
			assert.Equal(t, hex.EncodeToString(sum[:]), info.Listeners[0].Fingerprint)
			assert.NotContains(t, string(raw), "PRIVATE")

			if tt.wantSource == sourceSelfSigned {
				assert.Contains(t, rig.stderr.String(), "generated self-signed tls certificate")
				assert.Contains(t, rig.stderr.String(), info.Listeners[0].Fingerprint)
				assert.NotContains(t, rig.stderr.String(), "PRIVATE")
			}
		})
	}
}

// A client that does not verify gets the response, and sees a certificate that nothing vouches for: the encryption
// holds, the authentication of the server does not.
func TestRunH2SelfSignedWithANonVerifyingClient(t *testing.T) {
	t.Parallel()

	rig := startRelay(t, &rigOptions{extra: h2Listener + "}\n"})
	rig.awaitGeneration(1)

	var protocols http.Protocols

	protocols.SetHTTP1(true)
	protocols.SetHTTP2(true)

	client := &http.Client{Transport: &http.Transport{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS12},
		Protocols:       &protocols,
	}}
	defer client.CloseIdleConnections()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, rig.tlsURL()+readyPath, http.NoBody)
	require.NoError(t, err)

	resp, err := client.Do(req)
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = resp.Body.Close() }()

	leaf := resp.TLS.PeerCertificates[0]
	assert.Equal(t, 2, resp.ProtoMajor)
	assert.Equal(t, leaf.Subject.String(), leaf.Issuer.String(), "self-signed: it vouches for itself")
	assert.Len(t, resp.TLS.PeerCertificates, 1)
}

// h2Call sends a request over the pinned HTTP/2 client and returns the protocol, the status and the body.
func h2Call(t *testing.T, client *http.Client, method, url, body string) (int, int, string) {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), method, url, strings.NewReader(body))
	require.NoError(t, err)

	req.Header.Set("X-Api-Key", tenantKey)
	req.Header.Set("Content-Type", "application/json")

	resp, err := client.Do(req)
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = resp.Body.Close() }()

	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	return resp.ProtoMajor, resp.StatusCode, string(data)
}

// Over HTTP/2 with a generated certificate: the OFREP single and bulk evaluations, the /v1 evaluation and the SSE
// change stream (one event) work, and the shutdown ends the stream and exits with code 0.
func TestRunServesTheAPIAndTheStreamOverH2(t *testing.T) {
	t.Parallel()

	rig := startRelay(
		t,
		&rigOptions{inProcess: true, extra: "auth:\n  adminKeys: [" + adminKey + "]\n" + h2Listener + "}\n"},
	)
	rig.awaitGeneration(1)
	served := rig.presented(t)
	client := tlsClient(served, true)

	defer client.CloseIdleConnections()

	tests := []struct {
		name, method, path, body, wantBody string
	}{
		{
			name: "ofrep single", method: http.MethodPost, path: evalPath,
			body: bulkBody, wantBody: `"value":1`,
		},
		{
			name: "ofrep bulk", method: http.MethodPost, path: ofrepBulkPath,
			body: `{"context":{"targetingKey":"u"}}`, wantBody: `"key":"` + flagKey + `"`,
		},
		{
			name: "v1 evaluation", method: http.MethodPost, path: v1EvalPath,
			body: `{"evaluationContext":{"targetingKey":"u"},"defaultValue":0}`, wantBody: `"value":1`,
		},
	}

	for _, tt := range tests {
		proto, status, body := h2Call(t, client, tt.method, rig.tlsURL()+tt.path, tt.body)
		assert.Equal(t, 2, proto, tt.name)
		assert.Equal(t, http.StatusOK, status, tt.name)
		assert.Contains(t, body, tt.wantBody, tt.name)
	}

	// the SSE stream, over the same HTTP/2 connection
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, rig.tlsURL()+ssePath+"?apiKey="+tenantKey,
		http.NoBody)
	require.NoError(t, err)

	resp, err := client.Do(req)
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = resp.Body.Close() }()

	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, 2, resp.ProtoMajor)
	assert.Contains(t, resp.Header.Get("Content-Type"), "text/event-stream")

	events := make(chan string, 8)
	ended := make(chan error, 1)

	go func() {
		scanner := bufio.NewScanner(resp.Body)
		for scanner.Scan() {
			if line := scanner.Text(); strings.HasPrefix(line, "data:") {
				events <- line
			}
		}

		ended <- scanner.Err()
	}()

	awaitOpenStreams(t, client, rig.opsURL, corehttp.ClientCounts{SSE: 1}, "the stream client is registered")

	rig.store.publish(2)
	rig.poll()

	select {
	case got := <-events:
		assert.Contains(t, got, "refetchEvaluation")
	case <-time.After(waitBound):
		require.FailNow(t, "the change did not arrive over HTTP/2")
	}

	// the shutdown closes the stream and drains the HTTP/2 connection
	rig.cancel()
	assert.Equal(t, bootstrap.DefaultShutdownTimeout, rig.awaitTimeout())

	select {
	case streamErr := <-ended:
		require.NoError(t, streamErr, "the stream ends cleanly")
	case <-time.After(waitBound):
		require.FailNow(t, "the stream was not closed by the shutdown")
	}

	assert.Equal(t, 0, rig.awaitCode())
	assert.NotContains(t, rig.stderr.String(), "stopped hard")
}
