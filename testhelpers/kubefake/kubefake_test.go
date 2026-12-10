package kubefake_test

import (
	"context"
	jsonv2 "encoding/json/v2"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/blackbirdworks/semaphore/internal/testsecret"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/kubefake"
)

const (
	nsName  = "flags"
	cmName  = "sets"
	cmPath  = "/api/v1/namespaces/flags/configmaps/sets"
	keyText = "a.yaml"
)

// answer is what a request got.
type answer struct {
	header http.Header
	body   string
	status int
}

func ask(t *testing.T, srv *httptest.Server, method, token string) answer {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), method, srv.URL+cmPath, http.NoBody)
	require.NoError(t, err)

	if token != "" {
		req.Header.Set("Authorization", token)
	}

	resp, err := srv.Client().Do(req)
	require.NoError(t, err)

	defer func() { require.NoError(t, resp.Body.Close()) }()

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	return answer{status: resp.StatusCode, body: string(body), header: resp.Header}
}

// configMapOf is the document of the answer.
type configMapOf struct {
	Data       map[string]string `json:"data"`
	BinaryData map[string][]byte `json:"binaryData"`
	Kind       string            `json:"kind"`
	Metadata   struct {
		ResourceVersion string `json:"resourceVersion"`
		UID             string `json:"uid"`
		Created         string `json:"creationTimestamp"`
		Name            string `json:"name"`
	} `json:"metadata"`
}

func decode(t *testing.T, got answer) configMapOf {
	t.Helper()

	var doc configMapOf

	require.NoError(t, jsonv2.Unmarshal([]byte(got.body), &doc, jsonkit.Lenient()))

	return doc
}

func TestKubeServer_Documents(t *testing.T) {
	t.Parallel()

	api := kubefake.New()
	srv := httptest.NewServer(api)

	t.Cleanup(srv.Close)

	assert.Empty(t, api.ResourceVersion(nsName, cmName), "no ConfigMap, no resourceVersion")

	missing := ask(t, srv, http.MethodGet, "")
	assert.Equal(t, http.StatusNotFound, missing.status)
	assert.JSONEq(
		t,
		`{"kind":"Status","apiVersion":"v1","status":"Failure","message":"NotFound ","reason":"NotFound","code":404}`,
		missing.body,
	)

	api.Create(nsName, cmName, map[string]string{keyText: "a: 1\n"})

	first := decode(t, ask(t, srv, http.MethodGet, ""))
	assert.Equal(t, "ConfigMap", first.Kind)
	assert.Equal(t, cmName, first.Metadata.Name)
	assert.Equal(t, "a: 1\n", first.Data[keyText])
	assert.Equal(t, clocktest.Instant().Format("2006-01-02T15:04:05Z"), first.Metadata.Created)
	assert.Equal(t, api.ResourceVersion(nsName, cmName), first.Metadata.ResourceVersion)

	// a text key goes to data, other bytes to binaryData; every write moves the resourceVersion
	api.SetKey(nsName, cmName, "b.yaml", []byte("b: 1\n"))
	api.SetKey(nsName, cmName, "bin", []byte{0xff, 0x00})

	second := decode(t, ask(t, srv, http.MethodGet, ""))
	assert.NotEqual(t, first.Metadata.ResourceVersion, second.Metadata.ResourceVersion)
	assert.Equal(t, "b: 1\n", second.Data["b.yaml"])
	assert.Equal(t, []byte{0xff, 0x00}, second.BinaryData["bin"])

	// a key that changes kind leaves no copy in the other field
	api.SetKey(nsName, cmName, "bin", []byte("now text"))

	third := decode(t, ask(t, srv, http.MethodGet, ""))
	assert.Equal(t, "now text", third.Data["bin"])
	assert.NotContains(t, third.BinaryData, "bin")

	api.RemoveKey(nsName, cmName, "bin")
	api.RemoveKey("other", "missing", "x")

	fourth := decode(t, ask(t, srv, http.MethodGet, ""))
	assert.NotContains(t, fourth.Data, "bin")

	api.DeleteConfigMap(nsName, cmName)
	assert.Equal(t, http.StatusNotFound, ask(t, srv, http.MethodGet, "").status)
	assert.Positive(t, api.Counts().Requests)
}

func TestKubeServer_Failures(t *testing.T) {
	t.Parallel()

	tests := []struct {
		arrange    func(api *kubefake.Server)
		name       string
		method     string
		token      string
		wantHeader string
		wantStatus int
	}{
		{name: "a forced status", arrange: func(a *kubefake.Server) { a.Fail(http.StatusForbidden) }, wantStatus: 403},
		{
			name: "a token that is required", arrange: func(a *kubefake.Server) { a.RequireToken("good") },
			token: "Bearer bad", wantStatus: 401,
		},
		{
			name: "a token that is the right one", arrange: func(a *kubefake.Server) { a.RequireToken("good") },
			token: "Bearer " + testsecret.Decode("Z29vZA=="), wantStatus: 200,
		},
		{
			name: "throttled", arrange: func(a *kubefake.Server) { a.Throttle(9) }, wantStatus: 429,
			wantHeader: "9",
		},
		{name: "another method", method: http.MethodPost, wantStatus: 405},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			api := kubefake.New()
			api.Create(nsName, cmName, map[string]string{keyText: "x"})

			if tt.arrange != nil {
				tt.arrange(api)
			}

			srv := httptest.NewServer(api)
			t.Cleanup(srv.Close)

			method := tt.method
			if method == "" {
				method = http.MethodGet
			}

			got := ask(t, srv, method, tt.token)

			assert.Equal(t, tt.wantStatus, got.status)
			assert.Equal(t, tt.wantHeader, got.header.Get("Retry-After"))

			seen := api.Requests()
			require.Len(t, seen, 1)
			assert.Equal(t, method, seen[0].Method)
			assert.Equal(t, cmPath, seen[0].URI)
			assert.Equal(t, tt.token, seen[0].Authorization)

			if tt.wantStatus == http.StatusUnauthorized {
				assert.Contains(t, got.body, tt.token, "the message echoes the header")
			}
		})
	}
}

func TestKubeServer_Holds(t *testing.T) {
	t.Parallel()

	api := kubefake.New()
	api.Create(nsName, cmName, map[string]string{keyText: "0123456789"})

	srv := httptest.NewServer(api)
	t.Cleanup(srv.Close)

	var held, stalled int

	api.Hold(func(context.Context) error {
		held++

		return nil
	})

	assert.Equal(t, http.StatusOK, ask(t, srv, http.MethodGet, "").status)
	assert.Equal(t, 1, held)

	// a hold that gives up ends the request with no answer body
	api.Hold(func(context.Context) error { return context.Canceled })

	assert.Empty(t, ask(t, srv, http.MethodGet, "").body)

	api.Hold(nil)

	api.Stall(func(context.Context) error {
		stalled++

		return nil
	})

	whole := decode(t, ask(t, srv, http.MethodGet, ""))
	assert.Equal(t, "0123456789", whole.Data[keyText], "the second half follows when the stall returns nil")
	assert.Equal(t, 1, stalled)
}
