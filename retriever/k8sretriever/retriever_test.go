package k8sretriever_test

import (
	jsonv2 "encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	restclient "k8s.io/client-go/rest"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/retriever/k8sretriever"
)

const (
	configMapOne = "ConfigMap1"
	namespace    = "Namespace"
	valid        = "valid"
)

const expectedContent = `
test-flag:
  variations:
    true_var: true
    false_var: false
  targeting:
    - query: key eq "random-key"
      percentage:
        true_var: 0
        false_var: 100
  defaultRule:
    variation: false_var	
  trackEvents: false

test-flag2:
  variations:
    true_var: true
    false_var: false
  targeting:
    - query: key eq "not-a-key"
      percentage:
        true_var: 0
        false_var: 100
  defaultRule:
    variation: false_var	
  trackEvents: false
`

// apiServer is a Kubernetes API endpoint that serves one config map, ConfigMap1 of the namespace Namespace, with
// the key "valid"; every other config map is not found.
func apiServer(tb testing.TB) *httptest.Server {
	tb.Helper()

	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		writer.Header().Set("Content-Type", "application/json")

		if req.URL.Path == "/api/v1/namespaces/"+namespace+"/configmaps/"+configMapOne {
			assert.NoError(tb, jsonv2.MarshalWrite(writer, map[string]any{
				"apiVersion": "v1", "kind": "ConfigMap",
				"metadata": map[string]string{"name": configMapOne, "namespace": namespace},
				"data":     map[string]string{valid: expectedContent},
			}, jsonkit.Wire()))

			return
		}

		writer.WriteHeader(http.StatusNotFound)
		assert.NoError(tb, jsonv2.MarshalWrite(writer, map[string]any{
			"apiVersion": "v1",
			"kind":       "Status",
			"status":     "Failure",
			"reason":     "NotFound",
			"code":       http.StatusNotFound,
			"message":    `configmaps "` + req.URL.Path[len(req.URL.Path)-len("NotExisting"):] + `" not found`,
		}, jsonkit.Wire()))
	}))
	tb.Cleanup(server.Close)

	return server
}

func TestRetriever_Retrieve(t *testing.T) {
	t.Parallel()

	server := apiServer(t)

	tests := []struct {
		name          string
		namespace     string
		configMapName string
		key           string
		host          string
		want          string
		wantErr       string
	}{
		{
			name:          "ConfigMap existing",
			namespace:     namespace,
			configMapName: configMapOne,
			key:           valid,
			want:          expectedContent,
		},
		{
			name: "Key not existing", namespace: namespace, configMapName: configMapOne, key: "INVALID",
			wantErr: "key INVALID not existing in config map ConfigMap1.Namespace",
		},
		{
			name: "Config Map not existing", namespace: "WrongNamespace", configMapName: "NotExisting",
			wantErr: "unable to read from config map NotExisting.WrongNamespace, error: " +
				`configmaps "NotExisting" not found`,
		},
		{
			name: "API server not reachable", namespace: namespace, configMapName: configMapOne, key: valid,
			host: "http://127.0.0.1:1", wantErr: "unable to read from config map ConfigMap1.Namespace, error: ",
		},
		{
			name: "invalid client configuration", namespace: namespace, configMapName: configMapOne, key: valid,
			host: "http://[::1", wantErr: "unable to create client, error: create Kubernetes client: ",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			host := server.URL
			if tt.host != "" {
				host = tt.host
			}

			ret := k8sretriever.Retriever{
				ClientConfig:  restclient.Config{Host: host},
				ConfigMapName: tt.configMapName,
				Key:           tt.key,
				Namespace:     tt.namespace,
			}

			got, err := ret.Retrieve(t.Context())
			if tt.wantErr != "" {
				require.Error(t, err)
				assert.ErrorContains(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, string(got))

			// a second call uses the client built by the first one
			again, err := ret.Retrieve(t.Context())
			require.NoError(t, err)
			assert.Equal(t, tt.want, string(again))
		})
	}
}
