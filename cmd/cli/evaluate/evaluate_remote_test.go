package evaluate_test

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/evaluate"
	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

// remoteFlagFile is the flag file that every fake endpoint serves.
const (
	remoteFlagFile = "testdata/flag-config.yaml"
	githubKind     = "github"
	baseURLFlag    = "--base-url"
)

// TestCmdEvaluate_RemoteRetrievers: the command fetches the flag file from the remote source of its kind and
// evaluates it as it evaluates a local one.
func TestCmdEvaluate_RemoteRetrievers(t *testing.T) {
	t.Parallel()

	content, readErr := os.ReadFile(remoteFlagFile)
	require.NoError(t, readErr)

	tests := []struct {
		name        string
		kind        string
		wantRequest string
		extra       []string
	}{
		{name: "http endpoint", kind: "http", extra: []string{"--url", "/file"}, wantRequest: "GET /file"},
		{
			name: "github repository", kind: githubKind,
			extra: []string{
				repositorySlugFlag, fixtures.RepoGoFeatureFlag, authTokenFlag(), "XXX_GH_TOKEN", baseURLFlag, "/",
				pathFlag, fixtures.FlagConfigYAMLPath,
			},
			wantRequest: "GET /repos/" + fixtures.RepoGoFeatureFlag + "/contents/" + fixtures.FlagConfigYAMLPath +
				"?ref=main",
		},
		{
			name: "gitlab repository", kind: "gitlab",
			extra: []string{
				repositorySlugFlag, fixtures.RepoGoFeatureFlag, authTokenFlag(), "XXX", baseURLFlag, "/",
				pathFlag, fixtures.FlagConfigYAMLPath,
			},
			wantRequest: "GET //api/v4/projects/thomaspoignant%2Fgo-feature-flag/repository/files/" +
				"testdata%2Fflag-config.yaml/raw?ref=main",
		},
		{
			name: "bitbucket repository", kind: "bitbucket",
			extra: []string{
				repositorySlugFlag, fixtures.RepoGoFeatureFlag, authTokenFlag(), "XXX", baseURLFlag, "/",
				pathFlag, fixtures.FlagConfigYAMLPath,
			},
			wantRequest: "GET //2.0/repositories/thomaspoignant/go-feature-flag/src/main/testdata/flag-config.yaml",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				mu       sync.Mutex
				requests []string
			)

			record := func(entry string) {
				mu.Lock()
				defer mu.Unlock()

				requests = append(requests, entry)
			}

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				record(r.Method + " " + r.URL.RequestURI())

				//nolint:errcheck // best-effort write in test handler or fake
				_, _ = w.Write(content)
			}))
			t.Cleanup(srv.Close)

			args := []string{kindFlag, tt.kind, flagFlag, fixtures.FlagKeyTest, ctxFlag, targetingKeyUser123,
				formatFlag, protocol.FormatYAML}
			for _, arg := range tt.extra {
				if arg == "/" || arg == "/file" {
					arg = srv.URL + arg
				}

				args = append(args, arg)
			}

			var stdOut, stdErr bytes.Buffer

			err := evaluate.Run(t.Context(), args, &helper.Streams{Stdout: &stdOut, Stderr: &stdErr})
			require.NoError(t, err)

			want, wantErr := os.ReadFile("testdata/res/remote-flag.json")
			require.NoError(t, wantErr)
			assert.JSONEq(t, string(want), stdOut.String())

			mu.Lock()
			defer mu.Unlock()

			assert.Equal(t, []string{tt.wantRequest}, requests)
		})
	}
}
