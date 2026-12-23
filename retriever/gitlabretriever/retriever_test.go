package gitlabretriever_test

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/retriever/gitlabretriever"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/mock"
)

const (
	aaGoFeatureFlags = "aa/go-feature-flags-config"
	featureAddFlags  = "feature/add+flags"
	flagsYaml        = "flags.yaml"
	httpsGitlabCom   = "https://gitlab.com"
	refFeature2Fadd  = "ref=feature%2Fadd%2Bflags"
)

func sampleText() string {
	return `test-flag:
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
`
}
func Test_gitlab_Retrieve(t *testing.T) {
	t.Parallel()

	type fields struct {
		httpClient     mock.HTTP
		filePath       string
		gitlabToken    string
		repositorySlug string
		baseURL        string
		branch         string
		withCtx        bool
	}

	tests := []struct {
		name    string
		fields  fields
		want    []byte
		wantErr bool
	}{
		{
			name: "Success",
			fields: fields{
				httpClient:     mock.HTTP{},
				baseURL:        httpsGitlabCom,
				repositorySlug: aaGoFeatureFlags,
				filePath:       fixtures.FlagConfigFile,
			},
			want:    []byte(sampleText()),
			wantErr: false,
		},
		{
			name: "Success with context",
			fields: fields{
				httpClient:     mock.HTTP{},
				baseURL:        httpsGitlabCom,
				repositorySlug: aaGoFeatureFlags,
				filePath:       fixtures.FlagConfigFile,
				withCtx:        true,
			},
			want:    []byte(sampleText()),
			wantErr: false,
		},
		{
			name: "Success with default method",
			fields: fields{
				httpClient:     mock.HTTP{},
				baseURL:        httpsGitlabCom,
				repositorySlug: aaGoFeatureFlags,
				filePath:       fixtures.FlagConfigFile,
			},
			want:    []byte(sampleText()),
			wantErr: false,
		},
		{
			name: "HTTP Error",
			fields: fields{
				httpClient:     mock.HTTP{},
				baseURL:        "https://gitlab.com/error",
				repositorySlug: aaGoFeatureFlags,
				filePath:       "bad-file/file.yaml",
				branch:         "error",
			},
			wantErr: true,
		},
		{
			name: "Error missing slug",
			fields: fields{
				httpClient: mock.HTTP{},
				baseURL:    "",
				filePath:   fixtures.FlagConfigFile,
			},
			wantErr: true,
		},
		{
			name: "Error missing file path",
			fields: fields{
				httpClient: mock.HTTP{},
				baseURL:    "https://gitlab.com/",
				filePath:   "",
			},
			wantErr: true,
		},
		{
			name: "Use gitlab token",
			fields: fields{
				httpClient:     mock.HTTP{},
				baseURL:        httpsGitlabCom,
				filePath:       fixtures.FlagConfigFile,
				gitlabToken:    "XXX",
				repositorySlug: aaGoFeatureFlags,
			},
			want:    []byte(sampleText()),
			wantErr: false,
		},
		{
			name: "Impossible to parse URL",
			fields: fields{
				httpClient:     mock.HTTP{},
				baseURL:        "https://user:abc{DEf1=ghi@example.com:5432/",
				filePath:       fixtures.FlagConfigFile,
				gitlabToken:    "XXX",
				repositorySlug: aaGoFeatureFlags,
			},
			want:    []byte(sampleText()),
			wantErr: true,
		},
		{
			name: "Use default values",
			fields: fields{
				httpClient:     mock.HTTP{},
				filePath:       fixtures.FlagConfigFile,
				repositorySlug: aaGoFeatureFlags,
			},
			want:    []byte(sampleText()),
			wantErr: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ret := gitlabretriever.Retriever{
				BaseURL:        tt.fields.baseURL,
				FilePath:       tt.fields.filePath,
				GitlabToken:    tt.fields.gitlabToken,
				Branch:         tt.fields.branch,
				RepositorySlug: tt.fields.repositorySlug,
			}
			ret.SetHTTPClient(&tt.fields.httpClient)

			var ctx context.Context
			if tt.fields.withCtx {
				ctx = t.Context()
			}

			got, err := ret.Retrieve(ctx)
			assert.Equal(
				t,
				tt.wantErr,
				err != nil,
				"retrieve() error = %v, wantErr %v",
				err,
				tt.wantErr,
			)

			if !tt.wantErr {
				assert.Equal(t, http.MethodGet, tt.fields.httpClient.Req.Method)
				assert.Equal(t, strings.TrimSpace(string(tt.want)), strings.TrimSpace(string(got)))

				if tt.fields.gitlabToken != "" {
					assert.Equal(
						t,
						tt.fields.gitlabToken,
						tt.fields.httpClient.Req.Header.Get("Private-Token"),
					)
				}
			}
		})
	}
}

func Test_gitlab_RetrievePathEscaping(t *testing.T) {
	t.Parallel()

	const projectPath = "/api/v4/projects/team%2Fsubgroup%2Fconfig/repository/files/"

	tests := []struct {
		name            string
		filePath        string
		branch          string
		wantEscapedPath string
		wantRawQuery    string
	}{
		{
			name:            "simple filename",
			filePath:        flagsYaml,
			branch:          featureAddFlags,
			wantEscapedPath: projectPath + "flags.yaml/raw",
			wantRawQuery:    refFeature2Fadd,
		},
		{
			name:            "nested path",
			filePath:        "config/flags.yaml",
			branch:          featureAddFlags,
			wantEscapedPath: projectPath + "config%2Fflags.yaml/raw",
			wantRawQuery:    refFeature2Fadd,
		},
		{
			name:            "spaces in directory and filename",
			filePath:        "flag configs/my flags.yaml",
			branch:          featureAddFlags,
			wantEscapedPath: projectPath + "flag%20configs%2Fmy%20flags.yaml/raw",
			wantRawQuery:    refFeature2Fadd,
		},
		{
			name:            "literal plus sign",
			filePath:        "flags/my+flags.yaml",
			branch:          featureAddFlags,
			wantEscapedPath: projectPath + "flags%2Fmy%2Bflags.yaml/raw",
			wantRawQuery:    refFeature2Fadd,
		},
		{
			name:            "literal percent encoding",
			filePath:        "flags/my%20flags.yaml",
			branch:          featureAddFlags,
			wantEscapedPath: projectPath + "flags%2Fmy%2520flags.yaml/raw",
			wantRawQuery:    refFeature2Fadd,
		},
		{
			name:            "query and fragment delimiters",
			filePath:        "flags/my?#flags.yaml",
			branch:          featureAddFlags,
			wantEscapedPath: projectPath + "flags%2Fmy%3F%23flags.yaml/raw",
			wantRawQuery:    refFeature2Fadd,
		},
		{
			name:            "non-ASCII filename",
			filePath:        "flags/caf\u00e9.yaml",
			branch:          featureAddFlags,
			wantEscapedPath: projectPath + "flags%2Fcaf%C3%A9.yaml/raw",
			wantRawQuery:    refFeature2Fadd,
		},
		{
			name:            "default branch",
			filePath:        flagsYaml,
			wantEscapedPath: projectPath + "flags.yaml/raw",
			wantRawQuery:    "ref=main",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := &mock.HTTP{}
			r := gitlabretriever.Retriever{
				RepositorySlug: "team/subgroup/config",
				FilePath:       tt.filePath,
				Branch:         tt.branch,
			}
			r.SetHTTPClient(client)

			_, err := r.Retrieve(context.Background())
			require.NoError(t, err)
			// EscapedPath is what is sent on the wire, URL.Path would hide the encoding.
			assert.Equal(t, tt.wantEscapedPath, client.Req.URL.EscapedPath())
			assert.Equal(t, tt.wantRawQuery, client.Req.URL.RawQuery)
			assert.Empty(t, client.Req.URL.Fragment)
		})
	}
}

func Test_gitlab_RetrieveInvalidBaseURLDoesNotLeak(t *testing.T) {
	t.Parallel()

	baseURL := "https://user:" + testsecret.Decode("U0VDUkVUTUFSS0VS") + "@gitlab.example.com:bad/?token=SECRETMARKER"
	h := gitlabretriever.Retriever{
		BaseURL:        baseURL,
		FilePath:       flagsYaml,
		RepositorySlug: "team/config",
	}
	_, err := h.Retrieve(context.Background())
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "SECRETMARKER")
}

// Retrieve reads the settings of the retriever and never writes them: the default base URL is no setting.
func Test_gitlab_RetrieveLeavesTheBaseURLAlone(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		baseURL     string
		wantRequest string
		wantBaseURL string
	}{
		{name: "no base URL", wantRequest: "https://gitlab.com/api/v4/projects/", wantBaseURL: ""},
		{
			name:        "a base URL",
			baseURL:     "https://gitlab.example.com",
			wantRequest: "https://gitlab.example.com/api/v4/projects/",
			wantBaseURL: "https://gitlab.example.com",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := &mock.HTTP{}
			ret := gitlabretriever.Retriever{
				BaseURL: tt.baseURL, FilePath: flagsYaml, RepositorySlug: aaGoFeatureFlags,
			}
			ret.SetHTTPClient(client)

			_, err := ret.Retrieve(t.Context())
			require.NoError(t, err)

			assert.Equal(t, tt.wantBaseURL, ret.BaseURL)
			assert.True(t, strings.HasPrefix(client.Req.URL.String(), tt.wantRequest), client.Req.URL.String())
		})
	}
}

// A client that is set while a Retrieve runs does not race with it: the race detector sees the two calls.
func Test_gitlab_RetrieveWhileTheClientIsSet(t *testing.T) {
	t.Parallel()

	ret := gitlabretriever.Retriever{FilePath: flagsYaml, RepositorySlug: aaGoFeatureFlags}
	ret.SetHTTPClient(&mock.HTTP{})

	var wg sync.WaitGroup

	wg.Go(func() { ret.SetHTTPClient(&mock.HTTP{}) })

	wg.Go(func() {
		_, err := ret.Retrieve(t.Context())
		assert.NoError(t, err)
	})

	wg.Wait()
}

func Test_gitlab_Retrieve_TraversalRejected(t *testing.T) {
	t.Parallel()

	const teamConfigSlug = "team/config"

	tests := []struct {
		name     string
		baseURL  string
		slug     string
		filePath string
		wantURL  string
		wantErr  bool
	}{
		{
			name:     "trims trailing slash on baseURL",
			baseURL:  "https://gitlab.example.com/",
			slug:     teamConfigSlug,
			filePath: flagsYaml,
			wantURL:  "https://gitlab.example.com/api/v4/projects/team%2Fconfig/repository/files/flags.yaml/raw?ref=main",
		},
		{name: "slug dotdot", slug: "team/../other", filePath: flagsYaml, wantErr: true},
		{name: "slug dot", slug: "./config", filePath: flagsYaml, wantErr: true},
		{name: "slug nul", slug: "team/con\x00fig", filePath: flagsYaml, wantErr: true},
		{name: "filePath dotdot", slug: teamConfigSlug, filePath: "a/../" + flagsYaml, wantErr: true},
		{name: "filePath dot", slug: teamConfigSlug, filePath: "./" + flagsYaml, wantErr: true},
		{name: "filePath nul", slug: teamConfigSlug, filePath: "flags\x00.yaml", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := &mock.HTTP{}
			ret := gitlabretriever.Retriever{
				BaseURL:        tt.baseURL,
				RepositorySlug: tt.slug,
				FilePath:       tt.filePath,
			}
			ret.SetHTTPClient(client)

			_, err := ret.Retrieve(t.Context())
			if tt.wantErr {
				require.Error(t, err)
				assert.Nil(t, client.Req.URL)

				return
			}

			require.NoError(t, err)
			require.NotNil(t, client.Req.URL)
			assert.Equal(t, tt.wantURL, client.Req.URL.String())
		})
	}
}
