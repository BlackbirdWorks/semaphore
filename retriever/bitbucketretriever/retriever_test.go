package bitbucketretriever_test

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/retriever/bitbucketretriever"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/mock"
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

func Test_bitbucket_Retrieve(t *testing.T) {
	t.Parallel()

	endRatelimit := clocktest.Instant().Add(1 * time.Hour)

	type fields struct {
		httpClient     mock.HTTP
		repositorySlug string
		filePath       string
		bitbucketToken string
		branch         string
		withCtx        bool
	}

	tests := []struct {
		fields  fields
		name    string
		errMsg  string
		want    []byte
		wantErr bool
	}{
		{
			name: "Success",
			fields: fields{
				httpClient:     mock.HTTP{},
				repositorySlug: fixtures.RepoGoFeatureFlagConfig,
				filePath:       fixtures.FlagsConfigGoffYAML,
			},
			want:    []byte(sampleText()),
			wantErr: false,
		},
		{
			name: "Success with context",
			fields: fields{
				httpClient:     mock.HTTP{},
				repositorySlug: fixtures.RepoGoFeatureFlagConfig,
				filePath:       fixtures.FlagsConfigGoffYAML,
				withCtx:        true,
			},
			want:    []byte(sampleText()),
			wantErr: false,
		},
		{
			name: "HTTP Error",
			fields: fields{
				httpClient:     mock.HTTP{},
				repositorySlug: fixtures.RepoGoFeatureFlagConfig,
				filePath:       "flags/error",
			},
			wantErr: true,
		},
		{
			name: "Error missing slug",
			fields: fields{
				httpClient: mock.HTTP{},
				filePath:   "tests/__init__.py",
				branch:     mainBranch,
			},
			wantErr: true,
		},
		{
			name: "Error missing file path",
			fields: fields{
				httpClient:     mock.HTTP{},
				repositorySlug: fixtures.RepoGoFeatureFlagConfig,
				filePath:       "",
			},
			wantErr: true,
		},
		{
			name: "Rate limiting",
			fields: fields{
				httpClient:     mock.HTTP{RateLimit: true, EndRatelimit: endRatelimit},
				repositorySlug: fixtures.RepoGoFeatureFlagConfig,
				filePath:       fixtures.FlagsConfigGoffYAML,
			},
			wantErr: true,
			errMsg: "request to https://api.bitbucket.org/2.0/repositories/gofeatureflag/config-repo/src/main/flags/config" +
				".goff.yaml failed with code 429. Bitbucket Headers: map[X-Content-Type-Options:nosniff " +
				"X-Frame-Options:deny X-Github-Media-Type:github.v3; format=json X-Github-Request-Id:F82" +
				"D:37B98C:232EF263:235C93BD:6650BDC6 X-Ratelimit-Limit:60 X-Ratelimit-Remaining:0 X-Rate" +
				"limit-Reset:" + strconv.FormatInt(
				endRatelimit.Unix(),
				10,
			) + " X-Ratelimit-Resource:core X-Ratelimit-Used:60 X-Xss-Protection:1; mode=block]",
		},
		{
			name: "Use Bitbucket token",
			fields: fields{
				httpClient:     mock.HTTP{},
				repositorySlug: fixtures.RepoGoFeatureFlagConfig,
				filePath:       fixtures.FlagsConfigGoffYAML,
				bitbucketToken: "XXX_BITBUCKET_TOKEN",
			},
			want:    []byte(sampleText()),
			wantErr: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ret := bitbucketretriever.Retriever{
				RepositorySlug: tt.fields.repositorySlug,
				Branch:         tt.fields.branch,
				FilePath:       tt.fields.filePath,
				BitBucketToken: tt.fields.bitbucketToken,
			}
			ret.SetHTTPClient(&tt.fields.httpClient)

			var ctx context.Context
			if tt.fields.withCtx {
				ctx = t.Context()
			}

			got, err := ret.Retrieve(ctx)
			if tt.errMsg != "" {
				require.EqualError(t, err, tt.errMsg)
			}

			assert.Equal(
				t,
				tt.wantErr,
				err != nil,
				"retrieve() error = %v wantErr %v",
				err,
				tt.wantErr,
			)

			if !tt.wantErr {
				assert.Equal(t, http.MethodGet, tt.fields.httpClient.Req.Method)
				assert.Equal(t, strings.TrimSpace(string(tt.want)), strings.TrimSpace(string(got)))

				if tt.fields.bitbucketToken != "" {
					assert.Equal(
						t,
						"Bearer "+tt.fields.bitbucketToken,
						tt.fields.httpClient.Req.Header.Get("Authorization"),
					)
				}
			}
		})
	}
}

// The error of a refused request names the URL without the user info of the base URL.
func Test_bitbucket_Retrieve_ErrorRedactsTheURL(t *testing.T) {
	t.Parallel()

	secret := testsecret.Decode("U0VDUkVUTUFSS0VS")

	tests := []struct {
		name         string
		baseURL      string
		wantContains string
	}{
		{
			name:    "user info in the base URL",
			baseURL: "https://user:" + secret + "@bitbucket.example.com",
			wantContains: "request to https://bitbucket.example.com/2.0/repositories/org/repo/src/main/refused.yaml " +
				"failed with code 429",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ret := bitbucketretriever.Retriever{
				BaseURL: tt.baseURL, FilePath: "refused.yaml", RepositorySlug: "org/repo",
			}
			ret.SetHTTPClient(&mock.HTTP{RateLimit: true, EndRatelimit: clocktest.Instant().Add(time.Hour)})

			_, err := ret.Retrieve(context.Background())
			require.Error(t, err)
			assert.NotContains(t, err.Error(), secret)
			assert.Contains(t, err.Error(), tt.wantContains)
		})
	}
}

func Test_bitbucket_Retrieve_PathValidation(t *testing.T) {
	t.Parallel()

	const (
		testRepoSlug = "org/repo"
		testBaseURL  = "https://bitbucket.example.com"
	)

	tests := []struct {
		name     string
		baseURL  string
		slug     string
		branch   string
		filePath string
		wantURL  string
		wantErr  bool
	}{
		{
			name:     "trims trailing slash and escapes segments",
			baseURL:  testBaseURL + "/",
			slug:     "org/my repo",
			branch:   "feature/a b",
			filePath: "/dir/my flags.yaml",
			wantURL: testBaseURL + "/2.0/repositories/org/my%20repo/" +
				"src/feature/a%20b/dir/my%20flags.yaml",
		},
		{
			name:     "preserves pre-encoded spaces without double encoding",
			baseURL:  testBaseURL,
			slug:     "org/my%20repo",
			branch:   "feature/a%20b",
			filePath: "dir/my%20flags.yaml",
			wantURL: testBaseURL + "/2.0/repositories/org/my%20repo/" +
				"src/feature/a%20b/dir/my%20flags.yaml",
		},
		{
			name:     "normalizes doubled and trailing slashes in filePath",
			baseURL:  testBaseURL,
			slug:     testRepoSlug,
			branch:   mainBranch,
			filePath: "dir//flags.yaml/",
			wantURL:  testBaseURL + "/2.0/repositories/org/repo/src/main/dir/flags.yaml",
		},
		{
			name:     "preserves encoded hash and question mark in filePath",
			baseURL:  testBaseURL,
			slug:     testRepoSlug,
			branch:   "release%231",
			filePath: "dir/flags%23prod.yaml",
			wantURL:  testBaseURL + "/2.0/repositories/org/repo/src/release%231/dir/flags%23prod.yaml",
		},
		{
			name:     "preserves encoded uppercase question mark in branch and filePath",
			baseURL:  testBaseURL,
			slug:     testRepoSlug,
			branch:   "release%3F1",
			filePath: "dir/flags%3Fprod.yaml",
			wantURL:  testBaseURL + "/2.0/repositories/org/repo/src/release%3F1/dir/flags%3Fprod.yaml",
		},
		{
			name:     "preserves encoded lowercase question mark in filePath",
			baseURL:  testBaseURL,
			slug:     testRepoSlug,
			branch:   mainBranch,
			filePath: "dir/flags%3fprod.yaml",
			wantURL:  testBaseURL + "/2.0/repositories/org/repo/src/main/dir/flags%3Fprod.yaml",
		},
		{
			name:     "escapes literal percent sign in filePath",
			baseURL:  testBaseURL,
			slug:     testRepoSlug,
			branch:   mainBranch,
			filePath: "dir/100%flags.yaml",
			wantURL:  testBaseURL + "/2.0/repositories/org/repo/src/main/dir/100%25flags.yaml",
		},
		{name: "bad slug single segment", slug: "orgonly", filePath: flagsFile, wantErr: true},
		{name: "bad slug empty owner", slug: "/repo", filePath: flagsFile, wantErr: true},
		{name: "bad slug empty repo", slug: "org/", filePath: flagsFile, wantErr: true},
		{name: "bad slug three segments", slug: "a/b/c", filePath: flagsFile, wantErr: true},
		{name: "slug traversal", slug: "../repo", filePath: flagsFile, wantErr: true},
		{name: "slug encoded traversal", slug: "org/%2e%2e", filePath: flagsFile, wantErr: true},
		{name: "slug encoded slash", slug: "org/a%2fb", filePath: flagsFile, wantErr: true},
		{name: "slug query", slug: testRepoSlug + "?x=1", filePath: flagsFile, wantErr: true},
		{name: "branch traversal", slug: testRepoSlug, branch: "main/../other", filePath: flagsFile, wantErr: true},
		{name: "branch encoded slash", slug: testRepoSlug, branch: "main%2Fother", filePath: flagsFile, wantErr: true},
		{name: "branch slash only", slug: testRepoSlug, branch: "///", filePath: flagsFile, wantErr: true},
		{name: "branch fragment", slug: testRepoSlug, branch: "main#x", filePath: flagsFile, wantErr: true},
		{name: "filePath slash only", slug: testRepoSlug, filePath: "/", wantErr: true},
		{name: "filePath multiple slashes only", slug: testRepoSlug, filePath: "///", wantErr: true},
		{name: "filePath traversal", slug: testRepoSlug, filePath: "dir/../secret.yaml", wantErr: true},
		{name: "filePath encoded traversal", slug: testRepoSlug, filePath: "dir/%2e%2e/secret.yaml", wantErr: true},
		{name: "filePath encoded slash", slug: testRepoSlug, filePath: "dir/a%2fb.yaml", wantErr: true},
		{name: "filePath uppercase encoded slash", slug: testRepoSlug, filePath: "dir/a%2Fb.yaml", wantErr: true},
		{name: "filePath decoded control char", slug: testRepoSlug, filePath: "dir/bad%0afile.yaml", wantErr: true},
		{name: "filePath decoded backslash", slug: testRepoSlug, filePath: "dir/a%5cb.yaml", wantErr: true},
		{name: "filePath dot segment", slug: testRepoSlug, filePath: "./" + flagsFile, wantErr: true},
		{name: "filePath query", slug: testRepoSlug, filePath: flagsFile + "?raw=1", wantErr: true},
		{name: "filePath fragment", slug: testRepoSlug, filePath: flagsFile + "#frag", wantErr: true},
		{name: "filePath control char", slug: testRepoSlug, filePath: "flags\nyaml", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := &mock.HTTP{}
			ret := bitbucketretriever.Retriever{
				BaseURL:        tt.baseURL,
				RepositorySlug: tt.slug,
				Branch:         tt.branch,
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
