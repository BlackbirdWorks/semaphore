package init_test

import (
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/evaluate/retrieverconf"
	initretriever "github.com/blackbirdworks/semaphore/cmd/cli/evaluate/retrieverconf/init"
	"github.com/blackbirdworks/semaphore/retriever"
	"github.com/blackbirdworks/semaphore/retriever/azblobstorageretriever"
	"github.com/blackbirdworks/semaphore/retriever/bitbucketretriever"
	"github.com/blackbirdworks/semaphore/retriever/fileretriever"
	"github.com/blackbirdworks/semaphore/retriever/gcstorageretriever"
	"github.com/blackbirdworks/semaphore/retriever/githubretriever"
	"github.com/blackbirdworks/semaphore/retriever/gitlabretriever"
	"github.com/blackbirdworks/semaphore/retriever/httpretriever"
	"github.com/blackbirdworks/semaphore/retriever/mongodbretriever"
	"github.com/blackbirdworks/semaphore/retriever/postgresqlretriever"
	"github.com/blackbirdworks/semaphore/retriever/redisretriever"
	"github.com/blackbirdworks/semaphore/retriever/s3retrieverv2"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	localhostURL                    = "http://localhost"
	flagConfigName                  = "flag-config.yaml"
	flagsName                       = "flags"
	developBranch                   = "develop"
	httpKind                        = "http"
	expectedRedisretrieverRetriever = "expected *redisretriever.Retriever"
	httpsGofeatureflagOrgMy         = "https://gofeatureflag.org/my-flag-test.yaml"
	main                            = "main"
	myBucketName                    = "my-bucket-name"
	test                            = "test:"
)

type initRetrieverCase struct {
	want                   retriever.Retriever
	wantType               retriever.Retriever
	conf                   *retrieverconf.RetrieverConf
	wantErr                assert.ErrorAssertionFunc
	check                  func(t *testing.T, r retriever.Retriever)
	name                   string
	opts                   []initretriever.Option
	skipCompleteValidation bool
}

func runInitRetrieverTests(t *testing.T, tests []initRetrieverCase) {
	t.Helper()

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := initretriever.Retriever(tt.conf, tt.opts...)
			tt.wantErr(t, err)

			if err == nil {
				assert.IsType(t, tt.wantType, got.Retriever)

				if !tt.skipCompleteValidation {
					assert.Equal(t, tt.want, got.Retriever)
				}

				if tt.check != nil {
					tt.check(t, got.Retriever)
				}
			}
		})
	}
}

// databaseAndClusterCases are the cases of the retrievers that read a document store, a blob or a config map.
func databaseAndClusterCases() []initRetrieverCase {
	return []initRetrieverCase{
		{
			name:    "Convert MongoDB Retriever",
			wantErr: assert.NoError,
			conf: &retrieverconf.RetrieverConf{
				Kind: "mongodb", URI: "mongodb://localhost:27017", Database: flagsName, Collection: "set",
			},
			want: &mongodbretriever.Retriever{
				URI: "mongodb://localhost:27017", Database: flagsName, Collection: "set",
			},
			wantType: &mongodbretriever.Retriever{},
		},
		{
			name:    "Convert Azure blob storage Retriever",
			wantErr: assert.NoError,
			conf: &retrieverconf.RetrieverConf{
				Kind: "azureBlobStorage", Container: flagsName, Object: fixtures.FlagConfigYAMLPath,
				AccountName: "account", AccountKey: fixtures.PlaceholderXxx,
			},
			want: &azblobstorageretriever.Retriever{
				Container: flagsName, Object: fixtures.FlagConfigYAMLPath, AccountName: "account",
				AccountKey: fixtures.PlaceholderXxx,
			},
			wantType: &azblobstorageretriever.Retriever{},
		},
		{
			// Outside a cluster the in-cluster configuration cannot be loaded.
			name:    "Convert Kubernetes Retriever outside a cluster",
			wantErr: assert.Error,
			conf: &retrieverconf.RetrieverConf{
				Kind: "kubernetes", Namespace: "default", ConfigMap: flagsName, Key: "flags.yaml",
			},
		},
		{
			name:    "Convert Gitlab Retriever with branch and token",
			wantErr: assert.NoError,
			conf: &retrieverconf.RetrieverConf{
				Kind: "gitlab", BaseURL: localhostURL, Path: flagConfigName, Branch: developBranch,
				RepositorySlug: fixtures.RepoGoFeatureFlag, AuthToken: fixtures.PlaceholderXxx,
			},
			want: &gitlabretriever.Retriever{
				BaseURL: localhostURL, Branch: developBranch, FilePath: flagConfigName,
				RepositorySlug: fixtures.RepoGoFeatureFlag, GitlabToken: fixtures.PlaceholderXxx,
				Timeout: 10 * time.Second,
			},
			wantType: &gitlabretriever.Retriever{},
		},
		{
			name:    "Convert HTTP Retriever with method, body and headers",
			wantErr: assert.NoError,
			conf: &retrieverconf.RetrieverConf{
				Kind: httpKind, URL: httpsGofeatureflagOrgMy, HTTPMethod: http.MethodPost, HTTPBody: `{"a":1}`,
				HTTPHeaders: map[string][]string{"X-Flag": {"a", "b"}},
			},
			want: &httpretriever.Retriever{
				URL: httpsGofeatureflagOrgMy, Method: http.MethodPost, Body: `{"a":1}`,
				Header: map[string][]string{"X-Flag": {"a", "b"}}, Timeout: 10 * time.Second,
			},
			wantType: &httpretriever.Retriever{},
		},
	}
}

func TestRetriever(t *testing.T) {
	t.Parallel()

	runInitRetrieverTests(t, slices.Concat(
		sourceControlCases(), storageAndHTTPCases(), databaseAndClusterCases(), redisCases(), postgresPoolCases(),
		unsupportedCases(),
	))
}

// sourceControlCases are the cases of the retrievers that read a file of a repository.
func sourceControlCases() []initRetrieverCase {
	return []initRetrieverCase{
		{
			name:    "Convert Github Retriever",
			wantErr: assert.NoError,
			conf: &retrieverconf.RetrieverConf{
				Kind:           fixtures.KindGitHub,
				RepositorySlug: fixtures.RepoGoFeatureFlag,
				Path:           fixtures.FlagConfigYAMLPath,
				Timeout:        20,
			},
			want: &githubretriever.Retriever{
				RepositorySlug: fixtures.RepoGoFeatureFlag,
				Branch:         main,
				FilePath:       fixtures.FlagConfigYAMLPath,
				GithubToken:    "",
				Timeout:        20 * time.Millisecond,
			},
			wantType: &githubretriever.Retriever{},
		},
		{
			name:    "Convert Github Retriever with token",
			wantErr: assert.NoError,
			conf: &retrieverconf.RetrieverConf{
				Kind:           fixtures.KindGitHub,
				RepositorySlug: fixtures.RepoGoFeatureFlag,
				Path:           fixtures.FlagConfigYAMLPath,
				Timeout:        20,
				AuthToken:      fixtures.PlaceholderXxx,
			},
			want: &githubretriever.Retriever{
				RepositorySlug: fixtures.RepoGoFeatureFlag,
				Branch:         main,
				FilePath:       fixtures.FlagConfigYAMLPath,
				GithubToken:    fixtures.PlaceholderXxx,
				Timeout:        20 * time.Millisecond,
			},
			wantType: &githubretriever.Retriever{},
		},
		{
			name:    "Convert Github Retriever with deprecated token",
			wantErr: assert.NoError,
			conf: &retrieverconf.RetrieverConf{
				Kind:           fixtures.KindGitHub,
				RepositorySlug: fixtures.RepoGoFeatureFlag,
				Path:           fixtures.FlagConfigYAMLPath,
				Timeout:        20,
				GithubToken:    fixtures.PlaceholderXxx, //nolint:staticcheck // SA1019: the test covers the deprecated setting
			},
			want: &githubretriever.Retriever{
				RepositorySlug: fixtures.RepoGoFeatureFlag,
				Branch:         main,
				FilePath:       fixtures.FlagConfigYAMLPath,
				GithubToken:    fixtures.PlaceholderXxx,
				Timeout:        20 * time.Millisecond,
			},
			wantType: &githubretriever.Retriever{},
		},
		{
			name:    "Convert Github Retriever with BaseURL",
			wantErr: assert.NoError,
			conf: &retrieverconf.RetrieverConf{
				Kind:           fixtures.KindGitHub,
				RepositorySlug: fixtures.RepoMyOrg,
				Path:           fixtures.ConfigFlagsYAML,
				Timeout:        20,
				AuthToken:      fixtures.PlaceholderXxx,
				BaseURL:        "https://github.acme.com/api/v3",
			},
			want: &githubretriever.Retriever{
				RepositorySlug: fixtures.RepoMyOrg,
				Branch:         main,
				FilePath:       fixtures.ConfigFlagsYAML,
				GithubToken:    fixtures.PlaceholderXxx,
				BaseURL:        "https://github.acme.com/api/v3",
				Timeout:        20 * time.Millisecond,
			},
			wantType: &githubretriever.Retriever{},
		},
		{
			name:    "Convert Github Retriever with BaseURL and trailing slash",
			wantErr: assert.NoError,
			conf: &retrieverconf.RetrieverConf{
				Kind:           fixtures.KindGitHub,
				RepositorySlug: fixtures.RepoMyOrg,
				Path:           fixtures.ConfigFlagsYAML,
				Timeout:        20,
				BaseURL:        "https://github.acme.com/api/v3/",
			},
			want: &githubretriever.Retriever{
				RepositorySlug: fixtures.RepoMyOrg,
				Branch:         main,
				FilePath:       fixtures.ConfigFlagsYAML,
				GithubToken:    "",
				BaseURL:        "https://github.acme.com/api/v3/",
				Timeout:        20 * time.Millisecond,
			},
			wantType: &githubretriever.Retriever{},
		},
		{
			name:    "Convert Gitlab Retriever",
			wantErr: assert.NoError,
			conf: &retrieverconf.RetrieverConf{
				Kind:           "gitlab",
				BaseURL:        localhostURL,
				Path:           flagConfigName,
				RepositorySlug: fixtures.RepoGoFeatureFlag,
				Timeout:        20,
			},
			want: &gitlabretriever.Retriever{
				BaseURL:        localhostURL,
				Branch:         main,
				FilePath:       flagConfigName,
				RepositorySlug: fixtures.RepoGoFeatureFlag,
				GitlabToken:    "",
				Timeout:        20 * time.Millisecond,
			},
			wantType: &gitlabretriever.Retriever{},
		},
	}
}

// storageAndHTTPCases are the cases of the retrievers that read a file, an object or a URL.
func storageAndHTTPCases() []initRetrieverCase {
	return []initRetrieverCase{
		{
			name:    "Convert File Retriever",
			wantErr: assert.NoError,
			conf: &retrieverconf.RetrieverConf{
				Kind: "file",
				Path: fixtures.FlagConfigYAMLPath,
			},
			want:     &fileretriever.Retriever{Path: fixtures.FlagConfigYAMLPath},
			wantType: &fileretriever.Retriever{},
		},
		{
			name:    "Convert S3 Retriever",
			wantErr: assert.NoError,
			conf: &retrieverconf.RetrieverConf{
				Kind:   "s3",
				Bucket: myBucketName,
				Item:   fixtures.FlagConfigYAMLPath,
			},
			want: &s3retrieverv2.Retriever{
				Bucket: myBucketName,
				Item:   fixtures.FlagConfigYAMLPath,
			},
			wantType:               &s3retrieverv2.Retriever{},
			skipCompleteValidation: true,
		},
		{
			name:    "Convert S3 Retriever with prefix",
			wantErr: assert.NoError,
			conf: &retrieverconf.RetrieverConf{
				Kind:      "s3",
				Bucket:    myBucketName,
				Prefix:    "flags/",
				Pattern:   "*.yaml",
				Recursive: true,
			},
			want: &s3retrieverv2.Retriever{
				Bucket:    myBucketName,
				Prefix:    "flags/",
				Pattern:   "*.yaml",
				Recursive: true,
			},
			wantType:               &s3retrieverv2.Retriever{},
			skipCompleteValidation: true,
		},
		{
			name:    "Convert HTTP Retriever",
			wantErr: assert.NoError,
			conf: &retrieverconf.RetrieverConf{
				Kind: httpKind,
				URL:  httpsGofeatureflagOrgMy,
			},
			want: &httpretriever.Retriever{
				URL:     httpsGofeatureflagOrgMy,
				Method:  http.MethodGet,
				Body:    "",
				Header:  nil,
				Timeout: 10000000000,
			},
			wantType: &httpretriever.Retriever{},
		},
		{
			name:    "Convert HTTP Retriever with client certificate",
			wantErr: assert.NoError,
			conf: &retrieverconf.RetrieverConf{
				Kind:               httpKind,
				URL:                httpsGofeatureflagOrgMy,
				HTTPClientCertPath: "/certs/client.crt",
				HTTPClientKeyPath:  "/certs/client.key",
				HTTPCACertPath:     "/certs/ca.crt",
			},
			want: &httpretriever.Retriever{
				URL:            httpsGofeatureflagOrgMy,
				Method:         http.MethodGet,
				Body:           "",
				Header:         nil,
				Timeout:        10000000000,
				ClientCertPath: "/certs/client.crt",
				ClientKeyPath:  "/certs/client.key",
				CACertPath:     "/certs/ca.crt",
			},
			wantType: &httpretriever.Retriever{},
		},
		{
			name:    "Convert Google storage Retriever",
			wantErr: assert.NoError,
			conf: &retrieverconf.RetrieverConf{
				Kind:   "googleStorage",
				Bucket: myBucketName,
				Object: fixtures.FlagConfigYAMLPath,
			},
			want: &gcstorageretriever.Retriever{
				Bucket:  myBucketName,
				Object:  fixtures.FlagConfigYAMLPath,
				Options: nil,
			},
			wantType: &gcstorageretriever.Retriever{},
		},
		{
			name:    "Convert unknown Retriever",
			wantErr: assert.Error,
			conf: &retrieverconf.RetrieverConf{
				Kind: "unknown",
			},
		},
		{
			name:    "Convert Bitbucket Retriever default branch",
			wantErr: assert.NoError,
			conf: &retrieverconf.RetrieverConf{
				Kind:           "bitbucket",
				RepositorySlug: fixtures.RepoGoFeatureFlagConfig,
				Path:           fixtures.FlagsConfigGoffYAML,
				AuthToken:      fixtures.BitbucketTokenEnv,
				BaseURL:        fixtures.BitbucketAPIURL,
			},
			want: &bitbucketretriever.Retriever{
				RepositorySlug: fixtures.RepoGoFeatureFlagConfig,
				Branch:         main,
				FilePath:       fixtures.FlagsConfigGoffYAML,
				BitBucketToken: fixtures.BitbucketTokenEnv,
				BaseURL:        fixtures.BitbucketAPIURL,
				Timeout:        10000000000,
			},
			wantType: &bitbucketretriever.Retriever{},
		},
		{
			name:    "Convert Bitbucket Retriever branch specified",
			wantErr: assert.NoError,
			conf: &retrieverconf.RetrieverConf{
				Kind:           "bitbucket",
				Branch:         developBranch,
				RepositorySlug: fixtures.RepoGoFeatureFlagConfig,
				Path:           fixtures.FlagsConfigGoffYAML,
				AuthToken:      fixtures.BitbucketTokenEnv,
				BaseURL:        fixtures.BitbucketAPIURL,
			},
			want: &bitbucketretriever.Retriever{
				RepositorySlug: fixtures.RepoGoFeatureFlagConfig,
				Branch:         developBranch,
				FilePath:       fixtures.FlagsConfigGoffYAML,
				BitBucketToken: fixtures.BitbucketTokenEnv,
				BaseURL:        fixtures.BitbucketAPIURL,
				Timeout:        10000000000,
			},
			wantType: &bitbucketretriever.Retriever{},
		},
		{
			name:    "Convert Postgres Retriever",
			wantErr: assert.NoError,
			conf: &retrieverconf.RetrieverConf{
				Kind:    "postgresql",
				URI:     "postgresql://user:password@localhost:5432/database",
				Table:   fixtures.FlagsDir,
				Columns: map[string]string{"flagset": "settings"},
			},
			want: &postgresqlretriever.Retriever{
				URI:     "postgresql://user:password@localhost:5432/database",
				Table:   fixtures.FlagsDir,
				Columns: map[string]string{"flagset": "settings"},
			},
			wantType: &postgresqlretriever.Retriever{},
		},
	}
}

// redisCases are the cases of the Redis retriever, checked field by field: the options are built from the
// serializable ones.
func redisCases() []initRetrieverCase {
	return []initRetrieverCase{
		{
			name: "Redis with RedisOptions",
			conf: &retrieverconf.RetrieverConf{
				Kind: retrieverconf.RedisRetriever,
				RedisOptions: &retrieverconf.SerializableRedisOptions{
					Addr:     "localhost:6379",
					Password: "secret",
					DB:       1,
				},
				RedisPrefix: test,
			},
			wantErr:  assert.NoError,
			wantType: &redisretriever.Retriever{}, skipCompleteValidation: true,
			check: func(t *testing.T, r retriever.Retriever) {
				t.Helper()

				redisRet, ok := r.(*redisretriever.Retriever)
				require.True(t, ok, expectedRedisretrieverRetriever)
				assert.Equal(t, "localhost:6379", redisRet.Options.Addr)
				assert.Equal(t, "secret", redisRet.Options.Password)
				assert.Equal(t, 1, redisRet.Options.DB)
				assert.Equal(t, test, redisRet.Prefix)
			},
		},
		{
			name: "Redis with SerializableRedisOptions with username",
			conf: &retrieverconf.RetrieverConf{
				Kind: retrieverconf.RedisRetriever,
				RedisOptions: &retrieverconf.SerializableRedisOptions{
					Addr:     "redis.example.com:6380",
					Password: "newsecret",
					DB:       2,
					Username: "admin",
				},
				RedisPrefix: "flags:",
			},
			wantErr:  assert.NoError,
			wantType: &redisretriever.Retriever{}, skipCompleteValidation: true,
			check: func(t *testing.T, r retriever.Retriever) {
				t.Helper()

				redisRet, ok := r.(*redisretriever.Retriever)
				require.True(t, ok, expectedRedisretrieverRetriever)
				assert.Equal(t, "redis.example.com:6380", redisRet.Options.Addr)
				assert.Equal(t, "newsecret", redisRet.Options.Password)
				assert.Equal(t, 2, redisRet.Options.DB)
				assert.Equal(t, "admin", redisRet.Options.Username)
				assert.Equal(t, "flags:", redisRet.Prefix)
			},
		},
		{
			name: "Redis with RedisOptions password",
			conf: &retrieverconf.RetrieverConf{
				Kind: retrieverconf.RedisRetriever,
				RedisOptions: &retrieverconf.SerializableRedisOptions{
					Addr:     "new:6380",
					Password: "new-secret",
				},
				RedisPrefix: test,
			},
			wantErr:  assert.NoError,
			wantType: &redisretriever.Retriever{}, skipCompleteValidation: true,
			check: func(t *testing.T, r retriever.Retriever) {
				t.Helper()

				redisRet, ok := r.(*redisretriever.Retriever)
				require.True(t, ok, expectedRedisretrieverRetriever)
				assert.Equal(t, "new:6380", redisRet.Options.Addr)
				assert.Equal(t, "new-secret", redisRet.Options.Password)
				assert.Equal(t, test, redisRet.Prefix)
			},
		},
		{
			name: "Redis with full SerializableRedisOptions",
			conf: &retrieverconf.RetrieverConf{
				Kind: retrieverconf.RedisRetriever,
				RedisOptions: &retrieverconf.SerializableRedisOptions{
					Addr:                  "redis:6379",
					Password:              "pass",
					DB:                    3,
					MaxRetries:            5,
					DialTimeoutMs:         10000,
					ReadTimeoutMs:         5000,
					PoolSize:              20,
					MinIdleConns:          5,
					ClientName:            "test-client",
					ContextTimeoutEnabled: true,
				},
			},
			wantErr:  assert.NoError,
			wantType: &redisretriever.Retriever{}, skipCompleteValidation: true,
			check: func(t *testing.T, r retriever.Retriever) {
				t.Helper()

				redisRet, ok := r.(*redisretriever.Retriever)
				require.True(t, ok, expectedRedisretrieverRetriever)
				assert.Equal(t, "redis:6379", redisRet.Options.Addr)
				assert.Equal(t, "pass", redisRet.Options.Password)
				assert.Equal(t, 3, redisRet.Options.DB)
				assert.Equal(t, 5, redisRet.Options.MaxRetries)
				assert.Equal(t, 10000*time.Millisecond, redisRet.Options.DialTimeout)
				assert.Equal(t, 5000*time.Millisecond, redisRet.Options.ReadTimeout)
				assert.Equal(t, 20, redisRet.Options.PoolSize)
				assert.Equal(t, 5, redisRet.Options.MinIdleConns)
				assert.Equal(t, "test-client", redisRet.Options.ClientName)
				assert.True(t, redisRet.Options.ContextTimeoutEnabled)
			},
		},
	}
}

// postgresPoolCases are the cases of the pool registry of the PostgreSQL retriever.
func postgresPoolCases() []initRetrieverCase {
	pools := postgresqlretriever.NewPoolRegistry()
	conf := &retrieverconf.RetrieverConf{
		Kind: retrieverconf.PostgreSQLRetriever, URI: "postgres://localhost/db", Table: fixtures.FlagsDir,
	}
	samePools := func(want *postgresqlretriever.PoolRegistry) func(t *testing.T, r retriever.Retriever) {
		return func(t *testing.T, r retriever.Retriever) {
			t.Helper()

			pg, ok := r.(*postgresqlretriever.Retriever)
			require.True(t, ok)
			assert.Same(t, want, pg.Pools)
		}
	}

	return []initRetrieverCase{
		{
			name: "the registry of the caller is shared", conf: conf, wantErr: assert.NoError,
			opts:     []initretriever.Option{initretriever.WithPostgresPools(pools)},
			wantType: &postgresqlretriever.Retriever{}, skipCompleteValidation: true, check: samePools(pools),
		},
		{
			name: "without it the retriever owns its pool", conf: conf, wantErr: assert.NoError,
			wantType: &postgresqlretriever.Retriever{}, skipCompleteValidation: true, check: samePools(nil),
		},
	}
}

// unsupportedCases are the cases of a kind that no retriever has.
func unsupportedCases() []initRetrieverCase {
	return []initRetrieverCase{
		{
			name: "an unknown kind", conf: &retrieverconf.RetrieverConf{Kind: "unknown"},
			wantErr: func(t assert.TestingT, err error, _ ...any) bool {
				return assert.EqualError(t, err, `invalid retriever: kind "unknown" is not supported`)
			},
		},
	}
}

// An S3 retriever reads the default AWS chain, which reads the environment of the process. Not parallel: the rows set
// environment variables.
func TestRetriever_Environment(t *testing.T) {
	tests := []struct {
		conf    *retrieverconf.RetrieverConf
		env     map[string]string
		name    string
		wantErr string
	}{
		{
			name: "an S3 retriever without an AWS configuration",
			conf: &retrieverconf.RetrieverConf{Kind: "s3", Bucket: myBucketName},
			env: map[string]string{
				"AWS_PROFILE": "profile-that-does-not-exist", "AWS_CONFIG_FILE": "{dir}/missing",
				"AWS_SHARED_CREDENTIALS_FILE": "{dir}/missing",
			},
			wantErr: "load AWS default config",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()

			for key, value := range tt.env {
				t.Setenv(key, strings.ReplaceAll(value, "{dir}", dir))
			}

			_, err := initretriever.Retriever(tt.conf)

			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}
