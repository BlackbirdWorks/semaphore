package connection_test

import (
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/secret"
)

var errBundleGone = errors.New("the bundle file is gone")

// bundleFiles is an in-memory file system for CA bundles that counts the reads and can lose its files.
type bundleFiles struct {
	files map[string][]byte
	reads atomic.Int32
	mu    sync.Mutex
}

func newBundleFiles(content []byte) *bundleFiles {
	return &bundleFiles{files: map[string][]byte{testCAPath: content}}
}

func (b *bundleFiles) read(path string) ([]byte, error) {
	b.reads.Add(1)

	b.mu.Lock()
	defer b.mu.Unlock()

	data, ok := b.files[path]
	if !ok {
		return nil, errBundleGone
	}

	return data, nil
}

// set replaces the content of the bundle; nil removes the file.
func (b *bundleFiles) set(data []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if data == nil {
		delete(b.files, testCAPath)

		return
	}

	b.files[testCAPath] = data
}

// headAt sends a HeadObject to the endpoint, whatever the endpoint of the connection.
func headAt(t *testing.T, client *s3.Client, endpoint string) error {
	t.Helper()

	_, err := client.HeadObject(t.Context(), headInputFor(), func(opts *s3.Options) {
		opts.BaseEndpoint = aws.String(endpoint)
	})
	if err != nil {
		return fmt.Errorf("head object: %w", err)
	}

	return nil
}

func headInputFor() *s3.HeadObjectInput {
	return &s3.HeadObjectInput{Bucket: aws.String("b"), Key: aws.String("k")}
}

// TestFactory_CABundleFileTrust uses two servers signed by two CAs that do not trust each other, and real
// TLS requests: a connection trusts the authority of its bundle, and only that one. It fails if the bundle
// were ignored (nothing is reached) or if every authority were trusted (both servers are reached).
func TestFactory_CABundleFileTrust(t *testing.T) {
	t.Parallel()

	caA, caB := newTestCA(t, "CA A"), newTestCA(t, "CA B")
	srvA, srvB := caA.startServer(t, okHandler()), caB.startServer(t, okHandler())

	tests := []struct {
		name           string
		bundle         []byte
		wantObsKind    []string
		wantAUntrusted bool // false: the request succeeds
		wantBUntrusted bool
	}{
		{
			name:           "bundle of A",
			bundle:         caA.pem,
			wantObsKind:    []string{resOK, resError},
			wantAUntrusted: false,
			wantBUntrusted: true,
		},
		{
			name:           "bundle of B",
			bundle:         caB.pem,
			wantObsKind:    []string{resError, resOK},
			wantAUntrusted: true,
			wantBUntrusted: false,
		},
		{
			name:        "both authorities in the bundle",
			bundle:      slices.Concat(caA.pem, caB.pem),
			wantObsKind: []string{resOK, resOK},
		},
		{
			name:           "no bundle: system roots only",
			bundle:         nil,
			wantObsKind:    []string{resError, resError},
			wantAUntrusted: true,
			wantBUntrusted: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rec := &recorder{}
			files := newBundleFiles(tt.bundle)
			fac := connection.New(connection.WithObserver(rec), connection.WithReadFile(files.read))
			require.NoError(t, fac.Set(connC, other(func(spec *connection.S3Spec) {
				spec.Endpoint = srvA.URL
				spec.Retry.MaxAttempts = 1

				if tt.bundle != nil {
					spec.CABundleFile = testCAPath
				}
			})))

			client, err := fac.S3(t.Context(), connC)
			require.NoError(t, err)

			errA, errB := headAt(t, client, srvA.URL), headAt(t, client, srvB.URL)

			for _, check := range []struct {
				err           error
				wantUntrusted bool
			}{{errA, tt.wantAUntrusted}, {errB, tt.wantBUntrusted}} {
				if !check.wantUntrusted {
					require.NoError(t, check.err)
				} else {
					requireUntrustedCertError(t, check.err)
				}
			}

			observed := rec.all()
			got := make([]string, 0, len(observed))

			for _, o := range observed {
				got = append(got, o.Result)
			}

			assert.Equal(t, tt.wantObsKind, got)
		})
	}
}

// TestFactory_CABundleRotation is one stateful scenario (a sequence, not independent cases): the bundle file
// changes from CA A to CA B. Without a reload the existing client keeps trusting A only; after Replace the
// rebuilt client trusts B only. It fails if the lazy build or the transport re-read the file, and if the
// reload kept the old client.
func TestFactory_CABundleRotation(t *testing.T) {
	t.Parallel()

	caA, caB := newTestCA(t, "CA A"), newTestCA(t, "CA B")
	srvA, srvB := caA.startServer(t, okHandler()), caB.startServer(t, okHandler())

	files := newBundleFiles(caA.pem)
	fac := connection.New(connection.WithReadFile(files.read))
	spec := func() *connection.S3Spec {
		return other(func(spec *connection.S3Spec) {
			spec.Endpoint = srvA.URL
			spec.CABundleFile = testCAPath
			spec.Retry.MaxAttempts = 1
		})
	}

	require.NoError(t, fac.Set(connC, spec()))

	before, err := fac.S3(t.Context(), connC)
	require.NoError(t, err)
	require.NoError(t, headAt(t, before, srvA.URL))
	requireUntrustedCertError(t, headAt(t, before, srvB.URL))

	// the file changes, nobody reloads: nothing changes
	files.set(caB.pem)

	same, err := fac.S3(t.Context(), connC)
	require.NoError(t, err)
	assert.Same(t, before, same)
	require.NoError(t, headAt(t, same, srvA.URL))
	requireUntrustedCertError(t, headAt(t, same, srvB.URL))

	// the reload rebuilds the client with the new authority
	require.NoError(t, fac.Replace(map[string]connection.Spec{connC: spec()}))

	after, err := fac.S3(t.Context(), connC)
	require.NoError(t, err)
	assert.NotSame(t, before, after)
	require.NoError(t, headAt(t, after, srvB.URL))
	requireUntrustedCertError(t, headAt(t, after, srvA.URL))
	assert.Equal(t, map[string]int{connC: 2}, fac.Builds())
}

// TestFactory_CABundleIdentity checks that only the certificates of the bundle decide a rebuild, not a key that a
// combined file holds.
func TestFactory_CABundleIdentity(t *testing.T) {
	t.Parallel()

	authority, other := newTestCA(t, "CA"), newTestCA(t, "other CA")

	keyDER, err := x509.MarshalECPrivateKey(authority.key)
	require.NoError(t, err)

	key := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})

	tests := []struct {
		name string
		next []byte
		kept bool
	}{
		{name: "an added key block", next: slices.Concat(authority.pem, key), kept: true},
		{name: "a changed certificate", next: other.pem},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			files := newBundleFiles(authority.pem)
			fac := connection.New(connection.WithReadFile(files.read))
			spec := testS3()
			spec.CABundleFile = testCAPath

			require.NoError(t, fac.Set(connC, spec))

			before, errBefore := fac.S3(t.Context(), connC)
			require.NoError(t, errBefore)

			files.set(tcase.next)
			require.NoError(t, fac.Set(connC, spec))

			after, errAfter := fac.S3(t.Context(), connC)
			require.NoError(t, errAfter)
			assert.Equal(t, tcase.kept, before == after)
		})
	}
}

// TestFactory_CABundleIsReadOnceAtSet is one stateful scenario: the bundle is read once per Set, never by the
// lazy build, even when the file is gone by then; an unreadable file refuses the Set and keeps the client.
func TestFactory_CABundleIsReadOnceAtSet(t *testing.T) {
	t.Parallel()

	authority := newTestCA(t, "CA")
	srv := authority.startServer(t, okHandler())
	files := newBundleFiles(authority.pem)
	rec := &recorder{}
	fac := connection.New(connection.WithReadFile(files.read), connection.WithObserver(rec))
	spec := func() *connection.S3Spec {
		return other(func(spec *connection.S3Spec) {
			spec.Endpoint = srv.URL
			spec.CABundleFile = testCAPath
			spec.Retry.MaxAttempts = 1
		})
	}

	require.NoError(t, fac.Set(connC, spec()))
	assert.Equal(t, int32(1), files.reads.Load(), "one read per Set")

	files.set(nil) // gone before the first use

	client, err := fac.S3(t.Context(), connC)
	require.NoError(t, err)
	require.NoError(t, headObject(t, client))
	assert.Equal(t, int32(1), files.reads.Load(), "the lazy build does not read the file")
	assert.Equal(t, []observation{{connC, opHead, resOK}}, rec.all())

	// same content again: one more read, the client is reused
	files.set(authority.pem)
	require.NoError(t, fac.Set(connC, spec()))
	assert.Equal(t, int32(2), files.reads.Load())
	assert.Equal(t, map[string]int{connC: 1}, fac.Builds())

	again, err := fac.S3(t.Context(), connC)
	require.NoError(t, err)
	assert.Same(t, client, again)

	// an unreadable file refuses the Set and keeps the working client
	files.set(nil)
	require.ErrorIs(t, fac.Set(connC, spec()), connection.ErrInvalidSpec)
	assert.Equal(t, int32(3), files.reads.Load())

	kept, err := fac.S3(t.Context(), connC)
	require.NoError(t, err)
	assert.Same(t, client, kept)
}

func TestFactory_CABundleFileValidation(t *testing.T) {
	t.Parallel()

	good := newTestCA(t, "CA").pem

	tests := []struct {
		files   map[string][]byte
		name    string
		path    string
		wantErr bool
	}{
		{name: "valid bundle", files: map[string][]byte{testCAPath: good}, path: testCAPath},
		{name: "missing file", files: map[string][]byte{}, path: testCAPath, wantErr: true},
		{name: "empty file", files: map[string][]byte{testCAPath: {}}, path: testCAPath, wantErr: true},
		{
			name: "no certificate in the file", files: map[string][]byte{testCAPath: []byte("not pem")},
			path: testCAPath, wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fac := connection.New(connection.WithReadFile(func(path string) ([]byte, error) {
				data, ok := tt.files[path]
				if !ok {
					return nil, os.ErrNotExist
				}

				return data, nil
			}))

			err := fac.Set(connC, other(func(spec *connection.S3Spec) { spec.CABundleFile = tt.path }))

			if !tt.wantErr {
				require.NoError(t, err)
				assert.Equal(t, []string{connC}, fac.Names())

				return
			}

			require.ErrorIs(t, err, connection.ErrInvalidSpec)

			var specErr *connection.SpecError

			require.ErrorAs(t, err, &specErr)
			assert.Equal(t, "caBundleFile", specErr.Field)
			assert.Equal(t, connC, specErr.Connection)
			assert.Empty(t, fac.Names())
		})
	}
}

// sdkEnvironment returns the variables the SDK reads, taken from the environment config source of the pinned
// version (config/env_config.go), plus the service endpoint variables it builds from a service name.
func sdkEnvironment() []string {
	return []string{
		"AWS_ACCESS_KEY", "AWS_ACCESS_KEY_ID", "AWS_ACCOUNT_ID", "AWS_ACCOUNT_ID_ENDPOINT_MODE",
		"AWS_AUTH_SCHEME_PREFERENCE", "AWS_CA_BUNDLE", "AWS_CONFIG_FILE", "AWS_CONTAINER_AUTHORIZATION_TOKEN",
		"AWS_CONTAINER_CREDENTIALS_FULL_URI", "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "AWS_DEFAULT_PROFILE",
		"AWS_DEFAULT_REGION", "AWS_DEFAULTS_MODE", "AWS_DISABLE_CLOCK_SKEW_CORRECTION",
		"AWS_DISABLE_REQUEST_COMPRESSION", "AWS_EC2_METADATA_DISABLED", "AWS_EC2_METADATA_SERVICE_ENDPOINT",
		"AWS_EC2_METADATA_SERVICE_ENDPOINT_MODE", "AWS_EC2_METADATA_V1_DISABLED", "AWS_ENABLE_ENDPOINT_DISCOVERY",
		"AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL_STS", "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS",
		"AWS_MAX_ATTEMPTS", "AWS_PROFILE", "AWS_REGION", "AWS_REQUEST_CHECKSUM_CALCULATION",
		"AWS_REQUEST_MIN_COMPRESSION_SIZE_BYTES", "AWS_RESPONSE_CHECKSUM_VALIDATION", "AWS_RESTRICT_FILE_PERMISSIONS",
		"AWS_RETRY_MODE", "AWS_ROLE_ARN", "AWS_ROLE_SESSION_NAME", "AWS_S3_DISABLE_EXPRESS_SESSION_AUTH",
		"AWS_S3_DISABLE_MULTIREGION_ACCESS_POINTS", "AWS_S3_USE_ARN_REGION", "AWS_SDK_UA_APP_ID",
		"AWS_SECRET_ACCESS_KEY", "AWS_SECRET_KEY", "AWS_SESSION_TOKEN", "AWS_SHARED_CREDENTIALS_FILE",
		"AWS_USE_DUALSTACK_ENDPOINT", "AWS_USE_FIPS_ENDPOINT", "AWS_WEB_IDENTITY_TOKEN_FILE",
	}
}

// hermeticAWSEnvironment gives a serial test an AWS environment that holds nothing of the machine: every
// variable the SDK reads, and every other AWS_* variable of the process, is unset for the test; the shared
// config and credentials files are empty files; the instance metadata service is disabled. The test then sets
// only what its cases need. The SDK reads the real process environment, which is why these tests cannot be
// parallel (t.Setenv); that is the documented exception to the parallel rule of this package.
func hermeticAWSEnvironment(t *testing.T) {
	t.Helper()

	names := sdkEnvironment()

	for _, kv := range os.Environ() {
		if name, _, _ := strings.Cut(kv, "="); strings.HasPrefix(name, "AWS_") {
			names = append(names, name)
		}
	}

	for _, name := range names {
		t.Setenv(name, "") // registers the restore of the previous value
		require.NoError(t, os.Unsetenv(name))
	}

	dir := t.TempDir()
	config, credentials := filepath.Join(dir, "config"), filepath.Join(dir, "credentials")
	require.NoError(t, os.WriteFile(config, nil, 0o600))
	require.NoError(t, os.WriteFile(credentials, nil, 0o600))

	t.Setenv("AWS_CONFIG_FILE", config)
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", credentials)
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
}

// TestFactory_ConnectionsIgnoreTheProcessEnvironment runs each credentials type against a hostile process
// environment (region, endpoints, defaults mode, a CA bundle, and a missing profile for the types that do not
// read the chain) and checks, on the signed request, that region, endpoint and key come from the spec, and
// from the environment only for the chain. It is serial: see [hermeticAWSEnvironment].
func TestFactory_ConnectionsIgnoreTheProcessEnvironment(t *testing.T) {
	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("jwt"), 0o600))

	tests := []struct {
		env          map[string]string // set on top of the hostile base, for this case only
		name         string
		stsResponse  string
		wantKeyID    string // key id that signs the S3 request
		wantSTSSigns string // key id that signs the STS request, when there is one
		creds        connection.Credentials
	}{
		{
			name:      "chain uses the environment credentials only",
			creds:     connection.Credentials{},
			wantKeyID: keyChain,
		},
		{
			name: "static ignores a missing profile and the environment keys",
			env:  map[string]string{envProfile: missingProfile},
			creds: connection.Credentials{
				Type:            connection.CredentialsStatic,
				AccessKeyID:     secret.New(testsecret.Decode("QUtJRFNQRUM=")),
				SecretAccessKey: secret.New(testsecret.Decode("c3BlYw==")),
			},
			wantKeyID: "AKIDSPEC",
		},
		{
			name: "assumeRole without keys takes the chain as its source",
			creds: connection.Credentials{
				Type: connection.CredentialsAssumeRole, RoleARN: testRoleARN, STSEndpoint: testSTSEndpoint,
			},
			stsResponse:  assumeRoleXML(),
			wantKeyID:    roleKeyID(),
			wantSTSSigns: keyChain,
		},
		{
			name: nameWebIdentity,
			env:  map[string]string{envProfile: missingProfile},
			creds: connection.Credentials{
				Type: connection.CredentialsWebIdentity, RoleARN: testRoleARN, TokenFile: tokenFile,
				STSEndpoint: testSTSEndpoint,
			},
			stsResponse: webIdentityXML,
			wantKeyID:   "ASIAWEB",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			hermeticAWSEnvironment(t)

			caFile := filepath.Join(t.TempDir(), "ca.pem")
			require.NoError(t, os.WriteFile(caFile, newTestCA(t, "env").pem, 0o600))

			base := map[string]string{
				"AWS_REGION": "ap-south-1", "AWS_DEFAULT_REGION": "ap-south-1",
				"AWS_ENDPOINT_URL": "http://hostile.test", "AWS_ENDPOINT_URL_S3": "http://hostile-s3.test",
				"AWS_ENDPOINT_URL_STS": "http://hostile-sts.test", envDefaultsMode: "standard",
				"AWS_CA_BUNDLE": caFile, "AWS_ACCESS_KEY_ID": keyChain,
				"AWS_SECRET_ACCESS_KEY": testsecret.Decode("Y2hhaW4tc2VjcmV0"),
			}
			for key, value := range base {
				t.Setenv(key, value)
			}

			for key, value := range tt.env {
				t.Setenv(key, value)
			}

			var s3Req, stsReq *http.Request

			transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
				body := ""

				if req.URL.Host == hostSTS {
					stsReq = req
					body = tt.stsResponse
				} else {
					s3Req = req
				}

				return &http.Response{
					StatusCode: http.StatusOK, Header: http.Header{headerType: {contentXML}},
					Body: io.NopCloser(strings.NewReader(body)), Request: req,
				}, nil
			})

			fac := connection.New(connection.WithRoundTripper(transport))
			require.NoError(t, fac.Set("a", other(func(spec *connection.S3Spec) {
				spec.Region = "eu-central-1"
				spec.Credentials = tt.creds
			})))

			client, err := fac.S3(t.Context(), "a")
			require.NoError(t, err)
			require.NoError(t, headObject(t, client))

			require.NotNil(t, s3Req)
			assert.Equal(t, "s3.test", s3Req.URL.Host)
			assert.Contains(t, s3Req.Header.Get("Authorization"), "Credential="+tt.wantKeyID+"/")
			assert.Contains(t, s3Req.Header.Get("Authorization"), "/eu-central-1/s3/")

			if tt.wantSTSSigns != "" {
				require.NotNil(t, stsReq)
				assert.Contains(t, stsReq.Header.Get("Authorization"), "Credential="+tt.wantSTSSigns+"/")
			}

			cfg, err := fac.AWSConfig(t.Context(), "a")
			require.NoError(t, err)
			assert.Equal(t, "eu-central-1", cfg.Region)
			assert.Equal(t, "http://s3.test", aws.ToString(cfg.BaseEndpoint))
		})
	}
}

// TestFactory_ChainNeedsAValidProcessEnvironment documents a limit: the SDK validates every AWS_* variable
// when it loads the credentials chain, and no load option skips that. A valid unrelated setting is harmless; an
// invalid one fails the chain connections (and only them) with an error that names the connection and says why.
// It is serial: see [hermeticAWSEnvironment].
func TestFactory_ChainNeedsAValidProcessEnvironment(t *testing.T) {
	tests := []struct {
		name    string
		key     string
		value   string
		wantErr bool
	}{
		{name: "valid defaults mode", key: envDefaultsMode, value: "standard"},
		{name: "invalid defaults mode", key: envDefaultsMode, value: valBogus, wantErr: true},
		{name: "invalid request checksum", key: "AWS_REQUEST_CHECKSUM_CALCULATION", value: valBogus, wantErr: true},
		{name: "invalid max attempts", key: "AWS_MAX_ATTEMPTS", value: "not-a-number", wantErr: true},
		{name: "missing profile", key: envProfile, value: missingProfile, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			hermeticAWSEnvironment(t)

			t.Setenv("AWS_ACCESS_KEY_ID", keyChain)
			t.Setenv("AWS_SECRET_ACCESS_KEY", testsecret.Decode("Y2hhaW4tc2VjcmV0"))
			t.Setenv(tt.key, tt.value)

			transport := newScripted(step{status: http.StatusOK})
			fac := connection.New(connection.WithRoundTripper(transport))
			require.NoError(t, fac.Set("broken", other(func(spec *connection.S3Spec) {
				spec.Credentials = connection.Credentials{}
			})))

			client, err := fac.S3(t.Context(), "broken")
			if tt.wantErr {
				require.Error(t, err)
				assert.Contains(t, err.Error(), `connection "broken"`)
				assert.Contains(t, err.Error(), "process AWS environment or shared config is invalid")
				assert.Contains(t, err.Error(), tt.value)
				assert.Equal(t, 0, transport.count())
				assert.Empty(t, fac.Builds())

				return
			}

			require.NoError(t, err)
			require.NoError(t, headObject(t, client))
			require.Equal(t, 1, transport.count())
			assert.Contains(
				t,
				transport.requests[0].Header.Get("Authorization"),
				"Credential="+testsecret.Decode("QUtJRENIQUlOLw=="),
			)
		})
	}
}

// TestFactory_DataPlaneIgnoresTheEnvironmentCABundle uses real TLS through the transport the factory builds,
// against a server signed by CA A, with a hostile AWS_CA_BUNDLE in the process environment. The environment
// bundle is never trusted by the data plane, only the CABundleFile of the spec is (the STS calls of assumeRole are
// covered by TestFactory_AssumeRoleHops). For a chain connection the SDK reads AWS_CA_BUNDLE too, for
// its own credential lookups, and refuses a bundle without certificates. It is serial: see
// [hermeticAWSEnvironment].
func TestFactory_DataPlaneIgnoresTheEnvironmentCABundle(t *testing.T) {
	staticCreds := connection.Credentials{
		Type: connection.CredentialsStatic, AccessKeyID: secret.New(testsecret.Decode("QUtJRFNQRUM=")),
		SecretAccessKey: secret.New(testsecret.Decode("c3BlYw==")),
	}
	tests := []struct {
		name          string
		creds         connection.Credentials
		envBundle     string // "a", "b" or bundleGarbage: the content of AWS_CA_BUNDLE
		wantBuildErr  string // on the build of the client
		specBundle    string // the CA of the spec bundle: "a", "b" or empty for none
		wantUntrusted bool
	}{
		{
			name:          "static, environment bundle A is not trusted",
			creds:         staticCreds,
			envBundle:     "a",
			wantUntrusted: true,
		},
		{
			name:       "static, spec bundle A, environment garbage",
			creds:      staticCreds,
			envBundle:  bundleGarbage,
			specBundle: "a",
		},
		{name: "static, spec bundle A, environment bundle B", creds: staticCreds, envBundle: "b", specBundle: "a"},
		{
			name:          "static, spec bundle B, environment bundle A: the environment is not merged or substituted",
			creds:         staticCreds,
			envBundle:     "a",
			specBundle:    "b",
			wantUntrusted: true,
		},
		{
			name:          "chain, environment bundle A is not trusted",
			creds:         connection.Credentials{},
			envBundle:     "a",
			wantUntrusted: true,
		},
		{
			name:       "chain, spec bundle A, environment bundle B",
			creds:      connection.Credentials{},
			envBundle:  "b",
			specBundle: "a",
		},
		{
			name: "chain, the SDK refuses a garbage environment bundle", creds: connection.Credentials{},
			envBundle: bundleGarbage, specBundle: "a", wantBuildErr: "credentials chain cannot be loaded",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			hermeticAWSEnvironment(t)

			caA, caB := newTestCA(t, "CA A"), newTestCA(t, "CA B")
			srv := caA.startServer(t, okHandler())

			dir := t.TempDir()
			bundles := map[string][]byte{"a": caA.pem, "b": caB.pem, bundleGarbage: []byte("not a certificate")}
			envFile, specFile := filepath.Join(dir, "env.pem"), filepath.Join(dir, "spec.pem")
			require.NoError(t, os.WriteFile(envFile, bundles[tt.envBundle], 0o600))
			require.NoError(t, os.WriteFile(specFile, bundles[tt.specBundle], 0o600))

			t.Setenv("AWS_CA_BUNDLE", envFile)
			t.Setenv("AWS_ACCESS_KEY_ID", keyChain)
			t.Setenv("AWS_SECRET_ACCESS_KEY", testsecret.Decode("Y2hhaW4tc2VjcmV0"))

			fac := connection.New()
			require.NoError(t, fac.Set(connC, other(func(spec *connection.S3Spec) {
				spec.Endpoint = srv.URL
				spec.Credentials = tt.creds
				spec.Retry.MaxAttempts = 1

				if tt.specBundle != "" {
					spec.CABundleFile = specFile
				}
			})))

			client, err := fac.S3(t.Context(), connC)
			if tt.wantBuildErr != "" {
				require.ErrorContains(t, err, tt.wantBuildErr)

				return
			}

			require.NoError(t, err)

			err = headObject(t, client)
			if !tt.wantUntrusted {
				require.NoError(t, err)

				return
			}

			requireUntrustedCertError(t, err)
		})
	}
}

// writeHopBundles writes the CA bundle of the spec (bundle: hopSTS, hopS3, "both" or "none") and the one of the hostile
// AWS_CA_BUNDLE (envBundle: hopSTS, hopS3 or garbage), and returns the files of the first and of the second.
func writeHopBundles(t *testing.T, caSTS, caS3 *testCA, bundle, envBundle string) (string, string) {
	t.Helper()

	bundles := map[string][]byte{
		hopSTS: caSTS.pem, hopS3: caS3.pem, "both": slices.Concat(caSTS.pem, caS3.pem),
	}
	dir := t.TempDir()
	specFile, envFile := filepath.Join(dir, "spec.pem"), filepath.Join(dir, "env.pem")
	require.NoError(t, os.WriteFile(specFile, bundles[bundle], 0o600))

	envContent := []byte("not a certificate")

	switch envBundle {
	case hopSTS:
		envContent = caSTS.pem
	case hopS3:
		envContent = caS3.pem
	}

	require.NoError(t, os.WriteFile(envFile, envContent, 0o600))

	return specFile, envFile
}

// TestFactory_AssumeRoleHops separates the two hops of an assumeRole connection, each against its own TLS
// server that counts the requests it completed and the TLS handshakes it refused: the STS call, then the S3
// request. Each case says which hop failed, so a failure of the S3 hop cannot pass for a failure of the STS one.
// It is serial: see [hermeticAWSEnvironment].
func TestFactory_AssumeRoleHops(t *testing.T) {
	tests := []struct {
		name           string
		bundle         string // the CAs of the spec bundle: hopSTS, hopS3, "both" or "none"
		envBundle      string // the CA of the hostile AWS_CA_BUNDLE: hopSTS or garbage
		wantFailingHop string // hopSTS, hopS3, or "" when both succeed
		wantSTSRequest int32
		wantS3Requests int32
		wantSTSRefused bool // the STS server refused at least one handshake
		wantS3Refused  bool
	}{
		{
			name: "no bundle: the environment CA of STS is not trusted", bundle: "none", envBundle: hopSTS,
			wantFailingHop: hopSTS, wantSTSRequest: 0, wantS3Requests: 0, wantSTSRefused: true,
		},
		{
			name: "bundle of STS only: STS answers, S3 is refused", bundle: hopSTS, envBundle: bundleGarbage,
			wantFailingHop: hopS3, wantSTSRequest: 1, wantS3Requests: 0, wantS3Refused: true,
		},
		{
			name: "bundle of S3 only: STS is refused first", bundle: hopS3, envBundle: bundleGarbage,
			wantFailingHop: hopSTS, wantSTSRequest: 0, wantS3Requests: 0, wantSTSRefused: true,
		},
		{
			name:   "bundle of S3 only, environment CA of STS: the environment is not merged",
			bundle: hopS3, envBundle: hopSTS, wantFailingHop: hopSTS, wantSTSRequest: 0, wantS3Requests: 0,
			wantSTSRefused: true,
		},
		{
			name:   "bundle of STS only, environment CA of S3: the environment is not merged",
			bundle: hopSTS, envBundle: hopS3, wantFailingHop: hopS3, wantSTSRequest: 1, wantS3Requests: 0,
			wantS3Refused: true,
		},
		{
			name: "bundle of both: both hops succeed", bundle: "both", envBundle: bundleGarbage,
			wantFailingHop: "", wantSTSRequest: 1, wantS3Requests: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			hermeticAWSEnvironment(t)

			caSTS, caS3 := newTestCA(t, "CA STS"), newTestCA(t, "CA S3")

			sts := caSTS.startCounting(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set(headerType, contentXML)
				//nolint:errcheck // best-effort write in test handler or fake
				_, _ = io.WriteString(w, assumeRoleXML())
			}))
			s3srv := caS3.startCounting(t, okHandler())

			specFile, envFile := writeHopBundles(t, caSTS, caS3, tt.bundle, tt.envBundle)

			t.Setenv("AWS_CA_BUNDLE", envFile)

			fac := connection.New()
			require.NoError(t, fac.Set(connC, other(func(spec *connection.S3Spec) {
				spec.Endpoint = s3srv.URL
				spec.Retry.MaxAttempts = 1
				spec.Credentials = connection.Credentials{
					Type:        connection.CredentialsAssumeRole,
					RoleARN:     testRoleARN,
					STSEndpoint: sts.URL,
					AccessKeyID: secret.New(
						testsecret.Decode("QUtJRFNSQw=="),
					),
					SecretAccessKey: secret.New(testsecret.Decode("c3Jj")),
				}

				if tt.bundle != "none" {
					spec.CABundleFile = specFile
				}
			})))

			client, err := fac.S3(t.Context(), connC)
			require.NoError(t, err)

			err = headObject(t, client)
			if tt.wantFailingHop == "" {
				require.NoError(t, err)
			} else {
				requireUntrustedCertError(t, err)
			}

			// the STS call comes first: if it completed no request, it is the hop that failed
			failingHop := ""

			switch {
			case err == nil:
			case sts.requests.Load() == 0:
				failingHop = hopSTS
			default:
				failingHop = hopS3
			}

			assert.Equal(t, tt.wantFailingHop, failingHop)
			assert.Equal(t, tt.wantSTSRequest, sts.requests.Load(), "requests completed by STS")
			assert.Equal(t, tt.wantS3Requests, s3srv.requests.Load(), "requests completed by S3")

			// the server logs a refused handshake after the client gave up: wait for the log, not for a delay
			for name, check := range map[string]struct {
				srv  *countingServer
				want bool
			}{hopSTS: {sts, tt.wantSTSRefused}, hopS3: {s3srv, tt.wantS3Refused}} {
				if check.want {
					require.Eventually(t, func() bool { return check.srv.refused.Load() > 0 },
						10*time.Second, 5*time.Millisecond, "%s refused no handshake", name)
				} else {
					assert.Equal(t, int32(0), check.srv.refused.Load(), "%s refused a handshake", name)
				}
			}
		})
	}
}
