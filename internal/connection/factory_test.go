package connection_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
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

const (
	webIdentityXML = `<AssumeRoleWithWebIdentityResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">` +
		`<AssumeRoleWithWebIdentityResult><Credentials><AccessKeyId>ASIAWEB</AccessKeyId>` +
		`<SecretAccessKey>web-secret</SecretAccessKey><SessionToken>web-token</SessionToken>` +
		`<Expiration>2099-01-01T00:00:00Z</Expiration></Credentials></AssumeRoleWithWebIdentityResult>` +
		`</AssumeRoleWithWebIdentityResponse>`
)

var (
	errNoNetwork = errors.New("no network in this test")
	errNilClient = errors.New("no client and no error")
)

// idleCloser is a transport that counts the CloseIdleConnections calls: the factory calls it when it drops or
// replaces the client it built on the transport.
type idleCloser struct {
	closed atomic.Int32
}

// reentrantHandler is a slog handler that calls back into the factory, as a handler that logs through the
// connection layer would.
type reentrantHandler struct {
	call  func()
	calls atomic.Int32
}

type observerFunc func(conn, operation, result string)

// errBox lets an [atomic.Value] hold a nil error.
type errBox struct{ err error }

func other(mut func(*connection.S3Spec)) *connection.S3Spec {
	spec := *testS3()
	mut(&spec)

	return &spec
}

func TestFactory_OneClientPerConnection(t *testing.T) {
	t.Parallel()

	tests := []struct {
		specs      map[string]connection.Spec
		wantBuilds map[string]int
		name       string
		ask        []string
		wantSame   bool
	}{
		{
			name:       "many callers of one connection share one client",
			specs:      map[string]connection.Spec{"a": testS3()},
			ask:        []string{"a", "a", "a", "a"},
			wantSame:   true,
			wantBuilds: map[string]int{"a": 1},
		},
		{
			name:       "two connections build two clients",
			specs:      map[string]connection.Spec{"a": testS3(), "b": testS3()},
			ask:        []string{"a", "b"},
			wantSame:   false,
			wantBuilds: map[string]int{"a": 1, "b": 1},
		},
		{
			name:       "a connection nobody asked for builds nothing",
			specs:      map[string]connection.Spec{"a": testS3(), "b": testS3()},
			ask:        []string{"a"},
			wantSame:   true,
			wantBuilds: map[string]int{"a": 1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fac := connection.New()
			require.NoError(t, fac.Replace(tt.specs))

			clients := make([]any, 0, len(tt.ask))

			for _, name := range tt.ask {
				c, err := fac.S3(t.Context(), name)
				require.NoError(t, err)

				clients = append(clients, c)
			}

			same := true

			for _, c := range clients {
				if c != clients[0] {
					same = false
				}
			}

			assert.Equal(t, tt.wantSame, same)
			assert.Equal(t, tt.wantBuilds, fac.Builds())
		})
	}
}

func TestFactory_AWSConfigAndS3ShareTheBuild(t *testing.T) {
	t.Parallel()

	fac := connection.New()
	require.NoError(t, fac.Set("a", testS3()))

	cfg, err := fac.AWSConfig(t.Context(), "a")
	require.NoError(t, err)
	_, err = fac.S3(t.Context(), "a")
	require.NoError(t, err)
	cfg2, err := fac.AWSConfig(t.Context(), "a")
	require.NoError(t, err)

	assert.Equal(t, map[string]int{"a": 1}, fac.Builds())
	assert.Equal(t, "us-east-1", cfg.Region)
	assert.Equal(t, cfg.Region, cfg2.Region)
}

func TestFactory_ConcurrentS3BuildsOnce(t *testing.T) {
	t.Parallel()

	const callers = 64

	fac := connection.New()
	require.NoError(t, fac.Set("a", testS3()))

	var wg sync.WaitGroup

	results := make([]any, callers)
	errs := make([]error, callers)
	start := make(chan struct{})

	for i := range callers {
		wg.Go(func() {
			<-start

			results[i], errs[i] = fac.S3(t.Context(), "a")
		})
	}

	close(start)
	wg.Wait()

	for i := range callers {
		require.NoError(t, errs[i])
		assert.Same(t, results[0], results[i])
	}

	assert.Equal(t, map[string]int{"a": 1}, fac.Builds())
}

func TestFactory_Reload(t *testing.T) {
	t.Parallel()

	tests := []struct {
		before     map[string]connection.Spec
		after      map[string]connection.Spec
		wantReused map[string]bool
		wantBuilds map[string]int
		name       string
		wantGone   []string
	}{
		{
			name:       "unchanged is reused",
			before:     map[string]connection.Spec{"a": testS3()},
			after:      map[string]connection.Spec{"a": testS3()},
			wantReused: map[string]bool{"a": true},
			wantBuilds: map[string]int{"a": 1},
		},
		{
			name:   "changed endpoint is rebuilt, unchanged neighbour is reused",
			before: map[string]connection.Spec{"a": testS3(), "b": testS3()},
			after: map[string]connection.Spec{
				"a": other(func(spec *connection.S3Spec) { spec.Endpoint = "http://other.test" }),
				"b": testS3(),
			},
			wantReused: map[string]bool{"a": false, "b": true},
			wantBuilds: map[string]int{"a": 2, "b": 1},
		},
		{
			name:   "changed secret is rebuilt",
			before: map[string]connection.Spec{"a": testS3()},
			after: map[string]connection.Spec{
				"a": other(
					func(spec *connection.S3Spec) {
						spec.Credentials.SecretAccessKey = secret.New(testsecret.Decode("cm90YXRlZA=="))
					},
				),
			},
			wantReused: map[string]bool{"a": false},
			wantBuilds: map[string]int{"a": 2},
		},
		{
			name:       "removed is dropped",
			before:     map[string]connection.Spec{"a": testS3(), "b": testS3()},
			after:      map[string]connection.Spec{"a": testS3()},
			wantReused: map[string]bool{"a": true},
			wantGone:   []string{"b"},
			wantBuilds: map[string]int{"a": 1, "b": 1},
		},
		{
			name:       "added is available",
			before:     map[string]connection.Spec{"a": testS3()},
			after:      map[string]connection.Spec{"a": testS3(), "c": testS3()},
			wantReused: map[string]bool{"a": true, "c": false},
			wantBuilds: map[string]int{"a": 1, "c": 1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fac := connection.New()
			require.NoError(t, fac.Replace(tt.before))

			old := map[string]any{}

			for name := range tt.before {
				c, err := fac.S3(t.Context(), name)
				require.NoError(t, err)

				old[name] = c
			}

			require.NoError(t, fac.Replace(tt.after))

			for name, wantReused := range tt.wantReused {
				c, err := fac.S3(t.Context(), name)
				require.NoError(t, err)

				prev, had := old[name]
				assert.Equal(t, wantReused, had && prev == any(c), name)
			}

			for _, name := range tt.wantGone {
				_, err := fac.S3(t.Context(), name)
				require.ErrorIs(t, err, connection.ErrUnknownConnection)
			}

			assert.Equal(t, tt.wantBuilds, fac.Builds())
		})
	}
}

func TestFactory_SetKeepsClientWhenIdentityIsUnchanged(t *testing.T) {
	t.Parallel()

	fac := connection.New()
	require.NoError(t, fac.Set("a", testS3()))

	first, err := fac.S3(t.Context(), "a")
	require.NoError(t, err)

	require.NoError(t, fac.Set("a", testS3()))

	second, err := fac.S3(t.Context(), "a")
	require.NoError(t, err)

	assert.Same(t, first, second)

	fac.Remove("a")
	fac.Remove("never-there")
	assert.Empty(t, fac.Names())
}

func TestFactory_InvalidReplaceChangesNothing(t *testing.T) {
	t.Parallel()

	fac := connection.New()
	require.NoError(t, fac.Replace(map[string]connection.Spec{"a": testS3()}))

	err := fac.Replace(map[string]connection.Spec{
		"b": testS3(),
		"c": other(func(spec *connection.S3Spec) { spec.RequestChecksumCalculation = "sometimes" }),
	})
	require.ErrorIs(t, err, connection.ErrInvalidSpec)

	var se *connection.SpecError

	require.ErrorAs(t, err, &se)
	assert.Equal(t, "c", se.Connection)
	assert.Equal(t, "requestChecksumCalculation", se.Field)
	assert.Equal(t, []string{"a"}, fac.Names())
}

func TestFactory_Errors(t *testing.T) {
	t.Parallel()

	fac := connection.New()
	require.NoError(t, fac.Set("queue", &connection.AWSSpec{Type: connection.KindSQS, Common: testS3().Common}))

	t.Run("unknown connection from S3", func(t *testing.T) {
		t.Parallel()

		_, err := fac.S3(t.Context(), "nope")
		require.ErrorIs(t, err, connection.ErrUnknownConnection)

		var ue *connection.UnknownConnectionError

		require.ErrorAs(t, err, &ue)
		assert.Equal(t, "nope", ue.Name)
		assert.Equal(t, `unknown connection "nope"`, err.Error())
	})

	t.Run("unknown connection from AWSConfig", func(t *testing.T) {
		t.Parallel()

		_, err := fac.AWSConfig(t.Context(), "nope")
		require.ErrorIs(t, err, connection.ErrUnknownConnection)
	})

	t.Run("S3 client of a non S3 connection", func(t *testing.T) {
		t.Parallel()

		_, err := fac.S3(t.Context(), "queue")
		require.ErrorIs(t, err, connection.ErrWrongKind)

		var ke *connection.KindError

		require.ErrorAs(t, err, &ke)
		assert.Equal(t, "sqs", ke.Got)
		assert.Equal(t, "s3", ke.Want)
	})

	t.Run("nil spec", func(t *testing.T) {
		t.Parallel()

		require.ErrorIs(t, connection.New().Set("a", nil), connection.ErrInvalidSpec)
	})
}

func TestSpec_Validate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		spec      connection.Spec
		wantField string // empty: valid
	}{
		{"valid s3", testS3(), ""},
		{"valid aws", &connection.AWSSpec{Type: connection.KindKinesis, Common: testS3().Common}, ""},
		{"s3 region is required", other(func(spec *connection.S3Spec) { spec.Region = "" }), fieldRegion},
		{"aws region is required", &connection.AWSSpec{Type: connection.KindSQS}, fieldRegion},
		{"assumeRole with source key pair", other(func(spec *connection.S3Spec) {
			spec.Credentials = connection.Credentials{
				Type:            connection.CredentialsAssumeRole,
				RoleARN:         testRoleARN,
				AccessKeyID:     secret.New("a"),
				SecretAccessKey: secret.New("b"),
			}
		}), ""},
		{"assumeRole on the chain", other(func(spec *connection.S3Spec) {
			spec.Credentials = connection.Credentials{Type: connection.CredentialsAssumeRole, RoleARN: testRoleARN}
		}), ""},
		{"assumeRole with only an access key", other(func(spec *connection.S3Spec) {
			spec.Credentials = connection.Credentials{
				Type: connection.CredentialsAssumeRole, RoleARN: testRoleARN, AccessKeyID: secret.New("a"),
			}
		}), fieldCreds},
		{"assumeRole with only a secret key", other(func(spec *connection.S3Spec) {
			spec.Credentials = connection.Credentials{
				Type:            connection.CredentialsAssumeRole,
				RoleARN:         testRoleARN,
				SecretAccessKey: secret.New("b"),
			}
		}), fieldCreds},
		{"assumeRole with only a session token", other(func(spec *connection.S3Spec) {
			spec.Credentials = connection.Credentials{
				Type: connection.CredentialsAssumeRole, RoleARN: testRoleARN, SessionToken: secret.New("t"),
			}
		}), fieldCreds},
		{"kind is required", &connection.AWSSpec{}, "type"},
		{"bad endpoint", other(func(spec *connection.S3Spec) { spec.Endpoint = "localhost:4566" }), "endpoint"},
		{"negative timeout", other(func(spec *connection.S3Spec) { spec.RequestTimeout = -time.Second }), "timeouts"},
		{"negative retry", other(func(spec *connection.S3Spec) { spec.Retry.MaxAttempts = -1 }), "retry"},
		{
			"bad checksum request",
			other(func(spec *connection.S3Spec) { spec.RequestChecksumCalculation = "x" }),
			"requestChecksumCalculation",
		},
		{
			"bad checksum response",
			other(func(spec *connection.S3Spec) { spec.ResponseChecksumValidation = "x" }),
			"responseChecksumValidation",
		},
		{
			"unknown credentials type",
			other(func(spec *connection.S3Spec) { spec.Credentials.Type = "magic" }),
			"credentials.type",
		},
		{"static without keys", other(func(spec *connection.S3Spec) {
			spec.Credentials = connection.Credentials{Type: connection.CredentialsStatic}
		}), fieldCreds},
		{"assumeRole without arn", other(func(spec *connection.S3Spec) {
			spec.Credentials = connection.Credentials{Type: connection.CredentialsAssumeRole}
		}), fieldCreds},
		{"webIdentity without token file", other(func(spec *connection.S3Spec) {
			spec.Credentials = connection.Credentials{Type: connection.CredentialsWebIdentity, RoleARN: testRoleARN}
		}), fieldCreds},
		{"bad sts endpoint", other(func(spec *connection.S3Spec) {
			spec.Credentials = connection.Credentials{
				Type:        connection.CredentialsAssumeRole,
				RoleARN:     testRoleARN,
				STSEndpoint: "sts",
			}
		}), "credentials.stsEndpoint"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := tt.spec.Validate()
			if tt.wantField == "" {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, connection.ErrInvalidSpec)

			var se *connection.SpecError

			require.ErrorAs(t, err, &se)
			assert.Equal(t, tt.wantField, se.Field)
		})
	}
}

func TestSpec_Kind(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "s3", testS3().Kind())

	redshift := &connection.AWSSpec{Type: connection.KindRedshift}
	assert.Equal(t, "redshift", redshift.Kind())
}

func TestFactory_ChecksumOptionResolution(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		request      connection.ChecksumMode
		response     connection.ChecksumMode
		wantRequest  aws.RequestChecksumCalculation
		wantResponse aws.ResponseChecksumValidation
		wantErr      bool
	}{
		{
			"unset keeps the SDK default",
			"",
			"",
			aws.RequestChecksumCalculationWhenSupported,
			aws.ResponseChecksumValidationWhenSupported,
			false,
		},
		{
			"request whenRequired",
			connection.ChecksumWhenRequired,
			"",
			aws.RequestChecksumCalculationWhenRequired,
			aws.ResponseChecksumValidationWhenSupported,
			false,
		},
		{
			"response whenRequired",
			"",
			connection.ChecksumWhenRequired,
			aws.RequestChecksumCalculationWhenSupported,
			aws.ResponseChecksumValidationWhenRequired,
			false,
		},
		{
			"both whenRequired",
			connection.ChecksumWhenRequired,
			connection.ChecksumWhenRequired,
			aws.RequestChecksumCalculationWhenRequired,
			aws.ResponseChecksumValidationWhenRequired,
			false,
		},
		{
			"both whenSupported",
			connection.ChecksumWhenSupported,
			connection.ChecksumWhenSupported,
			aws.RequestChecksumCalculationWhenSupported,
			aws.ResponseChecksumValidationWhenSupported,
			false,
		},
		{"invalid request", "always", "", 0, 0, true},
		{"invalid response", "", "never", 0, 0, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fac := connection.New()

			err := fac.Set("a", other(func(spec *connection.S3Spec) {
				spec.RequestChecksumCalculation = tt.request
				spec.ResponseChecksumValidation = tt.response
			}))
			if tt.wantErr {
				require.ErrorIs(t, err, connection.ErrInvalidSpec)

				return
			}

			require.NoError(t, err)

			cfg, err := fac.AWSConfig(t.Context(), "a")
			require.NoError(t, err)
			assert.Equal(t, tt.wantRequest, cfg.RequestChecksumCalculation)
			assert.Equal(t, tt.wantResponse, cfg.ResponseChecksumValidation)
		})
	}
}

func TestFactory_EndpointAndRegionPerConnection(t *testing.T) {
	t.Parallel()

	fac := connection.New()
	require.NoError(t, fac.Replace(map[string]connection.Spec{
		"eu": other(func(spec *connection.S3Spec) { spec.Region = testRegionEU; spec.Endpoint = "http://eu.test" }),
		"us": other(func(spec *connection.S3Spec) { spec.Region = "us-west-2"; spec.Endpoint = "http://us.test" }),
	}))

	for name, want := range map[string][2]string{
		"eu": {testRegionEU, "http://eu.test"},
		"us": {"us-west-2", "http://us.test"},
	} {
		cfg, err := fac.AWSConfig(t.Context(), name)
		require.NoError(t, err)
		assert.Equal(t, want[0], cfg.Region, name)
		assert.Equal(t, want[1], aws.ToString(cfg.BaseEndpoint), name)
	}
}

func TestFactory_Credentials(t *testing.T) {
	t.Parallel()

	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte(testsecret.Decode("and0LXRva2Vu")), 0o600))

	tests := []struct {
		name         string
		creds        connection.Credentials
		stsResponse  string
		wantAccessID string
		wantSTSForm  map[string]string // parameters the STS request must carry
		wantSTSHost  string
		wantSTSCalls int
	}{
		{
			name: nameStatic,
			creds: connection.Credentials{
				Type:            connection.CredentialsStatic,
				AccessKeyID:     secret.New(testsecret.Decode("QUtJRFNUQVRJQw==")),
				SecretAccessKey: secret.New("s"),
				SessionToken:    secret.New("t"),
			},
			wantAccessID: "AKIDSTATIC",
		},
		{
			name: "assumeRole with static source",
			creds: connection.Credentials{
				Type:            connection.CredentialsAssumeRole,
				AccessKeyID:     secret.New(testsecret.Decode("QUtJRFNSQw==")),
				SecretAccessKey: secret.New("s"),
				RoleARN:         testRoleFull,
				SessionName:     testSession,
				ExternalID:      "ext-1",
				STSEndpoint:     testSTSEndpoint,
			},
			stsResponse:  assumeRoleXML(),
			wantAccessID: roleKeyID(),
			wantSTSForm: map[string]string{
				formAction:        "AssumeRole",
				formRoleArn:       testRoleFull,
				"RoleSessionName": testSession,
				"ExternalId":      "ext-1",
			},
			wantSTSHost:  hostSTS,
			wantSTSCalls: 1,
		},
		{
			name: "assumeRole without an STS endpoint does not use the connection endpoint",
			creds: connection.Credentials{
				Type:            connection.CredentialsAssumeRole,
				AccessKeyID:     secret.New(testsecret.Decode("QUtJRFNSQw==")),
				SecretAccessKey: secret.New("s"),
				RoleARN:         testRoleFull,
				SessionName:     testSession,
			},
			stsResponse:  assumeRoleXML(),
			wantAccessID: roleKeyID(),
			wantSTSForm:  map[string]string{formAction: "AssumeRole", formRoleArn: testRoleFull},
			wantSTSHost:  "sts.us-east-1.amazonaws.com",
			wantSTSCalls: 1,
		},
		{
			name: nameWebIdentity,
			creds: connection.Credentials{
				Type: connection.CredentialsWebIdentity, RoleARN: "arn:aws:iam::1:role/web", SessionName: "websess",
				TokenFile: tokenFile, STSEndpoint: testSTSEndpoint,
			},
			stsResponse:  webIdentityXML,
			wantAccessID: "ASIAWEB",
			wantSTSForm: map[string]string{
				formAction: "AssumeRoleWithWebIdentity", formRoleArn: "arn:aws:iam::1:role/web",
				"RoleSessionName": "websess", "WebIdentityToken": testsecret.Decode("and0LXRva2Vu"),
			},
			wantSTSHost:  hostSTS,
			wantSTSCalls: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				mu    sync.Mutex
				forms []url.Values
				hosts []string
			)

			transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
				body, err := io.ReadAll(req.Body)
				if err != nil {
					return nil, fmt.Errorf("read all: %w", err)
				}

				form, err := url.ParseQuery(string(body))
				if err != nil {
					return nil, fmt.Errorf("parse query: %w", err)
				}

				mu.Lock()

				forms = append(forms, form)
				hosts = append(hosts, req.URL.Host)
				mu.Unlock()

				return &http.Response{
					StatusCode: http.StatusOK, Header: http.Header{headerType: {contentXML}},
					Body: io.NopCloser(stringsReader(tt.stsResponse)), Request: req,
				}, nil
			})

			fac := connection.New(connection.WithRoundTripper(transport))
			require.NoError(t, fac.Set("a", other(func(spec *connection.S3Spec) { spec.Credentials = tt.creds })))

			cfg, err := fac.AWSConfig(t.Context(), "a")
			require.NoError(t, err)

			got, err := cfg.Credentials.Retrieve(t.Context())
			require.NoError(t, err)
			assert.Equal(t, tt.wantAccessID, got.AccessKeyID)

			mu.Lock()
			defer mu.Unlock()

			require.Len(t, forms, tt.wantSTSCalls)

			for i := range forms {
				for k, v := range tt.wantSTSForm {
					assert.Equal(t, v, forms[i].Get(k), k)
				}

				assert.Equal(t, tt.wantSTSHost, hosts[i])
			}
		})
	}
}

func TestFactory_CredentialsProviderNeverPrints(t *testing.T) {
	t.Parallel()

	const sentinel = "SENTINEL-KEY-MATERIAL"

	tests := []struct {
		name  string
		creds connection.Credentials
	}{
		{name: "chain", creds: connection.Credentials{}},
		{name: nameStatic, creds: connection.Credentials{
			Type: connection.CredentialsStatic, AccessKeyID: secret.New(sentinel),
			SecretAccessKey: secret.New(sentinel), SessionToken: secret.New(sentinel),
		}},
		{name: "assumeRole", creds: connection.Credentials{
			Type: connection.CredentialsAssumeRole, RoleARN: testRoleARN, AccessKeyID: secret.New(sentinel),
			SecretAccessKey: secret.New(sentinel),
		}},
		{name: nameWebIdentity, creds: connection.Credentials{
			Type: connection.CredentialsWebIdentity, RoleARN: testRoleARN, TokenFile: "/token",
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fac := connection.New()
			require.NoError(t, fac.Set("a", other(func(spec *connection.S3Spec) { spec.Credentials = tt.creds })))

			cfg, err := fac.AWSConfig(t.Context(), "a")
			require.NoError(t, err)
			require.NotNil(t, cfg.Credentials)

			for _, format := range []string{"%v", verbPlusV, verbGoV, "%s", "%d", "%x"} {
				assert.Equal(t, connection.RedactedValue, fmt.Sprintf(format, cfg.Credentials), format)
				assert.NotContains(t, fmt.Sprintf(format, cfg), sentinel, format)
			}
		})
	}
}

func TestFactory_HTTPClientOverride(t *testing.T) {
	t.Parallel()

	transport := newScripted()
	httpClient := &http.Client{Transport: transport}
	fac := connection.New(connection.WithHTTPClient(httpClient))
	require.NoError(t, fac.Set("a", testS3()))

	cfg, err := fac.AWSConfig(t.Context(), "a")
	require.NoError(t, err)
	assert.Same(t, httpClient, cfg.HTTPClient)
}

func TestFactory_DefaultHTTPClientIsPerConnection(t *testing.T) {
	t.Parallel()

	fac := connection.New()
	require.NoError(t, fac.Replace(map[string]connection.Spec{
		"a": other(
			func(spec *connection.S3Spec) { spec.ConnectTimeout = time.Second; spec.RequestTimeout = time.Minute },
		),
		"b": testS3(),
	}))

	a, err := fac.AWSConfig(t.Context(), "a")
	require.NoError(t, err)
	b, err := fac.AWSConfig(t.Context(), "b")
	require.NoError(t, err)

	assert.NotSame(t, a.HTTPClient, b.HTTPClient)
}

func (*idleCloser) RoundTrip(*http.Request) (*http.Response, error) { return nil, errNoNetwork }

func (c *idleCloser) CloseIdleConnections() { c.closed.Add(1) }

// TestFactory_RetiredConnection: what a caller gets after its connection left the factory (removed, dropped by a
// reload, replaced): nothing is built for the connection that is gone; the caller gets an unknown connection
// error, or the client of the entry that took the name over; and the client that was built before is closed.
func TestFactory_RetiredConnection(t *testing.T) {
	t.Parallel()

	tests := []struct {
		retire     func(*connection.Factory) error
		wantBuilds map[string]int
		wantErr    error
		name       string
		wantClosed int32
		built      bool
	}{
		{
			name:       "removed",
			retire:     removeFrom("a"),
			wantErr:    connection.ErrUnknownConnection,
			wantBuilds: map[string]int{},
		},
		{
			name:       "dropped by a reload",
			retire:     func(f *connection.Factory) error { return f.Replace(map[string]connection.Spec{}) },
			wantErr:    connection.ErrUnknownConnection,
			wantBuilds: map[string]int{},
		},
		{
			name: "removed and added again",
			retire: func(f *connection.Factory) error {
				f.Remove("a")

				return f.Set("a", testS3())
			},
			wantBuilds: map[string]int{"a": 1},
		},
		{
			name: "replaced by a changed spec",
			retire: func(f *connection.Factory) error {
				return f.Set("a", other(func(s *connection.S3Spec) { s.Bucket = "other" }))
			},
			wantBuilds: map[string]int{"a": 1},
		},
		{
			name:       "removed after it was built: its idle connections are closed",
			built:      true,
			retire:     removeFrom("a"),
			wantErr:    connection.ErrUnknownConnection,
			wantBuilds: map[string]int{"a": 1},
			wantClosed: 1,
		},
		{
			name:  "replaced after it was built: the old client is closed, a new one is built",
			built: true,
			retire: func(f *connection.Factory) error {
				return f.Set("a", other(func(s *connection.S3Spec) { s.Bucket = "other" }))
			},
			wantBuilds: map[string]int{"a": 2},
			wantClosed: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			transport := &idleCloser{}
			fac := connection.New(connection.WithRoundTripper(transport))
			require.NoError(t, fac.Set("a", testS3()))

			if tt.built {
				_, err := fac.S3(t.Context(), "a")
				require.NoError(t, err)
			}

			require.NoError(t, tt.retire(fac))

			client, err := fac.S3(t.Context(), "a")
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Nil(t, client)
			} else {
				require.NoError(t, err)
				assert.NotNil(t, client)
			}

			assert.Equal(t, tt.wantBuilds, fac.Builds())
			assert.Equal(t, tt.wantClosed, transport.closed.Load())
		})
	}
}

// TestFactory_RetireRacesBuild: callers build the client of a connection while it is replaced and removed over
// and over. Every caller gets a client or an unknown connection error, and nothing is built on an entry that
// already left: at the end every build has been closed by a retirement (a build that raced with the retirement
// of its entry, and was not closed, would leave the count of closes below the count of builds).
func TestFactory_RetireRacesBuild(t *testing.T) {
	t.Parallel()

	const callers, rounds = 4, 300

	transport := &idleCloser{}
	fac := connection.New(connection.WithRoundTripper(transport))
	require.NoError(t, fac.Set("a", testS3()))

	var wg sync.WaitGroup

	bad := make([]error, callers)

	for idx := range callers {
		wg.Go(func() {
			for range rounds {
				client, err := fac.S3(t.Context(), "a")

				switch {
				case err != nil && !errors.Is(err, connection.ErrUnknownConnection):
					bad[idx] = err
				case err == nil && client == nil:
					bad[idx] = errNilClient
				}
			}
		})
	}

	wg.Go(func() {
		for round := range rounds {
			if round%3 == 0 {
				fac.Remove("a")
			}

			//nolint:errcheck // error is intentionally ignored; test asserts resulting state or logs
			_ = fac.Set("a", other(func(s *connection.S3Spec) {
				s.Bucket = []string{"one", "two"}[round%2]
			}))
		}
	})

	wg.Wait()

	for _, err := range bad {
		require.NoError(t, err)
	}

	fac.Remove("a")
	assert.Equal(
		t,
		int32(min(max(fac.Builds()["a"], math.MinInt32), math.MaxInt32)),
		transport.closed.Load(),
		"every build was closed",
	)
}

// TestTransport_HasNoProxy checks the transport the factory builds, for several settings of the spec. It does
// not read HTTP_PROXY: the standard library resolves the proxy environment once per process, so a test that sets
// it passes or fails depending on which test ran first. The property is that the transport has no proxy
// function at all, so no process setting can route a connection through one; the second server below would
// only be reached by a proxy, and a request through the production transport reaches the target.
func TestTransport_HasNoProxy(t *testing.T) {
	t.Parallel()

	tests := []struct {
		mutate          func(*connection.S3Spec)
		name            string
		wantHeaderLimit time.Duration
	}{
		{name: "defaults", mutate: func(*connection.S3Spec) {}},
		{
			name:            "request timeout",
			mutate:          func(s *connection.S3Spec) { s.RequestTimeout = 3 * time.Second },
			wantHeaderLimit: 3 * time.Second,
		},
		{name: "connect timeout", mutate: func(s *connection.S3Spec) { s.ConnectTimeout = time.Second }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var targetHits, proxyHits atomic.Int32

			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				targetHits.Add(1)
				w.WriteHeader(http.StatusOK)
			}))
			t.Cleanup(target.Close)

			proxy := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { proxyHits.Add(1) }))
			t.Cleanup(proxy.Close)

			fac := connection.New()
			spec := testS3()
			spec.Endpoint = target.URL
			tt.mutate(spec)
			require.NoError(t, fac.Set("a", spec))

			client, err := fac.S3(t.Context(), "a")
			require.NoError(t, err)

			httpClient, ok := client.Options().HTTPClient.(*http.Client)
			require.True(t, ok)

			transport, ok := httpClient.Transport.(*http.Transport)
			require.True(t, ok)
			assert.Nil(t, transport.Proxy)
			assert.Equal(t, tt.wantHeaderLimit, transport.ResponseHeaderTimeout)

			_, err = client.HeadObject(t.Context(), headInput())
			require.NoError(t, err)
			assert.Equal(t, int32(1), targetHits.Load())
			assert.Equal(t, int32(0), proxyHits.Load())
		})
	}
}

func headInput() *s3.HeadObjectInput {
	return &s3.HeadObjectInput{Bucket: aws.String("b"), Key: aws.String("k")}
}

func (*reentrantHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *reentrantHandler) Handle(context.Context, slog.Record) error {
	h.calls.Add(1)
	h.call()

	return nil
}

func (h *reentrantHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h *reentrantHandler) WithGroup(string) slog.Handler { return h }

func (f observerFunc) Observe(conn, operation, result string) { f(conn, operation, result) }

// finishes runs fn and reports whether it returned within the timeout: a deadlock never returns.
func finishes(run func()) bool {
	done := make(chan struct{})

	go func() {
		defer close(done)

		run()
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	select {
	case <-done:
		return true
	case <-ctx.Done():
		return false
	}
}

// TestFactory_NoLockIsHeldAcrossACallback checks, per kind of callback, that the callback can call back into
// the factory (the same connection included) while the factory is building or accepting a spec. It fails by
// timing out if a lock were held across the callback, and by the count if the callback never ran.
func TestFactory_NoLockIsHeldAcrossACallback(t *testing.T) {
	t.Parallel()

	tests := []struct {
		// setup returns the factory and the action that triggers the callback; calls counts the callbacks.
		setup     func(t *testing.T, calls *atomic.Int32, errs *atomic.Value) (*connection.Factory, func() error)
		name      string
		wantCalls int32
	}{
		{
			name: "logger during a build",
			setup: func(t *testing.T, calls *atomic.Int32, errs *atomic.Value) (*connection.Factory, func() error) {
				t.Helper()

				var fac *connection.Factory

				handler := &reentrantHandler{}
				handler.call = func() {
					calls.Add(1)

					_, err := fac.AWSConfig(context.Background(), "a")
					errs.Store(errBox{err})
					assert.Equal(t, []string{"a"}, fac.Names())
					assert.Equal(t, map[string]int{"a": 1}, fac.Builds())
				}

				fac = connection.New(connection.WithLogger(slog.New(handler)))
				require.NoError(t, fac.Set("a", testS3()))

				return fac, func() error {
					_, err := fac.S3(context.Background(), "a")
					if err != nil {
						return fmt.Errorf("s3: %w", err)
					}

					return nil
				}
			},
			wantCalls: 1,
		},
		{
			name: "ReadFile during a Set",
			setup: func(t *testing.T, calls *atomic.Int32, errs *atomic.Value) (*connection.Factory, func() error) {
				t.Helper()

				authority := newTestCA(t, "CA")

				var fac *connection.Factory

				fac = connection.New(connection.WithReadFile(func(string) ([]byte, error) {
					calls.Add(1)
					errs.Store(errBox{nil})
					assert.Equal(t, []string{"a"}, fac.Names())

					return authority.pem, nil
				}))
				require.NoError(t, fac.Set("a", testS3()))

				return fac, func() error {
					return fac.Set("a", other(func(s *connection.S3Spec) { s.CABundleFile = testCAPath }))
				}
			},
			wantCalls: 1,
		},
		{
			name: "observer during a request",
			setup: func(t *testing.T, calls *atomic.Int32, errs *atomic.Value) (*connection.Factory, func() error) {
				t.Helper()

				var fac *connection.Factory

				obs := observerFunc(func(string, string, string) {
					calls.Add(1)

					_, err := fac.AWSConfig(context.Background(), "a")
					errs.Store(errBox{err})
				})
				fac = connection.New(connection.WithObserver(obs),
					connection.WithRoundTripper(newScripted(step{status: 200})))
				require.NoError(t, fac.Set("a", testS3()))

				return fac, func() error {
					client, err := fac.S3(context.Background(), "a")
					if err != nil {
						return fmt.Errorf("s3: %w", err)
					}

					return headObject(t, client)
				}
			},
			wantCalls: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				calls  atomic.Int32
				errs   atomic.Value
				actErr error
			)

			_, action := tt.setup(t, &calls, &errs)

			require.True(t, finishes(func() { actErr = action() }), "a lock was held while the callback ran")
			require.NoError(t, actErr)
			assert.Equal(t, tt.wantCalls, calls.Load())

			if box, ok := errs.Load().(errBox); ok {
				require.NoError(t, box.err, "the callback could not use the factory")
			}
		})
	}
}

// TestFactory_AWSConfigIsACopy mutates one part of a returned configuration per case and checks a second call
// does not see it. Each case fails if its part were shared with the cached configuration.
func TestFactory_AWSConfigIsACopy(t *testing.T) {
	t.Parallel()

	tests := []struct {
		mutate func(*aws.Config)
		check  func(aws.Config) any
		want   any
		name   string
	}{
		{
			name:   "BaseEndpoint pointee",
			mutate: func(c *aws.Config) { *c.BaseEndpoint = "http://tampered.test" },
			check:  func(c aws.Config) any { return aws.ToString(c.BaseEndpoint) },
			want:   testEndpoint,
		},
		{
			name:   "BaseEndpoint pointer",
			mutate: func(c *aws.Config) { c.BaseEndpoint = aws.String("http://replaced.test") },
			check:  func(c aws.Config) any { return aws.ToString(c.BaseEndpoint) },
			want:   testEndpoint,
		},
		{
			name:   "APIOptions element",
			mutate: func(c *aws.Config) { c.APIOptions[0] = nil },
			check:  func(c aws.Config) any { return c.APIOptions[0] != nil },
			want:   true,
		},
		{
			name:   "APIOptions rewritten in place",
			mutate: func(c *aws.Config) { c.APIOptions = append(c.APIOptions[:0], nil) },
			check:  func(c aws.Config) any { return c.APIOptions[0] != nil },
			want:   true,
		},
		{
			name: "APIOptions length",
			mutate: func(c *aws.Config) {
				c.APIOptions = slices.Insert(c.APIOptions, 0, nil)
			},
			// the observer, and nothing of the first configuration
			check: func(c aws.Config) any { return len(c.APIOptions) },
			want:  1,
		},
		{
			name:   "Region",
			mutate: func(c *aws.Config) { c.Region = "moon-1" },
			check:  func(c aws.Config) any { return c.Region },
			want:   "us-east-1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fac := connection.New(connection.WithObserver(&recorder{}))
			require.NoError(t, fac.Set("a", testS3()))

			first, err := fac.AWSConfig(t.Context(), "a")
			require.NoError(t, err)

			tt.mutate(&first)

			second, err := fac.AWSConfig(t.Context(), "a")
			require.NoError(t, err)
			assert.Equal(t, tt.want, tt.check(second))
		})
	}
}

// TestFactory_AWSConfigSharesOnlyWhatItShould guards the cases above against a new pointer, slice or map field
// of aws.Config that the factory would set and leave shared: only the HTTP client and the credentials provider
// (the pool and the cache of the connection) and the retryer constructor may be the same in two copies.
func TestFactory_AWSConfigSharesOnlyWhatItShould(t *testing.T) {
	t.Parallel()

	fac := connection.New(connection.WithObserver(&recorder{}))
	require.NoError(t, fac.Set("a", testS3()))

	first, err := fac.AWSConfig(t.Context(), "a")
	require.NoError(t, err)

	second, err := fac.AWSConfig(t.Context(), "a")
	require.NoError(t, err)

	shared := map[string]bool{"HTTPClient": true, "Credentials": true, "Retryer": true}
	valueA, valueB := reflect.ValueOf(first), reflect.ValueOf(second)

	checked := 0

	for i := range valueA.NumField() {
		field := valueA.Type().Field(i)
		fieldA, fieldB := valueA.Field(i), valueB.Field(i)

		kind := fieldA.Kind()
		if kind != reflect.Pointer && kind != reflect.Map && kind != reflect.Slice {
			continue
		}

		if fieldA.IsNil() || shared[field.Name] {
			continue
		}

		checked++

		assert.NotEqual(t, fieldA.UnsafePointer(), fieldB.UnsafePointer(),
			"%s aliases the cached configuration", field.Name)
	}

	assert.Equal(t, 2, checked, "BaseEndpoint and APIOptions are the pointer and slice fields set by the factory")
}

func assumeRoleXML() string {
	return `<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><AssumeRoleResult>` +
		`<Credentials><AccessKeyId>` + testsecret.Decode("QVNJQVJPTEU=") +
		`</AccessKeyId><SecretAccessKey>role-secret</SecretAccessKey>` +
		`<SessionToken>role-token</SessionToken><Expiration>2099-01-01T00:00:00Z</Expiration></Credentials>` +
		`</AssumeRoleResult></AssumeRoleResponse>`
}

// TestFactory_DefaultHTTPClientKeepsIdleConnectionsPerHost sends 32 concurrent requests to one host in 5 rounds. The
// transport keeps the idle connections of one host (it used to keep 2), so the later rounds reuse them: the server
// sees the connections of the first round and few more.
func TestFactory_DefaultHTTPClientKeepsIdleConnectionsPerHost(t *testing.T) {
	t.Parallel()

	const (
		callers = 32
		rounds  = 5
	)

	var (
		arrived  atomic.Int32
		accepted atomic.Int32
		gates    [rounds]chan struct{}
	)

	for i := range gates {
		gates[i] = make(chan struct{})
	}

	idle := make(chan struct{}, callers*rounds)

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := arrived.Add(1)
		round := (n - 1) / callers

		if n%callers == 0 {
			close(gates[round]) // every request of the round is in flight: each holds a connection of its own
		}

		<-gates[round]
		w.WriteHeader(http.StatusOK)
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			accepted.Add(1)
		}

		if state == http.StateIdle {
			idle <- struct{}{}
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)

	fac := connection.New()
	spec := testS3()
	spec.Endpoint = srv.URL
	require.NoError(t, fac.Set("a", spec))

	cfg, err := fac.AWSConfig(t.Context(), "a")
	require.NoError(t, err)

	for range rounds {
		var wg sync.WaitGroup

		failures := make(chan error, callers)

		for range callers {
			wg.Go(func() {
				failures <- getAndClose(t.Context(), cfg.HTTPClient, srv.URL)
			})
		}

		wg.Wait()
		close(failures)

		for failure := range failures {
			require.NoError(t, failure)
		}

		for range callers {
			<-idle // the server has the connection back, waiting for a next request
		}
	}

	t.Logf("connections: %d", accepted.Load())
	assert.Less(t, int(accepted.Load()), 2*callers, "connections of 5 rounds of 32 requests")
}

// getAndClose sends a GET with the client and closes the body of the response.
func getAndClose(ctx context.Context, client aws.HTTPClient, target string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, http.NoBody)
	if err != nil {
		return fmt.Errorf("request: %w", err)
	}

	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("get: %w", err)
	}

	err = resp.Body.Close()
	if err != nil {
		return fmt.Errorf("close: %w", err)
	}

	return nil
}
