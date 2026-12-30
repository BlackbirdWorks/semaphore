package connection_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/secret"
)

func assumeBase(spec *connection.S3Spec) {
	spec.Credentials = connection.Credentials{
		Type:            connection.CredentialsAssumeRole,
		RoleARN:         "arn:base",
		SessionName:     "s",
		ExternalID:      "e",
		STSEndpoint:     "http://sts.base",
		AccessKeyID:     secret.New(testsecret.Decode("QUtJREJBU0U=")),
		SecretAccessKey: secret.New(testsecret.Decode("YmFzZS1zZWNyZXQ=")),
	}
}

func webBase(spec *connection.S3Spec) {
	spec.Credentials = connection.Credentials{
		Type: connection.CredentialsWebIdentity, RoleARN: "arn:base", SessionName: "s",
		TokenFile: "/tok-base", STSEndpoint: "http://sts.base",
	}
}

func TestIdentity_EachFieldChangesIt(t *testing.T) {
	t.Parallel()

	tests := []struct {
		base func(*connection.S3Spec)
		mut  func(*connection.S3Spec)
		name string
	}{
		{name: "endpoint", mut: func(spec *connection.S3Spec) { spec.Endpoint = "http://other.test" }},
		{name: fieldRegion, mut: func(spec *connection.S3Spec) { spec.Region = testRegionEU }},
		{name: "bucket", mut: func(spec *connection.S3Spec) { spec.Bucket = bucketOther }},
		{name: "path style", mut: func(spec *connection.S3Spec) { spec.PathStyle = false }},
		{name: "connect timeout", mut: func(spec *connection.S3Spec) { spec.ConnectTimeout = time.Second }},
		{name: "request timeout", mut: func(spec *connection.S3Spec) { spec.RequestTimeout = time.Second }},
		{name: "retry attempts", mut: func(spec *connection.S3Spec) { spec.Retry.MaxAttempts = 9 }},
		{name: "retry backoff", mut: func(spec *connection.S3Spec) { spec.Retry.MaxBackoff = time.Hour }},
		{
			name: "request checksum",
			mut:  func(spec *connection.S3Spec) { spec.RequestChecksumCalculation = connection.ChecksumWhenRequired },
		},
		{
			name: "response checksum",
			mut:  func(spec *connection.S3Spec) { spec.ResponseChecksumValidation = connection.ChecksumWhenRequired },
		},
		{
			name: "static to chain",
			mut:  func(spec *connection.S3Spec) { spec.Credentials = connection.Credentials{} },
		},
		{
			name: "assume role arn",
			base: assumeBase,
			mut:  func(spec *connection.S3Spec) { spec.Credentials.RoleARN = "arn:x" },
		},
		{
			name: "assume session name",
			base: assumeBase,
			mut:  func(spec *connection.S3Spec) { spec.Credentials.SessionName = "x" },
		},
		{
			name: "assume sts endpoint", base: assumeBase,
			mut: func(spec *connection.S3Spec) { spec.Credentials.STSEndpoint = testSTSEndpoint },
		},
		{
			name: "web role arn",
			base: webBase,
			mut:  func(spec *connection.S3Spec) { spec.Credentials.RoleARN = "arn:x" },
		},
		{
			name: "web session name",
			base: webBase,
			mut:  func(spec *connection.S3Spec) { spec.Credentials.SessionName = "x" },
		},
		{
			name: "web token file",
			base: webBase,
			mut:  func(spec *connection.S3Spec) { spec.Credentials.TokenFile = "/x" },
		},
		{
			name: "web sts endpoint", base: webBase,
			mut: func(spec *connection.S3Spec) { spec.Credentials.STSEndpoint = testSTSEndpoint },
		},
		{
			name: "static to assumeRole",
			mut:  func(spec *connection.S3Spec) { spec.Credentials.Type = connection.CredentialsAssumeRole },
		},
	}

	seen := map[string]string{}

	for _, tt := range tests {
		baseSpec := testS3()
		if tt.base != nil {
			tt.base(baseSpec)
		}

		base := baseSpec.Identity()
		changed := other(func(spec *connection.S3Spec) {
			if tt.base != nil {
				tt.base(spec)
			}

			tt.mut(spec)
		}).Identity()

		assert.NotEqual(t, base, changed, tt.name)
		assert.NotContains(t, seen, changed, "%s collides with %s", tt.name, seen[changed])

		seen[changed] = tt.name
	}
}

func TestIdentity_Stability(t *testing.T) {
	t.Parallel()

	tests := []struct {
		a    connection.Spec
		b    connection.Spec
		name string
		want bool
	}{
		{name: "same spec twice", a: testS3(), b: testS3(), want: true},
		{
			name: "empty credentials type is chain",
			a:    other(func(spec *connection.S3Spec) { spec.Credentials = connection.Credentials{} }),
			b: other(func(spec *connection.S3Spec) {
				spec.Credentials = connection.Credentials{Type: connection.CredentialsChain}
			}),
			want: true,
		},
		{
			name: "chain ignores leftover keys and role fields",
			a:    other(func(spec *connection.S3Spec) { spec.Credentials = connection.Credentials{} }),
			b: other(func(spec *connection.S3Spec) {
				spec.Credentials = connection.Credentials{
					Type:            connection.CredentialsChain,
					AccessKeyID:     secret.New(testsecret.Decode("QUtJRExFRlQ=")),
					SecretAccessKey: secret.New(testsecret.Decode("bGVmdA==")),
					SessionToken:    secret.New("t"),
					RoleARN:         "arn:left",
					SessionName:     "s",
					ExternalID:      "e",
					TokenFile:       "/t",
					STSEndpoint:     testSTSEndpoint,
				}
			}),
			want: true,
		},
		{
			name: "static ignores role fields",
			a:    testS3(),
			b: other(func(spec *connection.S3Spec) {
				spec.Credentials.RoleARN = "arn:left"
				spec.Credentials.TokenFile = "/t"
				spec.Credentials.ExternalID = "e"
			}),
			want: true,
		},
		{
			name: "webIdentity ignores keys and external id",
			a:    other(webBase),
			b: other(func(spec *connection.S3Spec) {
				webBase(spec)
				spec.Credentials.AccessKeyID = secret.New(testsecret.Decode("QUtJRExFRlQ="))
				spec.Credentials.ExternalID = "e"
			}),
			want: true,
		},
		{
			name: "assumeRole ignores the token file",
			a:    other(assumeBase),
			b: other(func(spec *connection.S3Spec) {
				assumeBase(spec)
				spec.Credentials.TokenFile = "/left"
			}),
			want: true,
		},
		{
			name: "fields do not slide into each other",
			a:    other(func(spec *connection.S3Spec) { spec.Endpoint = "http://a.test"; spec.Region = "bc" }),
			b:    other(func(spec *connection.S3Spec) { spec.Endpoint = "http://a.testb"; spec.Region = "c" }),
			want: false,
		},
		{
			name: "kind is part of the identity",
			a:    &connection.AWSSpec{Type: connection.KindSQS, Common: testS3().Common},
			b:    &connection.AWSSpec{Type: connection.KindKinesis, Common: testS3().Common},
			want: false,
		},
		{
			name: "s3 and aws differ even with equal common settings",
			a:    testS3(),
			b:    &connection.AWSSpec{Type: connection.KindSQS, Common: testS3().Common},
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.a.Identity() == tt.b.Identity())
		})
	}
}

// The identity holds nothing of the secrets, so it is the same whatever their values are.
func TestIdentity_NeverContainsASecret(t *testing.T) {
	t.Parallel()

	s := other(func(spec *connection.S3Spec) {
		spec.Credentials.AccessKeyID = secret.New(testsecret.Decode("QUtJRENMRUFSVEVYVA=="))
		spec.Credentials.SecretAccessKey = secret.New(testsecret.Decode("U0VDUkVUQ0xFQVJURVhU"))
		spec.Credentials.SessionToken = secret.New(testsecret.Decode("VE9LRU5DTEVBUlRFWFQ="))
	})
	id := s.Identity()

	require.NotEmpty(t, id)

	for _, plain := range []string{"AKIDCLEARTEXT", "SECRETCLEARTEXT", "TOKENCLEARTEXT"} {
		assert.NotContains(t, id, plain)
	}

	assert.Regexp(t, `^[0-9a-f]{64}$`, id)
	assert.Equal(t, testS3().Identity(), id)
}

// A secret the identity leaves out still rebuilds the client when it changes.
func TestFactory_Set_Secrets(t *testing.T) {
	t.Parallel()

	rotated := func() secret.Secret { return secret.New(testsecret.Decode("cm90YXRlZC12YWx1ZQ==")) }

	tests := []struct {
		base        func(*connection.S3Spec)
		mut         func(*connection.S3Spec)
		name        string
		wantRebuilt bool
	}{
		{name: "same static secrets", mut: func(*connection.S3Spec) {}},
		{
			name:        "static access key id",
			mut:         func(spec *connection.S3Spec) { spec.Credentials.AccessKeyID = rotated() },
			wantRebuilt: true,
		},
		{
			name:        "static secret access key",
			mut:         func(spec *connection.S3Spec) { spec.Credentials.SecretAccessKey = rotated() },
			wantRebuilt: true,
		},
		{
			name:        "static session token",
			mut:         func(spec *connection.S3Spec) { spec.Credentials.SessionToken = rotated() },
			wantRebuilt: true,
		},
		{name: "same assumeRole secrets", base: assumeBase, mut: func(*connection.S3Spec) {}},
		{
			name:        "assume source key",
			base:        assumeBase,
			mut:         func(spec *connection.S3Spec) { spec.Credentials.AccessKeyID = rotated() },
			wantRebuilt: true,
		},
		{
			name:        "assume source secret",
			base:        assumeBase,
			mut:         func(spec *connection.S3Spec) { spec.Credentials.SecretAccessKey = rotated() },
			wantRebuilt: true,
		},
		{
			name:        "assume source token",
			base:        assumeBase,
			mut:         func(spec *connection.S3Spec) { spec.Credentials.SessionToken = rotated() },
			wantRebuilt: true,
		},
		{
			name:        "assume external id",
			base:        assumeBase,
			mut:         func(spec *connection.S3Spec) { spec.Credentials.ExternalID = "x" },
			wantRebuilt: true,
		},
		{
			name: "chain ignores leftover keys",
			base: func(spec *connection.S3Spec) { spec.Credentials = connection.Credentials{} },
			mut:  func(spec *connection.S3Spec) { spec.Credentials.SecretAccessKey = rotated() },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			before := other(func(spec *connection.S3Spec) {
				if tt.base != nil {
					tt.base(spec)
				}
			})
			after := *before
			tt.mut(&after)

			fac := connection.New()
			require.NoError(t, fac.Set("a", before))

			first, err := fac.S3(t.Context(), "a")
			require.NoError(t, err)

			require.NoError(t, fac.Set("a", &after))

			second, err := fac.S3(t.Context(), "a")
			require.NoError(t, err)

			assert.Equal(t, tt.wantRebuilt, first != second)
		})
	}
}
