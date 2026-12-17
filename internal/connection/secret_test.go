package connection_test

import (
	"bytes"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/secret"
)

const canary = "CANARY-sEcReT-9f3a"

func canarySpec() *connection.S3Spec {
	return other(func(spec *connection.S3Spec) {
		spec.Credentials = connection.Credentials{
			Type:            connection.CredentialsStatic,
			AccessKeyID:     secret.New(canary + "-id"),
			SecretAccessKey: secret.New(canary + "-secret"),
			SessionToken:    secret.New(canary + "-token"),
		}
	})
}

// TestCanary_NoSecretLeaks runs the whole life of a connection with canary secrets and checks that no
// output, error, rendering or log line contains one.
func TestCanary_NoSecretLeaks(t *testing.T) {
	t.Parallel()

	var logs bytes.Buffer

	logger := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	transport := newScripted(step{status: 403, body: accessDeniedXML})
	fac := connection.New(
		connection.WithRoundTripper(transport),
		connection.WithLogger(logger),
		connection.WithObserver(&recorder{}),
	)

	spec := canarySpec()
	require.NoError(t, fac.Set("c", spec))

	client, err := fac.S3(t.Context(), "c")
	require.NoError(t, err)

	_, reqErr := client.HeadBucket(t.Context(), &s3.HeadBucketInput{Bucket: aws.String("b")})
	require.Error(t, reqErr)
	require.Equal(t, 1, transport.count(), "the signed request reached the scripted transport")
	assert.Contains(t, reqErr.Error(), "403")

	cfg, err := fac.AWSConfig(t.Context(), "c")
	require.NoError(t, err)

	// the credentials were retrieved to sign the request: the caches hold them now
	creds, err := cfg.Credentials.Retrieve(t.Context())
	require.NoError(t, err)
	require.Equal(t, canary+"-id", creds.AccessKeyID)

	_, unknownErr := fac.S3(t.Context(), "missing")
	require.Error(t, unknownErr)

	bad := canarySpec()
	bad.RequestChecksumCalculation = valBogus
	specErr := fac.Set("bad", bad)
	require.Error(t, specErr)

	_, kindErr := fac.S3(t.Context(), "c") // fine; then a kind mismatch on an AWS spec
	require.NoError(t, kindErr)
	require.NoError(t, fac.Set("q", &connection.AWSSpec{Type: connection.KindSQS, Common: spec.Common}))
	_, kindErr = fac.S3(t.Context(), "q")
	require.Error(t, kindErr)

	jsSpec, err := jsonv2.Marshal(spec, jsonkit.Wire(), nanoseconds())
	require.NoError(t, err)

	jsCreds, err := jsonv2.Marshal(spec.Credentials, jsonkit.Wire())
	require.NoError(t, err)

	outputs := map[string]string{
		"identity":           spec.Identity(),
		"request error":      reqErr.Error(),
		"unknown error":      unknownErr.Error(),
		"spec error":         specErr.Error(),
		"kind error":         kindErr.Error(),
		"spec %v":            fmt.Sprintf("%v", spec),
		"spec %+v":           fmt.Sprintf(verbPlusV, spec),
		"spec %#v":           fmt.Sprintf(verbGoV, spec),
		"creds %v":           fmt.Sprintf("%v", spec.Credentials),
		"creds %+v":          fmt.Sprintf(verbPlusV, spec.Credentials),
		"creds %#v":          fmt.Sprintf(verbGoV, spec.Credentials),
		"aws spec %#v":       fmt.Sprintf(verbGoV, &connection.AWSSpec{Type: connection.KindSQS, Common: spec.Common}),
		"aws config %v":      fmt.Sprintf("%v", cfg),
		"aws config %+v":     fmt.Sprintf(verbPlusV, cfg),
		"aws config %#v":     fmt.Sprintf(verbGoV, cfg),
		"client options %v":  fmt.Sprintf("%v", client.Options()),
		"client options %+v": fmt.Sprintf(verbPlusV, client.Options()),
		"client options %#v": fmt.Sprintf(verbGoV, client.Options()),
		"factory %v":         fac.String(),
		"factory %+v":        fmt.Sprintf(verbPlusV, fac),
		"factory %#v":        fmt.Sprintf(verbGoV, fac),
		"spec json":          string(jsSpec),
		"creds json":         string(jsCreds),
		"builds":             fmt.Sprint(fac.Builds()),
		"names":              strings.Join(fac.Names(), ","),
		"slog":               logs.String(),
	}

	for name, out := range outputs {
		assert.NotContains(t, out, canary, name)
	}

	assert.NotEmpty(t, logs.String(), "the build is logged")
	assert.NotContains(t, logs.String(), spec.Identity(), "the identity digest is not logged")
	assert.Contains(t, logs.String(), `"connection":"c"`)
}

// nanoseconds writes a [time.Duration] as a number of nanoseconds: v2 has no default form for it, and this test dumps
// configuration structs that hold durations to look for a secret in the JSON.
func nanoseconds() interface{ jsonv2.Options } {
	return jsonv2.WithMarshalers(jsonv2.MarshalToFunc(func(enc *jsontext.Encoder, d time.Duration) error {
		err := enc.WriteToken(jsontext.Int(int64(d)))
		if err != nil {
			return fmt.Errorf("writing the duration: %w", err)
		}

		return nil
	}))
}
