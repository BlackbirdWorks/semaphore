package connection_test

import (
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/secret"
)

// TestFactory_STSClientsHideWriteToOfRequestBodies pins that the STS client of an assumeRole and of a webIdentity
// connection sends its request with a body that has no WriteTo: the request is the one the HTTP client of the
// factory gets, and a body with WriteTo is the one that closes the connection under the answer (see pkgs/awsbody).
func TestFactory_STSClientsHideWriteToOfRequestBodies(t *testing.T) {
	t.Parallel()

	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("jwt-token"), 0o600))

	tests := []struct {
		name     string
		response string
		creds    connection.Credentials
	}{
		{name: "assumeRole", response: assumeRoleXML(), creds: connection.Credentials{
			Type:        connection.CredentialsAssumeRole,
			RoleARN:     testRoleARN,
			STSEndpoint: testSTSEndpoint,
			AccessKeyID: secret.New(
				testsecret.Decode("QUtJRFNSQw=="),
			),
			SecretAccessKey: secret.New(testsecret.Decode("c3Jj")),
		}},
		{name: nameWebIdentity, response: webIdentityXML, creds: connection.Credentials{
			Type: connection.CredentialsWebIdentity, RoleARN: testRoleARN, TokenFile: tokenFile,
			STSEndpoint: testSTSEndpoint,
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				mu         sync.Mutex
				bodyTypes  []bool
				stsRequest int
			)

			transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
				_, hasWriteTo := req.Body.(io.WriterTo)

				mu.Lock()

				bodyTypes = append(bodyTypes, hasWriteTo)
				stsRequest++
				mu.Unlock()

				return &http.Response{
					StatusCode: http.StatusOK, Header: http.Header{headerType: {contentXML}},
					Body: io.NopCloser(stringsReader(tt.response)), Request: req,
				}, nil
			})

			fac := connection.New(connection.WithRoundTripper(transport))
			require.NoError(t, fac.Set("a", other(func(spec *connection.S3Spec) { spec.Credentials = tt.creds })))

			cfg, err := fac.AWSConfig(t.Context(), "a")
			require.NoError(t, err)

			_, err = cfg.Credentials.Retrieve(t.Context())
			require.NoError(t, err)

			mu.Lock()
			defer mu.Unlock()

			require.Equal(t, 1, stsRequest, "the STS call was made")
			assert.Equal(t, []bool{false}, bodyTypes, "the body of the STS request has no WriteTo")
		})
	}
}
