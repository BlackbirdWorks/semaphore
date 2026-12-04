package tlscert_test

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/tlscert"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/testhelpers/tlstest"
)

// pemPair is a certificate and the PKCS#8 key of a signer, both PEM.
func pemPair(t *testing.T, key crypto.Signer) ([]byte, []byte) {
	t.Helper()

	template := &x509.Certificate{
		SerialNumber: big.NewInt(3), Subject: pkix.Name{CommonName: "provided"}, DNSNames: []string{localhostName},
		NotBefore: clocktest.Instant().Add(-time.Hour), NotAfter: clocktest.Instant().Add(time.Hour),
	}

	der, err := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	require.NoError(t, err)

	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)

	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
}

// A provided pair is accepted for the key types Go supports, and what is refused gives an error that names the
// problem without quoting the PEM.
func TestNewStatic_providedPairs(t *testing.T) {
	t.Parallel()

	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	_, edKey, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)

	ecCert, ecPEM := pemPair(t, ecKey)
	rsaCert, rsaPEM := pemPair(t, rsaKey)
	edCert, edPEM := pemPair(t, edKey)
	pair := tlstest.NewPair(t, 8)

	encrypted := pem.EncodeToMemory(&pem.Block{Type: "ENCRYPTED PRIVATE KEY", Bytes: []byte("secret-material-bytes")})

	tests := []struct {
		name    string
		cert    []byte
		key     []byte
		wantErr bool
	}{
		{name: "ecdsa", cert: ecCert, key: ecPEM},
		{name: "rsa", cert: rsaCert, key: rsaPEM},
		{name: "ed25519", cert: edCert, key: edPEM},
		{name: "chain of two certificates", cert: slices.Concat(ecCert, pair.CertPEM), key: ecPEM},
		{name: "key of another certificate", cert: ecCert, key: rsaPEM, wantErr: true},
		{name: "encrypted key", cert: ecCert, key: encrypted, wantErr: true},
		{name: "garbage key", cert: ecCert, key: []byte("not pem at all, secret-material-bytes"), wantErr: true},
		{name: "certificate given as the key", cert: ecCert, key: ecCert, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, loadErr := tlscert.NewStatic(tt.cert, tt.key)

			if tt.wantErr {
				require.ErrorIs(t, loadErr, tlscert.ErrLoad)
				assert.NotContains(t, loadErr.Error(), "secret-material-bytes")
				assert.NotContains(t, loadErr.Error(), "PRIVATE")
				assert.NotContains(t, loadErr.Error(), string(tt.key))

				return
			}

			require.NoError(t, loadErr)
			assert.Equal(t, tlscert.SourceEnv, store.Info().Source)
			assert.Empty(t, store.Info().PEM, "the certificate of a provided pair is not exposed")
		})
	}
}

// A certFile or keyFile that is configured and can not be read stops the start, with the path in the error.
func TestNew_missingFiles(t *testing.T) {
	t.Parallel()

	pair := tlstest.NewPair(t, 9)
	dir := t.TempDir()
	certFile, keyFile := pair.WriteFiles(t, dir)
	missing := filepath.Join(dir, "absent.pem")

	tests := []struct {
		name, cert, key, wantPath string
	}{
		{name: "certificate file", cert: missing, key: keyFile, wantPath: missing},
		{name: "key file", cert: certFile, key: missing, wantPath: missing},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, err := tlscert.New(tlscert.Config{CertFile: tt.cert, KeyFile: tt.key, Now: clocktest.Instant})
			require.ErrorIs(t, err, tlscert.ErrLoad)
			assert.Contains(t, err.Error(), tt.wantPath)
			assert.Nil(t, store)
		})
	}
}
