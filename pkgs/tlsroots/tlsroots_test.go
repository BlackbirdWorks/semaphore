package tlsroots_test

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/tlsroots"
)

var errBoom = errors.New("boom")

func TestPool(t *testing.T) {
	t.Parallel()

	server := httptest.NewTLSServer(nil)
	t.Cleanup(server.Close)

	good := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})

	tests := []struct {
		wantErr error
		name    string
		in      []byte
	}{
		{name: "a certificate", in: good},
		{name: "no bytes", wantErr: tlsroots.ErrNoCertificate},
		{name: "text that is no PEM", in: []byte("hello"), wantErr: tlsroots.ErrNoCertificate},
		{
			name:    "a PEM block that is no certificate",
			in:      pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: []byte("x")}),
			wantErr: tlsroots.ErrNoCertificate,
		},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			pool, err := tlsroots.Pool(tcase.in)
			if tcase.wantErr != nil {
				require.ErrorIs(t, err, tcase.wantErr)
				assert.Nil(t, pool)

				return
			}

			require.NoError(t, err)
			assert.NotNil(t, pool)
		})
	}
}

func TestPoolTrustsTheBundle(t *testing.T) {
	t.Parallel()

	server := httptest.NewTLSServer(nil)
	t.Cleanup(server.Close)

	pool, err := tlsroots.Pool(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}))
	require.NoError(t, err)

	_, err = server.Certificate().Verify(x509.VerifyOptions{Roots: pool, DNSName: "example.com"})
	require.NoError(t, err)
}

func TestCertificateDER(t *testing.T) {
	t.Parallel()

	block := func(kind, body string) []byte { return pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: []byte(body)}) }
	first, second := block("CERTIFICATE", "one"), block("CERTIFICATE", "two")
	key := block("PRIVATE KEY", "k")

	tests := []struct {
		name string
		want string
		in   []byte
	}{
		{name: "no bytes"},
		{name: "text that is no PEM", in: []byte("hello")},
		{name: "a key alone", in: key},
		{name: "certificates in order", in: slices.Concat(first, second), want: "onetwo"},
		{name: "a combined file", in: slices.Concat(key, first, []byte("note\n"), key, second), want: "onetwo"},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tcase.want, string(tlsroots.CertificateDER(tcase.in)))
		})
	}
}

func TestIsCertError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err  error
		name string
		want bool
	}{
		{name: "nil"},
		{name: "a plain error", err: errBoom},
		{name: "a TLS alert", err: tls.AlertError(40)},
		{name: "a verification error", err: &tls.CertificateVerificationError{Err: errBoom}, want: true},
		{name: "an unknown authority", err: x509.UnknownAuthorityError{}, want: true},
		{name: "a host name mismatch", err: x509.HostnameError{Host: "a"}, want: true},
		{name: "an invalid certificate", err: x509.CertificateInvalidError{Reason: x509.Expired}, want: true},
		{name: "a wrapped one", err: fmt.Errorf("dial: %w", x509.UnknownAuthorityError{}), want: true},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tcase.want, tlsroots.IsCertError(tcase.err))
		})
	}
}
