// Package untrustedtls serves a TLS listener with a certificate that no authority signed, for the rows that prove what
// a
// client does when it cannot trust a server.
package untrustedtls

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/testhelpers"
)

// Serve listens on a free local port with a self-signed certificate, completes the handshake of each connection and
// closes it, and returns the address. The listener is closed when the test ends.
func Serve(tb testing.TB) string {
	tb.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(tb, err)

	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "127.0.0.1"}, NotBefore: time.Now().Add(-time.Hour),
		NotAfter: time.Now().Add(time.Hour), IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
	}

	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(tb, err)

	lis, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}, MinVersion: tls.VersionTLS12,
	})
	require.NoError(tb, err)

	tb.Cleanup(func() { require.NoError(tb, lis.Close()) })

	go func() {
		for {
			conn, acceptErr := lis.Accept()
			if acceptErr != nil {
				return
			}

			go func() {
				defer func() { assert.NoError(tb, conn.Close()) }()

				if tlsConn, ok := conn.(*tls.Conn); ok {
					testhelpers.LogError(tb, tlsConn.HandshakeContext(tb.Context()))
				}
			}()
		}
	}()

	return lis.Addr().String()
}
