package tlscert_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/tlscert"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/testhelpers/tlstest"
)

const (
	relayHost     = "relay-1"
	bindIP        = "10.1.2.3"
	localhostName = "localhost"
	loopbackV4    = "127.0.0.1"
	extraHost     = "relay.internal"
	loopbackV6    = "::1"
	otherIP       = "192.168.0.9"
)

var errNoHostname = errors.New("no host name")

// served is the leaf the store hands to a handshake.
func served(t *testing.T, store *tlscert.Store) *tls.Certificate {
	t.Helper()

	cert, err := store.TLSConfig(tls.VersionTLS12).GetCertificate(&tls.ClientHelloInfo{})
	require.NoError(t, err)

	return cert
}

func TestNewSelfSigned(t *testing.T) {
	t.Parallel()

	tests := []struct {
		hostname     func() (string, error)
		name         string
		bindHost     string
		hosts        []string
		wantDNSNames []string
		wantIPs      []string
		wantNames    []string
	}{
		{
			name: "defaults", hostname: func() (string, error) { return relayHost, nil },
			wantDNSNames: []string{localhostName, relayHost},
			wantIPs:      []string{loopbackV4, loopbackV6},
			wantNames:    []string{localhostName, relayHost, loopbackV4, loopbackV6},
		},
		{
			name: "specific bind address and extra hosts", hostname: func() (string, error) { return relayHost, nil },
			bindHost: bindIP, hosts: []string{extraHost, otherIP, " ", extraHost, localhostName},
			wantDNSNames: []string{localhostName, relayHost, extraHost},
			wantIPs:      []string{loopbackV4, loopbackV6, bindIP, otherIP},
			wantNames: []string{
				localhostName, relayHost, extraHost, loopbackV4, loopbackV6, bindIP, otherIP,
			},
		},
		{
			name: "unspecified bind address is no name", hostname: func() (string, error) { return relayHost, nil },
			bindHost:     "0.0.0.0",
			wantDNSNames: []string{localhostName, relayHost},
			wantIPs:      []string{loopbackV4, loopbackV6},
			wantNames:    []string{localhostName, relayHost, loopbackV4, loopbackV6},
		},
		{
			name: "loopback bind address is not repeated", hostname: func() (string, error) { return "", nil },
			bindHost:     loopbackV4,
			wantDNSNames: []string{localhostName},
			wantIPs:      []string{loopbackV4, loopbackV6},
			wantNames:    []string{localhostName, loopbackV4, loopbackV6},
		},
		{
			name:         "host name that can not be read is left out",
			hostname:     func() (string, error) { return "", errNoHostname },
			wantDNSNames: []string{localhostName},
			wantIPs:      []string{loopbackV4, loopbackV6},
			wantNames:    []string{localhostName, loopbackV4, loopbackV6},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, err := tlscert.NewSelfSigned(tlscert.SelfSignedConfig{
				Now: clocktest.Instant, Hostname: tt.hostname, BindHost: tt.bindHost, Hosts: tt.hosts,
			})
			require.NoError(t, err)

			cert := served(t, store)
			leaf := cert.Leaf
			require.NotNil(t, leaf)

			var ips []string
			for _, ip := range leaf.IPAddresses {
				ips = append(ips, ip.String())
			}

			assert.Equal(t, tt.wantDNSNames, leaf.DNSNames)
			assert.Equal(t, tt.wantIPs, ips)
			assert.Equal(t, tt.wantNames, store.Info().Names)

			// a server certificate that is not a CA, with a random serial number and an ECDSA P-256 key
			assert.False(t, leaf.IsCA)
			assert.True(t, leaf.BasicConstraintsValid)
			assert.Equal(t, x509.KeyUsageDigitalSignature, leaf.KeyUsage)
			assert.Equal(t, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, leaf.ExtKeyUsage)
			assert.Positive(t, leaf.SerialNumber.Sign())

			key, ok := cert.PrivateKey.(*ecdsa.PrivateKey)
			require.True(t, ok)
			assert.Equal(t, elliptic.P256(), key.Curve)

			// valid for a year from the start, with a few minutes of margin before it
			assert.Equal(t, clocktest.Instant().Add(tlscert.Validity).Unix(), leaf.NotAfter.Unix())
			assert.Equal(t, clocktest.Instant().Add(-5*time.Minute).Unix(), leaf.NotBefore.Unix())

			info := store.Info()
			sum := sha256.Sum256(leaf.Raw)
			block, _ := pem.Decode([]byte(info.PEM))
			require.NotNil(t, block)

			assert.Equal(t, hex.EncodeToString(sum[:]), info.Fingerprint)
			assert.Equal(t, tlscert.SourceSelfSigned, info.Source)
			assert.Equal(t, leaf.Raw, block.Bytes)
			assert.NotContains(t, info.PEM, "PRIVATE")
		})
	}
}

func TestNewSelfSigned_distinctCertificates(t *testing.T) {
	t.Parallel()

	first, err := tlscert.NewSelfSigned(tlscert.SelfSignedConfig{Now: clocktest.Instant})
	require.NoError(t, err)

	second, err := tlscert.NewSelfSigned(tlscert.SelfSignedConfig{Now: clocktest.Instant})
	require.NoError(t, err)

	assert.NotEqual(t, first.Info().Fingerprint, second.Info().Fingerprint)
	assert.NotZero(t, served(t, first).Leaf.SerialNumber.Cmp(served(t, second).Leaf.SerialNumber))
}

func TestNewSelfSigned_renewal(t *testing.T) {
	t.Parallel()

	start := clocktest.Instant()
	renewAt := start.Add(tlscert.Validity - tlscert.RenewBefore)

	tests := []struct {
		at          time.Time
		name        string
		wantRenewed bool
	}{
		{name: "at the start", at: start, wantRenewed: false},
		{name: "a day before the renewal point", at: renewAt.Add(-24 * time.Hour), wantRenewed: false},
		{name: "one second before the renewal point", at: renewAt.Add(-time.Second), wantRenewed: false},
		{name: "at the renewal point", at: renewAt, wantRenewed: true},
		{name: "after the first certificate ended", at: start.Add(tlscert.Validity + time.Hour), wantRenewed: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				now      atomic.Int64
				renewals atomic.Int64
				renewed  atomic.Value
			)

			now.Store(start.UnixNano())

			store, err := tlscert.NewSelfSigned(tlscert.SelfSignedConfig{
				Now: func() time.Time { return time.Unix(0, now.Load()) },
				OnRenew: func(info tlscert.Info) {
					renewals.Add(1)
					renewed.Store(info)
				},
			})
			require.NoError(t, err)

			before := store.Info()

			now.Store(tt.at.UnixNano())

			cert := served(t, store)
			after := store.Info()

			if !tt.wantRenewed {
				assert.Equal(t, before.Fingerprint, after.Fingerprint)
				assert.Zero(t, renewals.Load())

				return
			}

			assert.NotEqual(t, before.Fingerprint, after.Fingerprint)
			assert.Equal(t, int64(1), renewals.Load())
			assert.Equal(t, after, renewed.Load())
			assert.Equal(t, tt.at.Add(tlscert.Validity).Unix(), after.NotAfter.Unix())
			assert.Equal(t, after.NotAfter.Unix(), cert.Leaf.NotAfter.Unix())

			// a second handshake at the same instant does not renew again
			served(t, store)
			assert.Equal(t, int64(1), renewals.Load())
		})
	}
}

func TestNewStatic(t *testing.T) {
	t.Parallel()

	pair := tlstest.NewPair(t, 7)
	other := tlstest.NewPair(t, 8)

	tests := []struct {
		wantErr    error
		name       string
		cert       []byte
		key        []byte
		wantSerial int64
	}{
		{name: "a pair", cert: pair.CertPEM, key: pair.KeyPEM, wantSerial: 7},
		{name: "a certificate and the key of another", cert: pair.CertPEM, key: other.KeyPEM, wantErr: tlscert.ErrLoad},
		{name: "no certificate", key: pair.KeyPEM, wantErr: tlscert.ErrLoad},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, err := tlscert.NewStatic(tt.cert, tt.key)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.NotContains(t, err.Error(), "PRIVATE")

				return
			}

			require.NoError(t, err)

			cert := served(t, store)
			assert.Equal(t, tt.wantSerial, cert.Leaf.SerialNumber.Int64())

			info := store.Info()
			assert.Equal(t, tlscert.SourceEnv, info.Source)
			assert.Empty(t, info.PEM)
			assert.Equal(t, []string{localhostName, loopbackV4}, info.Names)
		})
	}
}

func TestNewSelfSigned_defaultClockAndHostname(t *testing.T) {
	t.Parallel()

	store, err := tlscert.NewSelfSigned(tlscert.SelfSignedConfig{})
	require.NoError(t, err)

	// the clock of the package is frozen at the instant of the tests
	assert.Equal(t, clocktest.Instant().Add(tlscert.Validity).Unix(), store.Info().NotAfter.Unix())
	assert.Contains(t, store.Info().Names, localhostName)
}

func TestStore_Info(t *testing.T) {
	t.Parallel()

	pair := tlstest.NewPair(t, 12)
	files := &memFS{files: map[string][]byte{certName: pair.CertPEM, keyName: pair.KeyPEM}}

	store, err := tlscert.New(tlscert.Config{
		ReadFile: files.ReadFile, Now: clocktest.Instant, CertFile: certName, KeyFile: keyName,
	})
	require.NoError(t, err)

	sum := sha256.Sum256(pair.Cert.Raw)
	info := store.Info()

	assert.Equal(t, tlscert.SourceFiles, info.Source)
	assert.Equal(t, hex.EncodeToString(sum[:]), info.Fingerprint)
	assert.Equal(t, pair.Cert.NotAfter, info.NotAfter)
	assert.Equal(t, pair.Cert.NotBefore, info.NotBefore)
	assert.Equal(t, []string{localhostName, loopbackV4}, info.Names)
	assert.Empty(t, info.PEM)
}
