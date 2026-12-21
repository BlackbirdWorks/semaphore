package mongostore_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/mongostore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/mongoclient"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/mongofake"
)

// failFast is the request timeout of a read that is meant to fail: the driver tries to connect until the timeout.
const failFast = 300 * time.Millisecond

// The option tls.insecureSkipVerify turns the verification of the server certificate off, and the store says so (the
// core warns once at the start and shows it in /info). A URI that does the same is refused, with no word of the URI.
// plainQuery is a query with no TLS.
const plainQuery = "appName=x"

type pairPEM struct{ CertPEM, KeyPEM []byte }

type newCase struct {
	wantErr error
	name    string
	wantMsg string
	cfg     mongostore.Config
}

func mongoNewCasesA(uri string) []newCase {
	return []newCase{
		{
			name: "a valid setting",
			cfg: mongostore.Config{URI: storekit.NewSecret(uri), Database: database, Tracing: tracing.Providers{
				TracerProvider: nil,
				MeterProvider:  nil,
				Propagator:     nil,
			}, Wait: nil, Logger: nil, Jitter: nil, DialContext: nil, Client: nil, CABundlePEM: nil, Timing: deltaset.Config{
				Elapsed:        nil,
				Mode:           0,
				Overlap:        0,
				BackstopEvery:  0,
				ReconcileEvery: 0,
				StaleGrace:     0,
			}, RequestTimeout: 0, MinTLSVersion: 0, RequireAcknowledged: false, InsecureSkipVerify: false},
		},
		{
			name: "a request timeout at the bound",
			cfg: mongostore.Config{
				URI: storekit.NewSecret(uri), Database: database, RequestTimeout: storekit.MaxCloudRequestTimeout,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Wait:        nil,
				Logger:      nil,
				Jitter:      nil,
				DialContext: nil,
				Client:      nil,
				CABundlePEM: nil,
				Timing: deltaset.Config{
					Elapsed:        nil,
					Mode:           0,
					Overlap:        0,
					BackstopEvery:  0,
					ReconcileEvery: 0,
					StaleGrace:     0,
				},
				MinTLSVersion:       0,
				RequireAcknowledged: false,
				InsecureSkipVerify:  false,
			},
		},
		{
			name: "no database", cfg: mongostore.Config{URI: storekit.NewSecret(uri), Tracing: tracing.Providers{
				TracerProvider: nil,
				MeterProvider:  nil,
				Propagator:     nil,
			},
				Wait:        nil,
				Logger:      nil,
				Jitter:      nil,
				DialContext: nil,
				Client:      nil,
				Database:    "",
				CABundlePEM: nil,
				Timing: deltaset.Config{
					Elapsed:        nil,
					Mode:           0,
					Overlap:        0,
					BackstopEvery:  0,
					ReconcileEvery: 0,
					StaleGrace:     0,
				}, RequestTimeout: 0, MinTLSVersion: 0, RequireAcknowledged: false, InsecureSkipVerify: false},
			wantErr: objectstore.ErrInvalidConfig, wantMsg: "database",
		},
		{
			name: "a database name with a dot",
			cfg: mongostore.Config{URI: storekit.NewSecret(uri), Database: "a.b", Tracing: tracing.Providers{
				TracerProvider: nil,
				MeterProvider:  nil,
				Propagator:     nil,
			}, Wait: nil, Logger: nil, Jitter: nil, DialContext: nil, Client: nil, CABundlePEM: nil, Timing: deltaset.Config{
				Elapsed:        nil,
				Mode:           0,
				Overlap:        0,
				BackstopEvery:  0,
				ReconcileEvery: 0,
				StaleGrace:     0,
			}, RequestTimeout: 0, MinTLSVersion: 0, RequireAcknowledged: false, InsecureSkipVerify: false},
			wantErr: objectstore.ErrInvalidConfig,
			wantMsg: "database",
		},
		{
			name:    "no URI",
			cfg:     mongostore.Config{Database: database},
			wantErr: objectstore.ErrInvalidConfig, wantMsg: "URI is required",
		},
		{
			name: "a negative request timeout",
			cfg: mongostore.Config{
				URI: storekit.NewSecret(uri), Database: database, RequestTimeout: -time.Second,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Wait:        nil,
				Logger:      nil,
				Jitter:      nil,
				DialContext: nil,
				Client:      nil,
				CABundlePEM: nil,
				Timing: deltaset.Config{
					Elapsed:        nil,
					Mode:           0,
					Overlap:        0,
					BackstopEvery:  0,
					ReconcileEvery: 0,
					StaleGrace:     0,
				},
				MinTLSVersion:       0,
				RequireAcknowledged: false,
				InsecureSkipVerify:  false,
			},
			wantErr: objectstore.ErrInvalidConfig, wantMsg: "request timeout",
		},
		{
			name: "a negative overlap",
			cfg: mongostore.Config{
				URI: storekit.NewSecret(uri), Database: database, Timing: deltaset.Config{Overlap: -time.Second},
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Wait:                nil,
				Logger:              nil,
				Jitter:              nil,
				DialContext:         nil,
				Client:              nil,
				CABundlePEM:         nil,
				RequestTimeout:      0,
				MinTLSVersion:       0,
				RequireAcknowledged: false,
				InsecureSkipVerify:  false,
			},
			wantErr: deltaset.ErrInvalidConfig, wantMsg: "overlap",
		},
	}
}

func mongoNewCasesB(uri string) []newCase {
	return []newCase{
		{
			name: "a request timeout over the bound",
			cfg: mongostore.Config{
				URI: storekit.NewSecret(uri), Database: database, RequestTimeout: storekit.MaxCloudRequestTimeout + 1,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Wait:        nil,
				Logger:      nil,
				Jitter:      nil,
				DialContext: nil,
				Client:      nil,
				CABundlePEM: nil,
				Timing: deltaset.Config{
					Elapsed:        nil,
					Mode:           0,
					Overlap:        0,
					BackstopEvery:  0,
					ReconcileEvery: 0,
					StaleGrace:     0,
				},
				MinTLSVersion:       0,
				RequireAcknowledged: false,
				InsecureSkipVerify:  false,
			},
			wantErr: objectstore.ErrInvalidConfig, wantMsg: "request timeout",
		},
		{
			name: "a scheme that is no MongoDB scheme",
			cfg: mongostore.Config{
				URI: storekit.NewSecret(
					"http://user:" + testsecret.Decode("cGxhbnRlZA==") + "@host",
				),
				Database: database,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Wait:        nil,
				Logger:      nil,
				Jitter:      nil,
				DialContext: nil,
				Client:      nil,
				CABundlePEM: nil,
				Timing: deltaset.Config{
					Elapsed:        nil,
					Mode:           0,
					Overlap:        0,
					BackstopEvery:  0,
					ReconcileEvery: 0,
					StaleGrace:     0,
				},
				RequestTimeout:      0,
				MinTLSVersion:       0,
				RequireAcknowledged: false,
				InsecureSkipVerify:  false,
			},
			wantErr: mongostore.ErrURI,
		},
		{
			name: "an option the driver refuses",
			cfg: mongostore.Config{
				URI: storekit.NewSecret(
					"mongodb://user:" + testsecret.Decode("cGxhbnRlZA==") + "@127.0.0.1/?maxPoolSize=-5",
				), Database: database,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Wait:        nil,
				Logger:      nil,
				Jitter:      nil,
				DialContext: nil,
				Client:      nil,
				CABundlePEM: nil,
				Timing: deltaset.Config{
					Elapsed:        nil,
					Mode:           0,
					Overlap:        0,
					BackstopEvery:  0,
					ReconcileEvery: 0,
					StaleGrace:     0,
				},
				RequestTimeout:      0,
				MinTLSVersion:       0,
				RequireAcknowledged: false,
				InsecureSkipVerify:  false,
			},
			wantErr: mongostore.ErrURI,
		},
		{
			name: "a CA bundle without a certificate",
			cfg: mongostore.Config{
				URI: storekit.NewSecret(uri), Database: database, CABundlePEM: []byte("not a certificate"),
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Wait:        nil,
				Logger:      nil,
				Jitter:      nil,
				DialContext: nil,
				Client:      nil,
				Timing: deltaset.Config{
					Elapsed:        nil,
					Mode:           0,
					Overlap:        0,
					BackstopEvery:  0,
					ReconcileEvery: 0,
					StaleGrace:     0,
				},
				RequestTimeout:      0,
				MinTLSVersion:       0,
				RequireAcknowledged: false,
				InsecureSkipVerify:  false,
			},
			wantErr: mongostore.ErrTLS,
		},
		{
			name: "a TLS version with a TLS URI",
			cfg: mongostore.Config{
				URI: storekit.NewSecret(uri + "/?tls=true"), Database: database, MinTLSVersion: tls.VersionTLS13,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Wait:        nil,
				Logger:      nil,
				Jitter:      nil,
				DialContext: nil,
				Client:      nil,
				CABundlePEM: nil,
				Timing: deltaset.Config{
					Elapsed:        nil,
					Mode:           0,
					Overlap:        0,
					BackstopEvery:  0,
					ReconcileEvery: 0,
					StaleGrace:     0,
				},
				RequestTimeout:      0,
				RequireAcknowledged: false,
				InsecureSkipVerify:  false,
			},
		},
	}
}

func TestMongoStore_New(t *testing.T) {
	t.Parallel()

	const uri = "mongodb://127.0.0.1:27017"

	tests := slices.Concat(mongoNewCasesA(uri), mongoNewCasesB(uri))

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			store, err := mongostore.New(&tcase.cfg)
			if tcase.wantErr == nil {
				require.NoError(t, err)
				require.NoError(t, store.Close(context.Background()))

				return
			}

			require.ErrorIs(t, err, tcase.wantErr)
			assert.Nil(t, store)
			assert.Contains(t, err.Error(), tcase.wantMsg)
			assert.NotContains(t, err.Error(), "planted", "an error never quotes the URI")
		})
	}
}

func TestMongoStore_Format(t *testing.T) {
	t.Parallel()

	store, err := mongostore.New(&mongostore.Config{
		URI: storekit.NewSecret(
			"mongodb://user:" + testsecret.Decode("cGxhbnRlZA==") + "@127.0.0.1:1",
		), Database: database,
		Tracing: tracing.Providers{
			TracerProvider: nil,
			MeterProvider:  nil,
			Propagator:     nil,
		},
		Wait:        nil,
		Logger:      nil,
		Jitter:      nil,
		DialContext: nil,
		Client:      nil,
		CABundlePEM: nil,
		Timing: deltaset.Config{
			Elapsed:        nil,
			Mode:           0,
			Overlap:        0,
			BackstopEvery:  0,
			ReconcileEvery: 0,
			StaleGrace:     0,
		},
		RequestTimeout:      0,
		MinTLSVersion:       0,
		RequireAcknowledged: false,
		InsecureSkipVerify:  false,
	})
	require.NoError(t, err)

	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

	for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%d"} {
		assert.Equal(t, "MongoStore{flags}", sprintf(verb, store), verb)
	}
}

func TestMongoStore_TLS(t *testing.T) {
	t.Parallel()

	pair := longLivedPair(t)

	serve := func(t *testing.T, maxVersion uint16) *mongofake.Server {
		t.Helper()

		cert, err := tls.X509KeyPair(pair.CertPEM, pair.KeyPEM)
		require.NoError(t, err)

		srv := mongofake.NewTLS(t, &tls.Config{Certificates: []tls.Certificate{cert}, MaxVersion: maxVersion})
		srv.Set(database, collection, goffDocs()...)

		return srv
	}

	tests := []struct {
		mod        func(*mongostore.Config)
		name       string
		maxVersion uint16
		wantErr    bool
	}{
		{
			name:       "the CA bundle is trusted",
			maxVersion: tls.VersionTLS13,
			mod:        func(cfg *mongostore.Config) { cfg.CABundlePEM = pair.CertPEM },
		},
		{
			name: "the system roots do not know the server", maxVersion: tls.VersionTLS13, wantErr: true,
			mod: func(cfg *mongostore.Config) { cfg.RequestTimeout = failFast },
		},
		{
			name: "a server that speaks TLS 1.2 is read by default", maxVersion: tls.VersionTLS12,
			mod: func(cfg *mongostore.Config) { cfg.CABundlePEM = pair.CertPEM },
		},
		{
			name:       "a lowest version of TLS 1.3 refuses a server of TLS 1.2",
			maxVersion: tls.VersionTLS12,
			wantErr:    true,
			mod: func(cfg *mongostore.Config) {
				cfg.CABundlePEM, cfg.MinTLSVersion, cfg.RequestTimeout = pair.CertPEM, tls.VersionTLS13, failFast
			},
		},
		{
			name: "a lowest version of TLS 1.3 reads a server of TLS 1.3", maxVersion: tls.VersionTLS13,
			mod: func(cfg *mongostore.Config) { cfg.CABundlePEM = pair.CertPEM; cfg.MinTLSVersion = tls.VersionTLS13 },
		},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			srv := serve(t, tcase.maxVersion)
			store := storeOn(t, srv.URI(), tcase.mod)

			obj, err := read(t.Context(), store, keyFlags, "")
			if tcase.wantErr {
				fetch, ok := errors.AsType[*objectstore.FetchError](err)
				require.True(t, ok, "%v", err)
				assert.Equal(t, objectstore.ReasonError, fetch.Reason)
				assert.True(t, fetch.Retryable)

				return
			}

			require.NoError(t, err)
			assert.JSONEq(t, goffWant, string(obj.Bytes))
		})
	}

	t.Run("a CA bundle turns TLS on for a URI without tls=true", func(t *testing.T) {
		t.Parallel()

		srv := serve(t, tls.VersionTLS13)
		store := storeOn(t, "mongodb://"+srv.Host(), func(cfg *mongostore.Config) { cfg.CABundlePEM = pair.CertPEM })

		_, err := read(t.Context(), store, keyFlags, "")
		require.NoError(t, err)
	})
}

// longLivedPair is a self-signed certificate for 127.0.0.1 that is valid from 2000 to 2100: the driver checks it
// against the real clock, which the tests do not control.
func longLivedPair(t *testing.T) pairPEM {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "semaphore-test"},
		NotBefore: time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC), NotAfter: time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true, IsCA: true, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
	}

	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)

	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)

	return pairPEM{
		CertPEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		KeyPEM:  pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}),
	}
}

func sprintf(verb string, value any) string { return strings.TrimSpace(fmtSprintf(verb, value)) }

func TestMongoStore_New_InsecureTLS(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr  error
		name     string
		query    string
		insecure bool
		want     bool
	}{
		{name: "option on", query: "tls=true", insecure: true, want: true},
		{name: "plain TLS", query: "tls=true"},
		{name: "no TLS", query: plainQuery},
		{name: "tlsInsecure false", query: "tls=true&tlsInsecure=false"},
		{name: "tlsInsecure", query: "tls=true&tlsInsecure=true", wantErr: mongoclient.ErrInsecureURI},
		{name: "sslInsecure", query: "ssl=true&sslInsecure=true", wantErr: mongoclient.ErrInsecureURI},
		{
			name: "invalid certificates", query: "tls=true&tlsAllowInvalidCertificates=true",
			wantErr: mongoclient.ErrInsecureURI,
		},
		{
			name: "invalid hostnames", query: "tls=true&tlsAllowInvalidHostnames=true",
			wantErr: mongoclient.ErrInsecureURI,
		},
		{name: "option without TLS", query: plainQuery, insecure: true, wantErr: mongoclient.ErrInsecureWithoutTLS},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logger, logs := capturedLogger()
			uri := "mongodb://planted-user:" + testsecret.Decode(
				"cGxhbnRlZC1zZWNyZXQ=",
			) + "@127.0.0.1:27017/?" + tt.query

			store, err := mongostore.New(&mongostore.Config{
				URI: storekit.NewSecret(uri), Database: database, Logger: logger, InsecureSkipVerify: tt.insecure,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Wait:        nil,
				Jitter:      nil,
				DialContext: nil,
				Client:      nil,
				CABundlePEM: nil,
				Timing: deltaset.Config{
					Elapsed:        nil,
					Mode:           0,
					Overlap:        0,
					BackstopEvery:  0,
					ReconcileEvery: 0,
					StaleGrace:     0,
				},
				RequestTimeout:      0,
				MinTLSVersion:       0,
				RequireAcknowledged: false,
			})
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
				assert.NotContains(t, err.Error(), "planted")
				assert.Contains(t, err.Error(), "tls.insecureSkipVerify")

				return
			}

			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, store.Close(context.WithoutCancel(t.Context()))) })

			assert.Equal(t, tt.want, store.InsecureTLS())
			assert.NotContains(t, logs.String(), "planted")
			assert.Empty(t, logs.String(), "the store does not log it: the core does")
		})
	}
}

// A URI that the driver cannot parse is refused without a word of it in the error.
func TestMongoStore_New_UnparsableURI(t *testing.T) {
	t.Parallel()

	_, err := mongostore.New(&mongostore.Config{
		URI: storekit.NewSecret(
			"mongodb://planted-user:" + testsecret.Decode(
				"cGxhbnRlZC1zZWNyZXQ=",
			) + "@127.0.0.1:27017/?tls=true&tlsInsecure=%zz",
		),
		Database: database,
		Tracing: tracing.Providers{
			TracerProvider: nil,
			MeterProvider:  nil,
			Propagator:     nil,
		},
		Wait:        nil,
		Logger:      nil,
		Jitter:      nil,
		DialContext: nil,
		Client:      nil,
		CABundlePEM: nil,
		Timing: deltaset.Config{
			Elapsed:        nil,
			Mode:           0,
			Overlap:        0,
			BackstopEvery:  0,
			ReconcileEvery: 0,
			StaleGrace:     0,
		},
		RequestTimeout:      0,
		MinTLSVersion:       0,
		RequireAcknowledged: false,
		InsecureSkipVerify:  false,
	})
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "planted")
}

func TestMongoStore_NewClient_Acknowledged(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		uri     string
		require bool
	}{
		{
			name:    "w=0 refused for a writer",
			uri:     "mongodb://127.0.0.1:1/?w=0",
			require: true,
			wantErr: mongostore.ErrUnacknowledged,
		},
		{name: "w=0 kept for another use", uri: "mongodb://127.0.0.1:1/?w=0"},
		{name: "w=1 passes", uri: "mongodb://127.0.0.1:1/?w=1", require: true},
		{name: "majority with journaling passes", uri: "mongodb://127.0.0.1:1/?w=majority&journal=true", require: true},
		{name: "default passes", uri: "mongodb://127.0.0.1:1/", require: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client, err := mongostore.NewClient(&mongostore.Config{
				URI: storekit.NewSecret(tt.uri), Database: "db", RequireAcknowledged: tt.require,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Wait:        nil,
				Logger:      nil,
				Jitter:      nil,
				DialContext: nil,
				Client:      nil,
				CABundlePEM: nil,
				Timing: deltaset.Config{
					Elapsed:        nil,
					Mode:           0,
					Overlap:        0,
					BackstopEvery:  0,
					ReconcileEvery: 0,
					StaleGrace:     0,
				},
				RequestTimeout:     0,
				MinTLSVersion:      0,
				InsecureSkipVerify: false,
			})

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
				assert.NotContains(t, err.Error(), "127.0.0.1")

				return
			}

			require.NoError(t, err)
			require.NoError(t, client.Disconnect(t.Context()))
		})
	}
}
