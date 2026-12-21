package postgresstore_test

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
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/postgresstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/pgfake"
)

type pairPEM struct{ CertPEM, KeyPEM []byte }

type newCase struct {
	wantErr error
	name    string
	wantMsg string
	cfg     postgresstore.Config
}

type newPoolCase struct {
	wantErr error
	name    string
	cfg     postgresstore.Config
	wantMax int32
}

func pgNewCasesA(secret storekit.Secret) []newCase {
	return []newCase{
		{name: "a valid setting", cfg: postgresstore.Config{URI: secret, Tracing: tracing.Providers{
			TracerProvider: nil,
			MeterProvider:  nil,
			Propagator:     nil,
		}, Logger: nil, Client: nil, Columns: postgresstore.Columns{
			FlagName: "",
			Flagset:  "",
			Config:   "",
		}, CABundlePEM: nil, Timing: deltaset.Config{
			Elapsed:        nil,
			Mode:           0,
			Overlap:        0,
			BackstopEvery:  0,
			ReconcileEvery: 0,
			StaleGrace:     0,
		}, MinTLSVersion: 0, RequestTimeout: 0}},
		{
			name: "a key value connection string",
			cfg: postgresstore.Config{
				URI: storekit.NewSecret(testsecret.Decode("aG9zdD0xMjcuMC4wLjEgZGJuYW1lPWZsYWdz")),
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Logger: nil,
				Client: nil,
				Columns: postgresstore.Columns{
					FlagName: "",
					Flagset:  "",
					Config:   "",
				},
				CABundlePEM: nil,
				Timing: deltaset.Config{
					Elapsed:        nil,
					Mode:           0,
					Overlap:        0,
					BackstopEvery:  0,
					ReconcileEvery: 0,
					StaleGrace:     0,
				},
				MinTLSVersion:  0,
				RequestTimeout: 0,
			},
		},
		{
			name: "the columns are set",
			cfg: postgresstore.Config{
				URI: secret, Columns: postgresstore.Columns{FlagName: "key", Flagset: "fs", Config: colBody},
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Logger:      nil,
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
				MinTLSVersion:  0,
				RequestTimeout: 0,
			},
		},
		{
			name: "a request timeout at the bound",
			cfg: postgresstore.Config{
				URI:            secret,
				RequestTimeout: storekit.MaxCloudRequestTimeout,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Logger: nil,
				Client: nil,
				Columns: postgresstore.Columns{
					FlagName: "",
					Flagset:  "",
					Config:   "",
				},
				CABundlePEM: nil,
				Timing: deltaset.Config{
					Elapsed:        nil,
					Mode:           0,
					Overlap:        0,
					BackstopEvery:  0,
					ReconcileEvery: 0,
					StaleGrace:     0,
				},
				MinTLSVersion: 0,
			},
		},
		{
			name:    "no URI",
			cfg:     postgresstore.Config{},
			wantErr: objectstore.ErrInvalidConfig,
			wantMsg: "URI is required",
		},
		{
			name: "a negative request timeout",
			cfg: postgresstore.Config{URI: secret, RequestTimeout: -time.Second, Tracing: tracing.Providers{
				TracerProvider: nil,
				MeterProvider:  nil,
				Propagator:     nil,
			}, Logger: nil, Client: nil, Columns: postgresstore.Columns{
				FlagName: "",
				Flagset:  "",
				Config:   "",
			}, CABundlePEM: nil, Timing: deltaset.Config{
				Elapsed:        nil,
				Mode:           0,
				Overlap:        0,
				BackstopEvery:  0,
				ReconcileEvery: 0,
				StaleGrace:     0,
			}, MinTLSVersion: 0},
			wantErr: objectstore.ErrInvalidConfig,
			wantMsg: "request timeout",
		},
		{
			name: "a request timeout over the bound",
			cfg: postgresstore.Config{
				URI:            secret,
				RequestTimeout: storekit.MaxCloudRequestTimeout + 1,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Logger: nil,
				Client: nil,
				Columns: postgresstore.Columns{
					FlagName: "",
					Flagset:  "",
					Config:   "",
				},
				CABundlePEM: nil,
				Timing: deltaset.Config{
					Elapsed:        nil,
					Mode:           0,
					Overlap:        0,
					BackstopEvery:  0,
					ReconcileEvery: 0,
					StaleGrace:     0,
				},
				MinTLSVersion: 0,
			},
			wantErr: objectstore.ErrInvalidConfig,
			wantMsg: "request timeout",
		},
		{
			name: "a flag name column that is a statement",
			cfg: postgresstore.Config{
				URI: secret, Columns: postgresstore.Columns{FlagName: `x"; DROP TABLE flags; --`},
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Logger:      nil,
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
				MinTLSVersion:  0,
				RequestTimeout: 0,
			},
		},
	}
}

func pgNewCasesB(uri string) []newCase {
	secret := storekit.NewSecret(uri)

	return []newCase{
		{
			name: "a flag set column with a dot and a dash",
			cfg: postgresstore.Config{
				URI:     secret,
				Columns: postgresstore.Columns{Flagset: "a.b-c"},
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Logger:      nil,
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
				MinTLSVersion:  0,
				RequestTimeout: 0,
			},
		},
		{
			name: "a flag name column with a NUL",
			cfg: postgresstore.Config{
				URI:     secret,
				Columns: postgresstore.Columns{FlagName: "a\x00b"},
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Logger:      nil,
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
				MinTLSVersion:  0,
				RequestTimeout: 0,
			},
			wantErr: objectstore.ErrInvalidConfig,
			wantMsg: msgColumn,
		},
		{
			name: "a config column that is no UTF-8",
			cfg: postgresstore.Config{
				URI:     secret,
				Columns: postgresstore.Columns{Config: "a\xffb"},
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Logger:      nil,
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
				MinTLSVersion:  0,
				RequestTimeout: 0,
			},
			wantErr: objectstore.ErrInvalidConfig,
			wantMsg: msgColumn,
		},
		{
			name: "a config column that is too long",
			cfg: postgresstore.Config{
				URI:     secret,
				Columns: postgresstore.Columns{Config: strings.Repeat("c", 64)},
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Logger:      nil,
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
				MinTLSVersion:  0,
				RequestTimeout: 0,
			},
			wantErr: objectstore.ErrInvalidConfig,
			wantMsg: msgColumn,
		},
		{
			name: "a string that is no connection string",
			cfg: postgresstore.Config{
				URI: storekit.NewSecret(
					testsecret.Decode(
						"cG9zdGdyZXM6Ly91c2VyOg==",
					) + testsecret.Decode(
						"cGxhbnRlZA==",
					) + "@host:notaport/db",
				),
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Logger: nil,
				Client: nil,
				Columns: postgresstore.Columns{
					FlagName: "",
					Flagset:  "",
					Config:   "",
				},
				CABundlePEM: nil,
				Timing: deltaset.Config{
					Elapsed:        nil,
					Mode:           0,
					Overlap:        0,
					BackstopEvery:  0,
					ReconcileEvery: 0,
					StaleGrace:     0,
				},
				MinTLSVersion:  0,
				RequestTimeout: 0,
			},
			wantErr: postgresstore.ErrURI,
		},
		{
			name: "an option the driver refuses",
			cfg: postgresstore.Config{
				URI: storekit.NewSecret(
					"postgres://user:" + testsecret.Decode("cGxhbnRlZA==") + "@127.0.0.1/db?sslmode=bogus",
				),
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Logger: nil,
				Client: nil,
				Columns: postgresstore.Columns{
					FlagName: "",
					Flagset:  "",
					Config:   "",
				},
				CABundlePEM: nil,
				Timing: deltaset.Config{
					Elapsed:        nil,
					Mode:           0,
					Overlap:        0,
					BackstopEvery:  0,
					ReconcileEvery: 0,
					StaleGrace:     0,
				},
				MinTLSVersion:  0,
				RequestTimeout: 0,
			},
			wantErr: postgresstore.ErrURI,
		},
		{
			name: "a CA bundle without a certificate",
			cfg: postgresstore.Config{URI: secret, CABundlePEM: []byte("not a certificate"), Tracing: tracing.Providers{
				TracerProvider: nil,
				MeterProvider:  nil,
				Propagator:     nil,
			}, Logger: nil, Client: nil, Columns: postgresstore.Columns{
				FlagName: "",
				Flagset:  "",
				Config:   "",
			}, Timing: deltaset.Config{
				Elapsed:        nil,
				Mode:           0,
				Overlap:        0,
				BackstopEvery:  0,
				ReconcileEvery: 0,
				StaleGrace:     0,
			}, MinTLSVersion: 0, RequestTimeout: 0},
			wantErr: postgresstore.ErrTLS,
		},
		{
			name: "a TLS version with a TLS URI",
			cfg: postgresstore.Config{
				URI: storekit.NewSecret(uri + "?sslmode=require"), MinTLSVersion: tls.VersionTLS13,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Logger: nil,
				Client: nil,
				Columns: postgresstore.Columns{
					FlagName: "",
					Flagset:  "",
					Config:   "",
				},
				CABundlePEM: nil,
				Timing: deltaset.Config{
					Elapsed:        nil,
					Mode:           0,
					Overlap:        0,
					BackstopEvery:  0,
					ReconcileEvery: 0,
					StaleGrace:     0,
				},
				RequestTimeout: 0,
			},
		},
	}
}

func TestPostgresStore_New(t *testing.T) {
	t.Parallel()

	const uri = "postgres://127.0.0.1:5432/flags"

	secret := storekit.NewSecret(uri)

	tests := slices.Concat(pgNewCasesA(secret), pgNewCasesB(uri))

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			store, err := postgresstore.New(t.Context(), &tcase.cfg)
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

func TestPostgresStore_New_OpensNothing(t *testing.T) {
	t.Parallel()

	srv := pgfake.New(t)
	store := storeOn(t, srv.URI(reader, readerPW), nil)

	assert.Zero(t, srv.Connections(), "no connection before the first read")
	require.NoError(t, store.Close(context.Background()))
	assert.Zero(t, srv.Connections())
}

func TestPostgresStore_Format(t *testing.T) {
	t.Parallel()

	store, err := postgresstore.New(t.Context(), &postgresstore.Config{
		URI: storekit.NewSecret(
			"postgres://user:" + testsecret.Decode("cGxhbnRlZA==") + "@127.0.0.1:1/db",
		),
		Tracing: tracing.Providers{
			TracerProvider: nil,
			MeterProvider:  nil,
			Propagator:     nil,
		},
		Logger: nil,
		Client: nil,
		Columns: postgresstore.Columns{
			FlagName: "",
			Flagset:  "",
			Config:   "",
		},
		CABundlePEM: nil,
		Timing: deltaset.Config{
			Elapsed:        nil,
			Mode:           0,
			Overlap:        0,
			BackstopEvery:  0,
			ReconcileEvery: 0,
			StaleGrace:     0,
		},
		MinTLSVersion:  0,
		RequestTimeout: 0,
	})
	require.NoError(t, err)

	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

	for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%d"} {
		assert.Equal(t, "PostgresStore", sprintf(verb, store), verb)
	}

	store.CloseIdleConnections()
}

func TestPostgresStore_TLS(t *testing.T) {
	t.Parallel()

	pair := longLivedPair(t)

	serve := func(t *testing.T, maxVersion uint16) *pgfake.Server {
		t.Helper()

		cert, err := tls.X509KeyPair(pair.CertPEM, pair.KeyPEM)
		require.NoError(t, err)

		// the server speaks the old versions too, so that the lowest version of the client is what refuses them
		srv := pgfake.NewTLS(t, &tls.Config{
			Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS10, MaxVersion: maxVersion,
		})
		srv.Set("", table, goffRows()...)

		return srv
	}

	tests := []struct {
		mod        func(*postgresstore.Config)
		name       string
		suffix     string
		maxVersion uint16
		wantErr    bool
	}{
		{
			name: "the CA bundle is trusted", maxVersion: tls.VersionTLS13,
			mod: func(cfg *postgresstore.Config) { cfg.CABundlePEM = pair.CertPEM },
		},
		{name: "a server that is not verified", maxVersion: tls.VersionTLS13},
		{
			name: "the system roots do not know the server", maxVersion: tls.VersionTLS13, wantErr: true,
			suffix: "&sslmode=verify-full",
		},
		{
			name: "a server that speaks TLS 1.2 is read by default", maxVersion: tls.VersionTLS12,
			mod: func(cfg *postgresstore.Config) { cfg.CABundlePEM = pair.CertPEM },
		},
		{
			name:       "a lowest version of TLS 1.3 refuses a server of TLS 1.2",
			maxVersion: tls.VersionTLS12,
			wantErr:    true,
			mod:        func(cfg *postgresstore.Config) { cfg.CABundlePEM, cfg.MinTLSVersion = pair.CertPEM, tls.VersionTLS13 },
		},
		{
			name: "a lowest version of TLS 1.3 reads a server of TLS 1.3", maxVersion: tls.VersionTLS13,
			mod: func(cfg *postgresstore.Config) { cfg.MinTLSVersion = tls.VersionTLS13 },
		},
		{
			name:       "TLS 1.2 is the floor: a lowest version below it is lifted",
			maxVersion: tls.VersionTLS11,
			wantErr:    true,
			mod:        func(cfg *postgresstore.Config) { cfg.CABundlePEM, cfg.MinTLSVersion = pair.CertPEM, tls.VersionTLS10 },
		},
		{
			name: "TLS 1.2 is the floor also without a CA bundle", maxVersion: tls.VersionTLS11, wantErr: true,
			mod: func(cfg *postgresstore.Config) { cfg.MinTLSVersion = tls.VersionTLS10 },
		},
		{
			name:       "a lowest version of TLS 1.3 without a CA bundle refuses a server of TLS 1.2",
			maxVersion: tls.VersionTLS12,
			wantErr:    true,
			mod:        func(cfg *postgresstore.Config) { cfg.MinTLSVersion = tls.VersionTLS13 },
		},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			srv := serve(t, tcase.maxVersion)
			store := storeOn(t, srv.URI(reader, readerPW)+tcase.suffix, tcase.mod)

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

	t.Run("a CA bundle turns TLS on and checks the server name", func(t *testing.T) {
		t.Parallel()

		srv := serve(t, tls.VersionTLS13)
		uri := strings.Replace(srv.URI(reader, readerPW), "sslmode=require", "sslmode=disable", 1)

		obj, err := read(
			t.Context(),
			storeOn(t, uri, func(cfg *postgresstore.Config) { cfg.CABundlePEM = pair.CertPEM }),
			keyFlags,
			"",
		)
		require.NoError(t, err)
		assert.JSONEq(t, goffWant, string(obj.Bytes))

		// the name of the server is not in the certificate: the bundle that signs it is not enough
		named := strings.Replace(uri, "127.0.0.1", "localhost", 1)

		_, err = read(
			t.Context(),
			storeOn(t, named, func(cfg *postgresstore.Config) { cfg.CABundlePEM = pair.CertPEM }),
			keyFlags,
			"",
		)
		require.ErrorIs(t, err, postgresstore.ErrUnavailable)
	})

	t.Run("a CA bundle does not fall back to a connection without TLS", func(t *testing.T) {
		t.Parallel()

		srv := pgfake.New(t)
		srv.Set("", table, goffRows()...)

		uri := strings.Replace(srv.URI(reader, readerPW), "sslmode=disable", "sslmode=prefer", 1)

		_, err := read(
			t.Context(),
			storeOn(t, uri, func(cfg *postgresstore.Config) { cfg.CABundlePEM = pair.CertPEM }),
			keyFlags,
			"",
		)
		require.ErrorIs(t, err, postgresstore.ErrUnavailable)

		obj, err := read(t.Context(), storeOn(t, uri, nil), keyFlags, "")
		require.NoError(t, err, "without the bundle the URI decides: prefer falls back")
		assert.JSONEq(t, goffWant, string(obj.Bytes))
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

func newPoolCasesA() []newPoolCase {
	return []newPoolCase{
		{
			name: "a valid setting",
			cfg: postgresstore.Config{
				URI: storekit.NewSecret(testsecret.Decode("cG9zdGdyZXM6Ly8xMjcuMC4wLjE6NTQzMi9mbGFncw==")),
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Logger: nil,
				Client: nil,
				Columns: postgresstore.Columns{
					FlagName: "",
					Flagset:  "",
					Config:   "",
				},
				CABundlePEM: nil,
				Timing: deltaset.Config{
					Elapsed:        nil,
					Mode:           0,
					Overlap:        0,
					BackstopEvery:  0,
					ReconcileEvery: 0,
					StaleGrace:     0,
				},
				MinTLSVersion:  0,
				RequestTimeout: 0,
			},
			wantMax: 4,
		},
		{
			name: "pool_max_conns of the URI stands",
			cfg: postgresstore.Config{
				URI: storekit.NewSecret(testsecret.Decode(
					"cG9zdGdyZXM6Ly8xMjcuMC4wLjE6NTQzMi9mbGFncz9wb29sX21heF9jb25ucz0y",
				)),
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Logger: nil,
				Client: nil,
				Columns: postgresstore.Columns{
					FlagName: "",
					Flagset:  "",
					Config:   "",
				},
				CABundlePEM: nil,
				Timing: deltaset.Config{
					Elapsed:        nil,
					Mode:           0,
					Overlap:        0,
					BackstopEvery:  0,
					ReconcileEvery: 0,
					StaleGrace:     0,
				},
				MinTLSVersion:  0,
				RequestTimeout: 0,
			},
			wantMax: 2,
		},
		{
			name: "pool_max_conns of a key value string stands",
			cfg: postgresstore.Config{
				URI: storekit.NewSecret(testsecret.Decode(
					"aG9zdD0xMjcuMC4wLjEgZGJuYW1lPWZsYWdzIHBvb2xfbWF4X2Nvbm5zPTI=",
				)),
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Logger: nil,
				Client: nil,
				Columns: postgresstore.Columns{
					FlagName: "",
					Flagset:  "",
					Config:   "",
				},
				CABundlePEM: nil,
				Timing: deltaset.Config{
					Elapsed:        nil,
					Mode:           0,
					Overlap:        0,
					BackstopEvery:  0,
					ReconcileEvery: 0,
					StaleGrace:     0,
				},
				MinTLSVersion:  0,
				RequestTimeout: 0,
			},
			wantMax: 2,
		},
		{
			name: "pool_max_conns with blanks around the equal sign stands",
			cfg: postgresstore.Config{
				URI: storekit.NewSecret(testsecret.Decode(
					"aG9zdD0xMjcuMC4wLjEgZGJuYW1lPWZsYWdzIHBvb2xfbWF4X2Nvbm5zID0gMg==",
				)),
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Logger: nil,
				Client: nil,
				Columns: postgresstore.Columns{
					FlagName: "",
					Flagset:  "",
					Config:   "",
				},
				CABundlePEM: nil,
				Timing: deltaset.Config{
					Elapsed:        nil,
					Mode:           0,
					Overlap:        0,
					BackstopEvery:  0,
					ReconcileEvery: 0,
					StaleGrace:     0,
				},
				MinTLSVersion:  0,
				RequestTimeout: 0,
			},
			wantMax: 2,
		},
		{
			name: "pool_max_conns inside a quoted value is no setting",
			cfg: postgresstore.Config{
				URI: storekit.NewSecret(testsecret.Decode(
					"aG9zdD0xMjcuMC4wLjEgZGJuYW1lPWZsYWdzIGFwcGxpY2F0aW9uX25hbWU9J3ggcG9vbF9tYXhfY29ubnM9Mic=",
				)),
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Logger: nil,
				Client: nil,
				Columns: postgresstore.Columns{
					FlagName: "",
					Flagset:  "",
					Config:   "",
				},
				CABundlePEM: nil,
				Timing: deltaset.Config{
					Elapsed:        nil,
					Mode:           0,
					Overlap:        0,
					BackstopEvery:  0,
					ReconcileEvery: 0,
					StaleGrace:     0,
				},
				MinTLSVersion:  0,
				RequestTimeout: 0,
			},
			wantMax: 4,
		},
	}
}

func newPoolCasesB() []newPoolCase {
	return []newPoolCase{
		{
			name: "pool_max_conns inside a quoted value of a URL is no setting",
			cfg: postgresstore.Config{
				URI: storekit.NewSecret(testsecret.Decode(
					"cG9zdGdyZXM6Ly8xMjcuMC4wLjE6NTQzMi9mbGFncz9hcHBsaWNhdGlvbl9uYW1lPXglMjBwb29sX21heF9jb25ucyUzRDI=",
				)),
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Logger: nil,
				Client: nil,
				Columns: postgresstore.Columns{
					FlagName: "",
					Flagset:  "",
					Config:   "",
				},
				CABundlePEM: nil,
				Timing: deltaset.Config{
					Elapsed:        nil,
					Mode:           0,
					Overlap:        0,
					BackstopEvery:  0,
					ReconcileEvery: 0,
					StaleGrace:     0,
				},
				MinTLSVersion:  0,
				RequestTimeout: 0,
			},
			wantMax: 4,
		},
		{
			name: "the client section is checked against pool_max_conns of the URI",
			cfg: postgresstore.Config{
				URI: storekit.NewSecret(testsecret.Decode(
					"cG9zdGdyZXM6Ly8xMjcuMC4wLjE6NTQzMi9mbGFncz9wb29sX21heF9jb25ucz0y",
				)),
				Client: map[string]any{"minConns": 3},
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Logger: nil,
				Columns: postgresstore.Columns{
					FlagName: "",
					Flagset:  "",
					Config:   "",
				},
				CABundlePEM: nil,
				Timing: deltaset.Config{
					Elapsed:        nil,
					Mode:           0,
					Overlap:        0,
					BackstopEvery:  0,
					ReconcileEvery: 0,
					StaleGrace:     0,
				},
				MinTLSVersion:  0,
				RequestTimeout: 0,
			},
			wantErr: objectstore.ErrInvalidConfig,
		},
		{
			name: "pool_max_conns of the URI over the bound",
			cfg: postgresstore.Config{
				URI: storekit.NewSecret(testsecret.Decode(
					"cG9zdGdyZXM6Ly8xMjcuMC4wLjE6NTQzMi9mbGFncz9wb29sX21heF9jb25ucz0yMDA=",
				)),
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Logger: nil,
				Client: nil,
				Columns: postgresstore.Columns{
					FlagName: "",
					Flagset:  "",
					Config:   "",
				},
				CABundlePEM: nil,
				Timing: deltaset.Config{
					Elapsed:        nil,
					Mode:           0,
					Overlap:        0,
					BackstopEvery:  0,
					ReconcileEvery: 0,
					StaleGrace:     0,
				},
				MinTLSVersion:  0,
				RequestTimeout: 0,
			},
			wantErr: objectstore.ErrInvalidConfig,
		},
		{
			name: "pool_min_conns of the URI below zero",
			cfg: postgresstore.Config{
				URI: storekit.NewSecret(testsecret.Decode(
					"cG9zdGdyZXM6Ly8xMjcuMC4wLjE6NTQzMi9mbGFncz9wb29sX21pbl9jb25ucz0tMw==",
				)),
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Logger: nil,
				Client: nil,
				Columns: postgresstore.Columns{
					FlagName: "",
					Flagset:  "",
					Config:   "",
				},
				CABundlePEM: nil,
				Timing: deltaset.Config{
					Elapsed:        nil,
					Mode:           0,
					Overlap:        0,
					BackstopEvery:  0,
					ReconcileEvery: 0,
					StaleGrace:     0,
				},
				MinTLSVersion:  0,
				RequestTimeout: 0,
			},
			wantErr: objectstore.ErrInvalidConfig,
		},
		{
			name: "pool_min_conns of the URI over pool_max_conns",
			cfg: postgresstore.Config{
				URI: storekit.NewSecret(testsecret.Decode(
					"cG9zdGdyZXM6Ly8xMjcuMC4wLjE6NTQzMi9mbGFncz9wb29sX21pbl9jb25ucz05JnBvb2xfbWF4X2Nvbm5zPTQ=",
				)),
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Logger: nil,
				Client: nil,
				Columns: postgresstore.Columns{
					FlagName: "",
					Flagset:  "",
					Config:   "",
				},
				CABundlePEM: nil,
				Timing: deltaset.Config{
					Elapsed:        nil,
					Mode:           0,
					Overlap:        0,
					BackstopEvery:  0,
					ReconcileEvery: 0,
					StaleGrace:     0,
				},
				MinTLSVersion:  0,
				RequestTimeout: 0,
			},
			wantErr: objectstore.ErrInvalidConfig,
		},
	}
}

func newPoolCasesC() []newPoolCase {
	return []newPoolCase{
		{
			name: "pool_max_conns of the URI over the bound is replaced by the client section",
			cfg: postgresstore.Config{
				URI: storekit.NewSecret(testsecret.Decode(
					"cG9zdGdyZXM6Ly8xMjcuMC4wLjE6NTQzMi9mbGFncz9wb29sX21heF9jb25ucz0xMDA=",
				)),
				Client: map[string]any{keyMaxConns: 3},
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Logger: nil,
				Columns: postgresstore.Columns{
					FlagName: "",
					Flagset:  "",
					Config:   "",
				},
				CABundlePEM: nil,
				Timing: deltaset.Config{
					Elapsed:        nil,
					Mode:           0,
					Overlap:        0,
					BackstopEvery:  0,
					ReconcileEvery: 0,
					StaleGrace:     0,
				},
				MinTLSVersion:  0,
				RequestTimeout: 0,
			},
			wantMax: 3,
		},
		{
			name: "the client section over the bound",
			cfg: postgresstore.Config{
				URI: storekit.NewSecret(testsecret.Decode(
					"cG9zdGdyZXM6Ly8xMjcuMC4wLjE6NTQzMi9mbGFncz9wb29sX21heF9jb25ucz0y",
				)),
				Client: map[string]any{keyMaxConns: 100},
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Logger: nil,
				Columns: postgresstore.Columns{
					FlagName: "",
					Flagset:  "",
					Config:   "",
				},
				CABundlePEM: nil,
				Timing: deltaset.Config{
					Elapsed:        nil,
					Mode:           0,
					Overlap:        0,
					BackstopEvery:  0,
					ReconcileEvery: 0,
					StaleGrace:     0,
				},
				MinTLSVersion:  0,
				RequestTimeout: 0,
			},
			wantErr: objectstore.ErrInvalidConfig,
		},
		{
			name: "the client section is applied",
			cfg: postgresstore.Config{
				URI: storekit.NewSecret(
					testsecret.Decode("cG9zdGdyZXM6Ly8xMjcuMC4wLjE6NTQzMi9mbGFncw=="),
				),
				Client: map[string]any{keyMaxConns: 3},
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Logger: nil,
				Columns: postgresstore.Columns{
					FlagName: "",
					Flagset:  "",
					Config:   "",
				},
				CABundlePEM: nil,
				Timing: deltaset.Config{
					Elapsed:        nil,
					Mode:           0,
					Overlap:        0,
					BackstopEvery:  0,
					ReconcileEvery: 0,
					StaleGrace:     0,
				},
				MinTLSVersion:  0,
				RequestTimeout: 0,
			},
			wantMax: 3,
		},
		{name: "no URI", cfg: postgresstore.Config{}, wantErr: objectstore.ErrInvalidConfig},
		{
			name: "a URI the driver cannot parse",
			cfg: postgresstore.Config{
				URI: storekit.NewSecret(testsecret.Decode("cG9zdGdyZXM6Ly91QGg6bm90YXBvcnQvZGI=")),
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Logger: nil,
				Client: nil,
				Columns: postgresstore.Columns{
					FlagName: "",
					Flagset:  "",
					Config:   "",
				},
				CABundlePEM: nil,
				Timing: deltaset.Config{
					Elapsed:        nil,
					Mode:           0,
					Overlap:        0,
					BackstopEvery:  0,
					ReconcileEvery: 0,
					StaleGrace:     0,
				},
				MinTLSVersion:  0,
				RequestTimeout: 0,
			},
			wantErr: postgresstore.ErrURI,
		},
		{
			name: "a client key that does not exist",
			cfg: postgresstore.Config{
				URI: storekit.NewSecret(
					testsecret.Decode("cG9zdGdyZXM6Ly8xMjcuMC4wLjE6NTQzMi9mbGFncw=="),
				),
				Client: map[string]any{"nope": 1},
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Logger: nil,
				Columns: postgresstore.Columns{
					FlagName: "",
					Flagset:  "",
					Config:   "",
				},
				CABundlePEM: nil,
				Timing: deltaset.Config{
					Elapsed:        nil,
					Mode:           0,
					Overlap:        0,
					BackstopEvery:  0,
					ReconcileEvery: 0,
					StaleGrace:     0,
				},
				MinTLSVersion:  0,
				RequestTimeout: 0,
			},
			wantErr: objectstore.ErrInvalidConfig,
		},
	}
}

func TestNewPool(t *testing.T) {
	t.Parallel()

	tests := slices.Concat(newPoolCasesA(), newPoolCasesB(), newPoolCasesC())

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			pool, err := postgresstore.NewPool(t.Context(), &tt.cfg)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Nil(t, pool)

				return
			}

			require.NoError(t, err)
			require.NotNil(t, pool)

			assert.Equal(t, tt.wantMax, pool.Config().MaxConns)

			pool.Close()
		})
	}
}
