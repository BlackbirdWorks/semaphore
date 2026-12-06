package mongoclient_test

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"

	"github.com/blackbirdworks/semaphore/pkgs/mongoclient"
	"github.com/blackbirdworks/semaphore/testhelpers/mongofake"
)

const (
	wantTimeout = 7 * time.Second
	plainURI    = "mongodb://127.0.0.1:27017"
	keyInsecure = "tlsInsecure"
)

func TestOptions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr     error
		name        string
		uri         string
		setting     mongoclient.TLS
		wantMinTLS  uint16
		wantTLSUsed bool
	}{
		{name: "plain", uri: plainURI},
		{name: "a URI that asks for TLS", uri: "mongodb://127.0.0.1:27017/?tls=true", wantTLSUsed: true,
			wantMinTLS: tls.VersionTLS12},
		{name: "the lowest version is raised", uri: "mongodb://127.0.0.1:27017/?tls=true", wantTLSUsed: true,
			setting: mongoclient.TLS{MinVersion: tls.VersionTLS13}, wantMinTLS: tls.VersionTLS13},
		{name: "the primary", uri: "mongodb://127.0.0.1:27017/?readPreference=primary"},
		{
			name:    "a secondary",
			uri:     "mongodb://127.0.0.1:27017/?readPreference=secondary",
			wantErr: mongoclient.ErrReadPreference,
		},
		{
			name:    "a nearest read",
			uri:     "mongodb://127.0.0.1:27017/?readPreference=nearest",
			wantErr: mongoclient.ErrReadPreference,
		},
		{name: "a preferred secondary", uri: "mongodb://127.0.0.1:27017/?readPreference=secondaryPreferred",
			wantErr: mongoclient.ErrReadPreference},
		{name: "a bad scheme", uri: "http://host", wantErr: mongoclient.ErrURI},
		{name: "a CA bundle without a certificate", uri: plainURI,
			setting: mongoclient.TLS{CABundlePEM: []byte("nothing")}, wantErr: mongoclient.ErrTLS},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			opts, err := mongoclient.Options(tt.uri, tt.setting, wantTimeout)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Nil(t, opts)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, readpref.PrimaryMode, opts.ReadPreference.Mode(), "every read goes to the primary")
			assert.Equal(t, wantTimeout, *opts.ServerSelectionTimeout)
			assert.Equal(t, tt.wantTLSUsed, opts.TLSConfig != nil)

			if tt.wantTLSUsed {
				assert.Equal(t, tt.wantMinTLS, opts.TLSConfig.MinVersion)
			}
		})
	}
}

// The read concern of the URI is the operator's.
func TestOptions_ReadConcern(t *testing.T) {
	t.Parallel()

	opts, err := mongoclient.Options(
		"mongodb://127.0.0.1:27017/?readConcernLevel=majority",
		mongoclient.TLS{},
		wantTimeout,
	)
	require.NoError(t, err)
	assert.Equal(t, "majority", opts.ReadConcern.Level)
}

func TestRefused(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err  error
		name string
		want bool
	}{
		{name: "unauthorized", err: mongo.CommandError{Code: 13}, want: true},
		{name: "authentication failed", err: mongo.CommandError{Code: 18}, want: true},
		{name: "a wrapped refusal", err: fmt.Errorf("find: %w", mongo.CommandError{Code: 11}), want: true},
		{name: "a failure that may pass", err: mongo.CommandError{Code: 11600}},
		{name: "another error", err: io.EOF},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, mongoclient.Refused(tt.err))
		})
	}
}

// Direct is true for the options of a URI with directConnection=true, and for no other.
func TestDirect(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		uri  string
		want bool
	}{
		{name: "direct", uri: plainURI + "/?directConnection=true", want: true},
		{name: "direct switched off", uri: plainURI + "/?directConnection=false"},
		{name: "not set", uri: plainURI},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			opts, err := mongoclient.Options(tt.uri, mongoclient.TLS{}, wantTimeout)
			require.NoError(t, err)
			assert.Equal(t, tt.want, mongoclient.Direct(opts))
		})
	}
}

// RequirePrimary passes a primary, a standalone server and a mongos, and refuses a secondary with ErrSecondary; the
// answer of a server that cannot be asked is its error.
func TestRequirePrimary(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr   error
		name      string
		secondary bool
		stopped   bool
	}{
		{name: "a primary"},
		{name: "a secondary", secondary: true, wantErr: mongoclient.ErrSecondary},
		{name: "a server that is gone", stopped: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := mongofake.New(t)
			srv.SetSecondary(tt.secondary)

			opts, err := mongoclient.Options(srv.URI()+"/?directConnection=true", mongoclient.TLS{}, wantTimeout)
			require.NoError(t, err)

			opts.SetServerSelectionTimeout(200 * time.Millisecond)

			client, err := mongo.Connect(opts)
			require.NoError(t, err)

			t.Cleanup(func() { _ = client.Disconnect(context.Background()) })

			if tt.stopped {
				srv.Close()
			}

			err = mongoclient.RequirePrimary(t.Context(), client.Database("flags"))

			switch {
			case tt.stopped:
				require.Error(t, err)
			case tt.wantErr != nil:
				require.ErrorIs(t, err, tt.wantErr)
			default:
				require.NoError(t, err)
			}
		})
	}
}

func TestWeakTLSParams(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		uri  string
		want []string
	}{
		{name: "no query", uri: plainURI},
		{name: "an unrelated query", uri: plainURI + "/?tls=true&appName=x"},
		{name: "insecure", uri: plainURI + "/?tlsInsecure=true", want: []string{keyInsecure}},
		{name: "false", uri: plainURI + "/?tlsInsecure=false"},
		{
			name: "all three, any case, any order",
			uri:  plainURI + "/?TLSALLOWINVALIDHOSTNAMES=true&tlsallowinvalidcertificates=True&tlsInsecure=true",
			want: []string{keyInsecure, "tlsAllowInvalidCertificates", "tlsAllowInvalidHostnames"},
		},
		{
			name: "a repeated parameter", uri: plainURI + "/?tlsInsecure=true&tlsinsecure=true",
			want: []string{keyInsecure},
		},
		{name: "a broken query", uri: plainURI + "/?tlsInsecure=%zz"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, mongoclient.WeakTLSParams(tt.uri))
		})
	}
}
