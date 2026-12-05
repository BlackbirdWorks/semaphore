package mongoclient_test

import (
	"crypto/tls"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/blackbirdworks/semaphore/pkgs/mongoclient"
)

const wantTimeout = 7 * time.Second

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
		{name: "plain", uri: "mongodb://127.0.0.1:27017"},
		{name: "a URI that asks for TLS", uri: "mongodb://127.0.0.1:27017/?tls=true", wantTLSUsed: true,
			wantMinTLS: tls.VersionTLS12},
		{name: "the lowest version is raised", uri: "mongodb://127.0.0.1:27017/?tls=true", wantTLSUsed: true,
			setting: mongoclient.TLS{MinVersion: tls.VersionTLS13}, wantMinTLS: tls.VersionTLS13},
		{name: "a bad scheme", uri: "http://host", wantErr: mongoclient.ErrURI},
		{name: "a CA bundle without a certificate", uri: "mongodb://127.0.0.1:27017",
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
			assert.Equal(t, wantTimeout, *opts.ServerSelectionTimeout)
			assert.Equal(t, tt.wantTLSUsed, opts.TLSConfig != nil)

			if tt.wantTLSUsed {
				assert.Equal(t, tt.wantMinTLS, opts.TLSConfig.MinVersion)
			}
		})
	}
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
		{name: "another error", err: errors.New("down")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, mongoclient.Refused(tt.err))
		})
	}
}
