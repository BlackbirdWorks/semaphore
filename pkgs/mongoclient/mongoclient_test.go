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
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/mongoclient"
	"github.com/blackbirdworks/semaphore/testhelpers/mongofake"
)

const (
	wantTimeout = 7 * time.Second
	plainURI    = "mongodb://127.0.0.1:27017"
	// the two fake passwords of the login test are opaque strings, not words.
	loginRight = "ZmluZQ=="
	loginWrong = "YmFk"
)

// poolClearedError is the retryable error of a pool that was cleared: the driver keeps its cause in the text only.
type poolClearedError struct{ cause string }

// loginTextError is an error that is not of the pool and names a login.
type loginTextError string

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
		{
			name: "a URI that asks for TLS", uri: "mongodb://127.0.0.1:27017/?tls=true", wantTLSUsed: true,
			wantMinTLS: tls.VersionTLS12,
		},
		{
			name: "the lowest version is raised", uri: "mongodb://127.0.0.1:27017/?tls=true", wantTLSUsed: true,
			setting: mongoclient.TLS{MinVersion: tls.VersionTLS13}, wantMinTLS: tls.VersionTLS13,
		},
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
		{
			name: "a preferred secondary", uri: "mongodb://127.0.0.1:27017/?readPreference=secondaryPreferred",
			wantErr: mongoclient.ErrReadPreference,
		},
		{name: "a bad scheme", uri: "http://host", wantErr: mongoclient.ErrURI},
		{
			name: "a CA bundle without a certificate", uri: plainURI,
			setting: mongoclient.TLS{CABundlePEM: []byte("nothing")}, wantErr: mongoclient.ErrTLS,
		},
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

func (p poolClearedError) Error() string {
	return "connection pool was cleared because another operation failed with: " + p.cause
}

func (poolClearedError) Retryable() bool { return true }

func (e loginTextError) Error() string { return string(e) }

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
		{
			name: "a handshake that the driver cancels",
			err:  mongo.CommandError{Labels: []string{"NetworkError"}, Wrapped: context.Canceled},
		},
		{name: "a connection that closed during the handshake", err: mongo.CommandError{Wrapped: io.ErrUnexpectedEOF}},
		{
			name: "a failed login behind a cleared pool",
			err:  poolClearedError{cause: `unable to authenticate using mechanism "PLAIN": Authentication failed.`},
			want: true,
		},
		{
			name: "a failed login behind a cleared pool, wrapped",
			err: fmt.Errorf("find: %w", driver.Error{Message: "pool", Wrapped: poolClearedError{
				cause: `unable to authenticate using mechanism "SCRAM-SHA-256": (AuthenticationFailed) Authentication failed.`,
			}}),
			want: true,
		},
		{
			name: "a cleared pool of a network fault during login",
			err: poolClearedError{
				cause: `unable to authenticate using mechanism "SCRAM-SHA-256": connection reset by peer`,
			},
			want: false,
		},
		{name: "a cleared pool of a network failure", err: poolClearedError{cause: "connection refused"}},
		{
			name: "an error that is not of the pool names a login",
			err:  loginTextError(`unable to authenticate using mechanism`),
		},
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

			// Only a server that is gone waits out the selection timeout, so only that row keeps it short; a server
			// that answers is selected as soon as its monitor connects, however loaded the machine is.
			selection := 30 * time.Second
			if tt.stopped {
				selection = 200 * time.Millisecond
			}

			opts.SetServerSelectionTimeout(selection)

			client, err := mongo.Connect(opts)
			require.NoError(t, err)

			//nolint:errcheck // best-effort cleanup in test teardown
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

// Refused answers the same for one event, whichever error the driver reports first (the failed login or the pool that
// it cleared): a login that the server rejects is a refusal, a login that ends with no answer is not.
func TestRefused_RealDriverLogin(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		fault mongofake.Fault
		want  bool
	}{
		{name: "the server rejects the login", want: true},
		{name: "the server rejects the login and closes", fault: mongofake.FaultDropAfterAnswer, want: true},
		{name: "the server closes with no answer", fault: mongofake.FaultDrop},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := mongofake.New(t)
			srv.Require("reader", loginRight)
			srv.InjectOn("saslStart", tt.fault)

			opts, err := mongoclient.Options(
				"mongodb://reader:"+loginWrong+"@"+srv.Host()+"/?authMechanism=PLAIN&directConnection=true",
				mongoclient.TLS{}, wantTimeout)
			require.NoError(t, err)

			opts.SetServerSelectionTimeout(2 * time.Second)

			client, err := mongo.Connect(opts)
			require.NoError(t, err)

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = client.Disconnect(context.Background()) })

			err = client.Database("flags").Collection("c").FindOne(t.Context(), map[string]any{}).Err()
			require.Error(t, err)
			assert.Equal(t, tt.want, mongoclient.Refused(err), "%v", err)
		})
	}
}

// InsecureTLS is true only for the option tls.insecureSkipVerify on a connection that uses TLS. A URI that turns the
// check off is refused, and so is the option on a connection without TLS. A mongodb+srv URI needs a DNS lookup in the
// driver, which a test does not make.
func TestInsecureTLS(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		uri     string
		setting mongoclient.TLS
		want    bool
	}{
		{name: "default", uri: plainURI + "/?tls=true"},
		{
			name: "option on", uri: plainURI + "/?tls=true",
			setting: mongoclient.TLS{InsecureSkipVerify: true}, want: true,
		},
		{
			name: "option on with ssl=true", uri: plainURI + "/?ssl=true",
			setting: mongoclient.TLS{InsecureSkipVerify: true}, want: true,
		},
		{name: "tlsInsecure=false", uri: plainURI + "/?tls=true&tlsInsecure=false"},
		{name: "invalid certificates false", uri: plainURI + "/?tls=true&tlsAllowInvalidCertificates=false"},
		{name: "tlsInsecure", uri: plainURI + "/?tls=true&tlsInsecure=true", wantErr: mongoclient.ErrInsecureURI},
		{name: "sslInsecure", uri: plainURI + "/?ssl=true&sslInsecure=true", wantErr: mongoclient.ErrInsecureURI},
		{
			name: "semicolon separator", uri: plainURI + "/?tls=true;tlsInsecure=true",
			wantErr: mongoclient.ErrInsecureURI,
		},
		{name: "mixed case key", uri: plainURI + "/?tls=true&TLSINSECURE=TRUE", wantErr: mongoclient.ErrInsecureURI},
		{
			name: "invalid certificates", uri: plainURI + "/?tls=true&tlsAllowInvalidCertificates=true",
			wantErr: mongoclient.ErrInsecureURI,
		},
		{
			name: "invalid hostnames", uri: plainURI + "/?tls=true&tlsAllowInvalidHostnames=true",
			wantErr: mongoclient.ErrInsecureURI,
		},
		{name: "URI parameter without TLS", uri: plainURI + "/?tlsInsecure=true", wantErr: mongoclient.ErrInsecureURI},
		{
			name: "option on without TLS", uri: plainURI, setting: mongoclient.TLS{InsecureSkipVerify: true},
			wantErr: mongoclient.ErrInsecureWithoutTLS,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			opts, err := mongoclient.Options(tt.uri, tt.setting, wantTimeout)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.NotContains(t, err.Error(), "127.0.0.1")
				assert.Contains(t, err.Error(), "tls.insecureSkipVerify")

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, mongoclient.InsecureTLS(opts))
			assert.Equal(t, tt.want, opts.TLSConfig.InsecureSkipVerify)
		})
	}
}

// The option is the single source of the verification setting: a TLS config that already skips the check, whatever
// spelling of a URI built it, is reset to the value of the option.
func TestApplyTLS_OptionIsSingleSource(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		setting mongoclient.TLS
		want    bool
	}{
		{name: "option off resets", want: false},
		{name: "option on keeps", setting: mongoclient.TLS{InsecureSkipVerify: true}, want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			opts := options.Client().ApplyURI(plainURI + "/?tls=true")
			opts.TLSConfig.InsecureSkipVerify = true

			require.NoError(t, mongoclient.ApplyTLS(opts, tt.setting))
			assert.Equal(t, tt.want, opts.TLSConfig.InsecureSkipVerify)
		})
	}
}

// A URI the driver refuses gives no options, and no error text with the URI; a nil value says nothing.
func TestInsecureTLS_Refused(t *testing.T) {
	t.Parallel()

	uri := "mongodb://planted-user:" + testsecret.Decode(
		"cGxhbnRlZC1zZWNyZXQ=",
	) + "@127.0.0.1:27017/?tls=true&tlsInsecure=%zz"

	opts, err := mongoclient.Options(uri, mongoclient.TLS{}, wantTimeout)
	require.ErrorIs(t, err, mongoclient.ErrURI)
	assert.NotContains(t, err.Error(), "planted")
	assert.False(t, mongoclient.InsecureTLS(opts))
}

// The URI of an insecure URI carries a user and a password; neither is in the error.
func TestInsecureTLS_ErrorHasNoCredential(t *testing.T) {
	t.Parallel()

	uri := "mongodb://planted-user:" + testsecret.Decode(
		"cGxhbnRlZC1zZWNyZXQ=",
	) + "@127.0.0.1:27017/?tls=true&tlsInsecure=true"

	_, err := mongoclient.Options(uri, mongoclient.TLS{}, wantTimeout)
	require.ErrorIs(t, err, mongoclient.ErrInsecureURI)
	assert.NotContains(t, err.Error(), "planted")
}
