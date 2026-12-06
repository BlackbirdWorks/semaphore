// Package mongoclient is the one setting of the MongoDB driver that the relay uses for every connection of type
// mongodb: the flag source and the segment store build their clients from the same options, so one connection is
// dialled the same way by both.
package mongoclient

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/auth"
)

const appName = "semaphore"

var (
	// ErrURI is the cause of a URI that the driver cannot parse. The cause of the driver is dropped: it may quote a
	// part of the URI.
	ErrURI = errors.New("the URI cannot be parsed")
	// ErrTLS is the cause of a TLS setting that cannot be used (a CA bundle that holds no certificate).
	ErrTLS = errors.New("the TLS setting cannot be used")
	// ErrReadPreference is the cause of a URI that asks to read from a member that is not the primary: a secondary can
	// lag, and then serve a state that is older than one that was already served.
	ErrReadPreference = errors.New("the URI asks for a read preference other than primary")
	// ErrSecondary is the cause of a read that was refused because the server that answered is a secondary: with a
	// direct connection the driver reads that one server and ignores the read preference, and a secondary can lag.
	ErrSecondary = errors.New("the server is a secondary")
)

// Direct tells whether the options connect to one server whatever its role (directConnection=true): the read
// preference does not choose the server then, so the caller asks the server for its role, see [RequirePrimary].
func Direct(opts *options.ClientOptions) bool { return opts.Direct != nil && *opts.Direct }

// RequirePrimary asks the server, with hello, whether it is a secondary, and returns [ErrSecondary] when it is. A
// standalone server, a primary and a mongos pass. The caller asks once for a read of a whole collection, not for each
// document, and only on a direct connection (a connection to a replica set reads from the primary by itself).
func RequirePrimary(ctx context.Context, database *mongo.Database) error {
	var hello struct {
		Secondary bool `bson:"secondary"`
	}

	err := database.Client().Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello)
	if err != nil {
		return fmt.Errorf("hello: %w", err)
	}

	if hello.Secondary {
		return ErrSecondary
	}

	return nil
}

// TLS is the TLS setting of a connection.
type TLS struct {
	// CABundlePEM are the certificate authorities that sign the server, instead of the system roots. It turns TLS on.
	CABundlePEM []byte
	// MinVersion is the lowest TLS version of a TLS connection; zero means TLS 1.2.
	MinVersion uint16
}

// specWeakNames are the URI parameters that switch a part of the verification of the server certificate off, in the
// spelling of the connection string specification (the names of the parameters are not case sensitive).
func specWeakNames() []string {
	return []string{"tlsInsecure", "tlsAllowInvalidCertificates", "tlsAllowInvalidHostnames"}
}

// WeakTLSParams names the parameters of the URI that turn the verification of the server certificate (or of its host
// name) off, in the order of the specification, for the caller to tell the owner once at the start. A parameter that is
// set to false is not named. It never returns a value of the URI.
func WeakTLSParams(uri string) []string {
	_, query, found := strings.Cut(uri, "?")
	if !found {
		return nil
	}

	values, err := url.ParseQuery(query)
	if err != nil {
		return nil
	}

	var named []string

	known := specWeakNames()
	isTrue := func(v string) bool { return strings.EqualFold(v, "true") }

	for key, list := range values {
		for _, want := range known {
			if strings.EqualFold(key, want) && slices.ContainsFunc(list, isTrue) {
				named = append(named, want)
			}
		}
	}

	slices.SortFunc(named, func(a, b string) int {
		return slices.Index(known, a) - slices.Index(known, b)
	})

	return slices.Compact(named)
}

// Options is the setting of the driver for the URI. The retries of the driver are off: the reader owns the retries
// and their budget, so one read is one command. timeout is the selection timeout of a server. Every read goes to the
// primary, so that the newest state is the one that is read: a URI that asks for another read preference is refused
// with [ErrReadPreference]. The read concern of the URI is the operator's: the default (local) reads what the primary
// has, and "majority" reads only what a majority has, which is what the docs recommend.
func Options(uri string, setting TLS, timeout time.Duration) (*options.ClientOptions, error) {
	opts := options.Client().ApplyURI(uri)

	err := opts.Validate()
	if err != nil {
		return nil, ErrURI
	}

	// every read of the relay is a read of the newest state: it goes to the primary, whatever the URI says
	if opts.ReadPreference != nil && opts.ReadPreference.Mode() != readpref.PrimaryMode {
		return nil, ErrReadPreference
	}

	opts.SetReadPreference(readpref.Primary())
	opts.SetAppName(appName).SetRetryReads(false).SetRetryWrites(false).SetServerSelectionTimeout(timeout)

	if opts.TLSConfig != nil || len(setting.CABundlePEM) > 0 {
		cfg := opts.TLSConfig
		if cfg == nil {
			cfg = &tls.Config{MinVersion: tls.VersionTLS12}
		}

		cfg.MinVersion = max(setting.MinVersion, cfg.MinVersion, tls.VersionTLS12)

		if len(setting.CABundlePEM) > 0 {
			roots := x509.NewCertPool()
			if !roots.AppendCertsFromPEM(setting.CABundlePEM) {
				return nil, ErrTLS
			}

			cfg.RootCAs = roots
		}

		opts.SetTLSConfig(cfg)
	}

	return opts, nil
}

// The error codes of the server that mean the credentials or the permission are refused (see the MongoDB error
// codes): UserNotFound, Unauthorized, AuthenticationFailed, RoleNotFound and the authentication failure of Atlas.
const (
	codeUserNotFound  = 11
	codeUnauthorized  = 13
	codeAuthFailed    = 18
	codeRoleNotFound  = 31
	codeAtlasAuthFail = 8000
)

// Refused tells an error of authentication or authorisation: a retry does not pass it.
func Refused(err error) bool {
	if _, isAuth := errors.AsType[*auth.Error](err); isAuth {
		return true
	}

	command, isCommand := errors.AsType[mongo.CommandError](err)
	if !isCommand {
		return false
	}

	switch command.Code {
	case codeUserNotFound, codeUnauthorized, codeAuthFailed, codeRoleNotFound, codeAtlasAuthFail:
		return true
	}

	return false
}
