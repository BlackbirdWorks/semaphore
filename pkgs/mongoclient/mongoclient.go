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
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/auth"
)

const appName = "semaphore"

// The error codes of the server that mean the credentials or the permission are refused (see the MongoDB error
// codes): UserNotFound, Unauthorized, AuthenticationFailed, RoleNotFound and the authentication failure of Atlas.
const (
	codeUserNotFound  = 11
	codeUnauthorized  = 13
	codeAuthFailed    = 18
	codeRoleNotFound  = 31
	codeAtlasAuthFail = 8000
)

// authFailureText starts the text of every error that the driver raises for a failed login (auth.Error).
const authFailureText = "unable to authenticate using mechanism"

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
	// ErrInsecureURI is the cause of a URI that turns the check of the server certificate off. The check is turned off
	// by the option tls.insecureSkipVerify of the connection only.
	ErrInsecureURI = errors.New(
		"the URI turns the check of the server certificate off (tlsInsecure, sslInsecure, tlsAllowInvalidCertificates " +
			"or tlsAllowInvalidHostnames): remove it, and set tls.insecureSkipVerify: true on the connection to skip the check",
	)
	// ErrInsecureWithoutTLS is the cause of tls.insecureSkipVerify on a connection that does not use TLS.
	ErrInsecureWithoutTLS = errors.New(
		"tls.insecureSkipVerify is set, but the connection does not use TLS (tls=true or mongodb+srv in the URI, or " +
			"tls.caBundleFile)",
	)
)

// TLS is the TLS setting of a connection.
type TLS struct {
	// CABundlePEM are the certificate authorities that sign the server, instead of the system roots. It turns TLS on.
	CABundlePEM []byte
	// MinVersion is the lowest TLS version of a TLS connection; zero means TLS 1.2.
	MinVersion uint16
	// InsecureSkipVerify turns the check of the server certificate off. Only a connection that uses TLS accepts it.
	InsecureSkipVerify bool
}

// retryablePoolError is the error of a connection pool that a retry can pass (the driver's RetryablePoolError, which
// is not an error type).
type retryablePoolError interface {
	error
	Retryable() bool
}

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

// insecureParam tells whether the (lower case) name of a URI parameter turns a part of the check of the server
// certificate off.
func insecureParam(name string) bool {
	switch name {
	case "tlsinsecure", "sslinsecure", "tlsallowinvalidcertificates", "tlsallowinvalidhostnames":
		return true
	}

	return false
}

// uriSkipsVerification tells whether the URI sets one of the [insecureParam] to true. A parameter set to false is
// the default and passes.
func uriSkipsVerification(uri string) bool {
	_, query, found := strings.Cut(uri, "?")
	if !found {
		return false
	}

	// the driver takes ";" as a separator too. A query that does not parse leaves the values that did parse: the
	// driver refuses such a URI after this check.
	//nolint:errcheck // best-effort query parsing for optional connection parameters
	values, _ := url.ParseQuery(strings.ReplaceAll(query, ";", "&"))

	for key, list := range values {
		if !insecureParam(strings.ToLower(key)) {
			continue
		}

		for _, value := range list {
			if strings.EqualFold(value, "true") {
				return true
			}
		}
	}

	return false
}

// InsecureTLS tells whether the options turn the verification of the server certificate off: [TLS.InsecureSkipVerify]
// was set (a URI cannot do it, see [ErrInsecureURI]).
func InsecureTLS(opts *options.ClientOptions) bool {
	return opts != nil && opts.TLSConfig != nil && opts.TLSConfig.InsecureSkipVerify
}

// Options is the setting of the driver for the URI. The retries of the driver are off: the reader owns the retries
// and their budget, so one read is one command. timeout is the selection timeout of a server. Every read goes to the
// primary, so that the newest state is the one that is read: a URI that asks for another read preference is refused
// with [ErrReadPreference]. A URI that turns the check of the server certificate off is refused with [ErrInsecureURI]:
// only [TLS.InsecureSkipVerify] does that. The read concern of the URI is the operator's: the default (local) reads
// what the primary has, and "majority" reads only what a majority has, which is what the docs recommend.
func Options(uri string, setting TLS, timeout time.Duration) (*options.ClientOptions, error) {
	if uriSkipsVerification(uri) {
		return nil, ErrInsecureURI
	}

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

	err = ApplyTLS(opts, setting)
	if err != nil {
		return nil, err
	}

	return opts, nil
}

// ApplyTLS sets the TLS setting on the options of a connection that uses TLS (tls=true or mongodb+srv in the URI, or a
// CA bundle); a connection that does not use TLS has none, and refuses the option that turns the check off.
func ApplyTLS(opts *options.ClientOptions, setting TLS) error {
	if opts.TLSConfig == nil && len(setting.CABundlePEM) == 0 {
		if setting.InsecureSkipVerify {
			return ErrInsecureWithoutTLS
		}

		return nil
	}

	cfg := opts.TLSConfig
	if cfg == nil {
		cfg = &tls.Config{MinVersion: tls.VersionTLS12}
	}

	cfg.MinVersion = max(setting.MinVersion, cfg.MinVersion, tls.VersionTLS12)

	if len(setting.CABundlePEM) > 0 {
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(setting.CABundlePEM) {
			return ErrTLS
		}

		cfg.RootCAs = roots
	}

	// The option is the single source: a TLS config the driver built from a URI cannot leave the check off.
	//nolint:gosec // G402: the operator's insecureSkipVerify option, off by default
	cfg.InsecureSkipVerify = setting.InsecureSkipVerify

	opts.SetTLSConfig(cfg)

	return nil
}

// Refused tells an error of authentication or authorisation: a retry does not pass it.
func Refused(err error) bool {
	if authErr, isAuth := errors.AsType[*auth.Error](err); isAuth {
		// only an answer of the server refuses the credential: a login that ended on the network tells nothing of it,
		// the same as behind a cleared pool (see refusedBehindPool): one event, one answer
		return serverReplied(authErr)
	}

	if refusedBehindPool(err) {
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

// serverReplied tells an error that carries the answer of a server (a failed command with a code). A login that ends
// with the network (a connection that closed or reset, a timer, a context that the driver cancels while it dials) has
// none, whatever its text or its wrapped cause: the driver reports one lost connection in more than one shape.
func serverReplied(err error) bool {
	reply, isDriver := errors.AsType[driver.Error](err)
	if isDriver && reply.Code != 0 {
		return true
	}

	command, isCommand := errors.AsType[mongo.CommandError](err)

	return isCommand && command.Code != 0
}

// refusedBehindPool tells a failed login that the driver reports as a pool that was cleared. The first attempt of a
// read can meet the pool of a server that is not ready yet, which is a retryable error of the pool; the retry fails the
// login, and the driver then returns the error of the first attempt instead of the new one. That error keeps the failed
// login only in its text: the cause of the pool error is private and does not unwrap. The driver wraps BOTH server
// auth rejections and network faults during the SCRAM handshake with authFailureText, so we require both
// authFailureText and a server auth-refusal marker in the message before treating it as a permanent refusal.
func refusedBehindPool(err error) bool {
	pool, isPool := errors.AsType[retryablePoolError](err)
	if !isPool || !pool.Retryable() {
		return false
	}

	msg := err.Error()

	return strings.Contains(msg, authFailureText) && hasAuthRefusalMarker(msg)
}

func hasAuthRefusalMarker(msg string) bool {
	markers := [...]string{
		"(UserNotFound)",
		"(Unauthorized)",
		"(AuthenticationFailed)",
		"(RoleNotFound)",
		"(AtlasError)",
		"Authentication failed",
		"bad auth",
	}

	for _, marker := range markers {
		if strings.Contains(msg, marker) {
			return true
		}
	}

	return false
}
