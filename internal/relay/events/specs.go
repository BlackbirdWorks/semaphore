package events

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json/v2"
	"fmt"
	"hash"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"google.golang.org/api/option"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// Specs are the sections of the bootstrap file the package reads.
type Specs struct {
	Connections map[string]bootstrap.Connection
	Exporters   map[string]bootstrap.Exporter
	Notifiers   map[string]bootstrap.Notifier
	// Hostname is the name of the machine that the notifiers put in their messages and metadata; the runtime sets it.
	Hostname string
}

// ClientSeams replace parts of the clients of a [Builder], for tests.
type ClientSeams struct {
	// RoundTripper is the transport under the HTTP client of the webhook and azure kinds; nil is the default one.
	// The tracing wrapper stays around it.
	RoundTripper http.RoundTripper
	// GoogleOptions are added to the options of the clients of the google cloud kinds, their start check included.
	GoogleOptions []option.ClientOption
}

// Builder builds exporters and notifiers from [Specs].
type Builder struct {
	// Factory gives the AWS clients and configurations of the connections. It is required for the AWS kinds.
	Factory *connection.Factory
	// Now is the clock of the exporters that expire data on a store (the valkey exporter); nil is [clock.Now].
	Now func() time.Time
	// PostgresReader makes the pool that the usage reader of a postgresql exporter reads through; nil makes a pool on
	// the connection of the entry. A test hands the reader a fake driver with it.
	PostgresReader func() (PostgresReaderPool, error)
	// MongoReader makes the client that the usage reader of a mongodb exporter reads through; nil makes a client on
	// the connection of the entry. A test hands the reader a fake driver with it.
	MongoReader func() (MongoReaderClient, error)
	// Seams are what a test serves the calls of the clients with; nil is what the relay uses. Nothing in the bootstrap
	// file sets them.
	Seams *ClientSeams
	// Secrets reads the secrets of the entries (environment and files).
	Secrets bootstrap.LoadOptions
}

// secretValues are the secret values an entry was built from, each with its label and its length. A reload compares
// them in memory: they are never hashed, printed or written. A definition holds them by pointer, so that a print of
// the definition shows an address and not the values.
type secretValues struct{ encoded []byte }

// identity is what tells two builds of an entry apart: a running hash of the spec and of the connection with its
// build count, and, outside of the hash, the resolved secrets. Two builds with the same hash and the same secrets are
// interchangeable.
type identity struct {
	sum hash.Hash
	// compared are the labelled secret values, for the comparison of a reload.
	compared secretValues
	// hostname is the name of the machine that the exporter writes in its file names and metadata.
	hostname string
	// secrets are the resolved secret values, to hide them from the errors of the exporter.
	secrets []string
}

// SpecsFrom takes the sections of a bootstrap configuration.
func SpecsFrom(cfg *bootstrap.Config) Specs {
	return Specs{Connections: cfg.Connections, Exporters: cfg.Exporters, Notifiers: cfg.Notifiers}
}

// equal compares in constant time. A nil receiver or argument holds no value.
func (v *secretValues) equal(other *secretValues) bool {
	return subtle.ConstantTimeCompare(v.bytes(), other.bytes()) == 1
}

func (v *secretValues) bytes() []byte {
	if v == nil {
		return nil
	}

	return v.encoded
}

func newIdentity(kind string, spec any) (*identity, error) {
	id := &identity{sum: sha256.New()}

	_, _ = id.sum.Write([]byte(kind + "\n"))

	// the secrets of the spec marshal as their reference or as the redaction marker, never as their value.
	raw, err := json.Marshal(spec, jsonkit.Wire())
	if err != nil {
		return nil, fmt.Errorf("%w: identity: %w", ErrInvalidSettings, err)
	}

	_, _ = id.sum.Write(raw)

	return id, nil
}

// String is the hash of everything but the secret values: it says nothing about them.
func (id *identity) String() string { return hex.EncodeToString(id.sum.Sum(nil)) }

// add mixes a labelled value that is not a secret in the hash.
func (id *identity) add(label, value string) {
	_, _ = id.sum.Write(labelled(label, value))
}

// labelled is a value with its label and its length, so that no value can shift into the next one.
func labelled(label, value string) []byte {
	return []byte("\n" + label + "=" + strconv.Itoa(len(value)) + ":" + value)
}

// addRawSecret keeps a secret value for the comparison of a reload and for error scrubbing. It does not hash it.
func (id *identity) addRawSecret(label, value string) {
	id.compared.encoded = append(id.compared.encoded, labelled(label, value)...)

	if value != "" {
		id.secrets = append(id.secrets, value)
	}
}

// addSecret keeps the value of a secret that the settings name (the reference s), as [identity.addRawSecret] does. A
// secret that is not set adds nothing.
func (id *identity) addSecret(label string, s bootstrap.Secret, value string) {
	if !s.IsSet() {
		return
	}

	id.addRawSecret(label, value)
}

// secret resolves s, keeps its value in the identity and returns it. An unset secret is the empty string.
func (b Builder) secret(id *identity, label string, s bootstrap.Secret) (string, error) {
	if !s.IsSet() {
		return "", nil
	}

	resolved, err := s.Resolve(b.Secrets)
	if err != nil {
		return "", fmt.Errorf("%w: %s: %w", ErrUnresolvedSecret, label, err)
	}

	value := resolved.Reveal()
	id.addRawSecret(label, value)

	return value, nil
}

// headers resolves a header map, one value per name, in the order of the names. Two names that differ only in case
// are one header set twice: that is a settings error. The caller does not ask for an empty map: it leaves the headers
// nil.
func (b Builder) headers(id *identity, headers map[string]bootstrap.Secret) (map[string][]string, error) {
	out := make(http.Header, len(headers))
	spelled := make(map[string]string, len(headers))

	for _, name := range slices.Sorted(maps.Keys(headers)) {
		canonical := http.CanonicalHeaderKey(name)
		if other, dup := spelled[canonical]; dup {
			return nil, settingsError("headers", fmt.Sprintf("name %q is set twice (%q and %q differ only in case)",
				canonical, other, name))
		}

		spelled[canonical] = name

		value, err := b.secret(id, "headers."+name, headers[name])
		if err != nil {
			return nil, err
		}

		out.Add(name, value)
	}

	return out, nil
}

// connectionOf returns the connection an entry names, checked for its type.
func connectionOf(conns map[string]bootstrap.Connection, name, wantType string) (bootstrap.Connection, error) {
	if name == "" {
		return bootstrap.Connection{}, settingsError("connection", "is required")
	}

	conn, ok := conns[name]
	if !ok {
		return bootstrap.Connection{}, fmt.Errorf("%w: %q", ErrUnknownConnection, name)
	}

	if conn.Type() != wantType {
		return bootstrap.Connection{}, fmt.Errorf("%w: connection %q is %q, want %q",
			ErrWrongConnectionKind, name, conn.Type(), wantType)
	}

	return conn, nil
}

// connectionIdentity mixes the connection in the identity: its settings and the number of times the factory
// built its configuration, which grows when the connection (credentials included) changes.
func (b Builder) connectionIdentity(id *identity, name string, conn bootstrap.Connection) error {
	raw, err := json.Marshal(conn, jsonkit.Wire())
	if err != nil {
		return fmt.Errorf("%w: identity: %w", ErrInvalidSettings, err)
	}

	id.add("connection."+name, string(raw))

	if b.Factory != nil {
		id.add("connection.builds", strconv.Itoa(b.Factory.Builds()[name]))
	}

	return nil
}

// awsConfig returns the AWS configuration of the connection from the factory.
func (b Builder) awsConfig(ctx context.Context, name string) (aws.Config, error) {
	if b.Factory == nil {
		return aws.Config{}, fmt.Errorf("%w: no connection factory", ErrConnectionClient)
	}

	cfg, err := b.Factory.AWSConfig(ctx, name)
	if err != nil {
		return aws.Config{}, fmt.Errorf("%w: %q: %w", ErrConnectionClient, name, err)
	}

	return cfg, nil
}

// s3Client returns the S3 client of the connection from the factory.
func (b Builder) s3Client(ctx context.Context, name string) (*s3.Client, error) {
	if b.Factory == nil {
		return nil, fmt.Errorf("%w: no connection factory", ErrConnectionClient)
	}

	client, err := b.Factory.S3(ctx, name)
	if err != nil {
		return nil, fmt.Errorf("%w: %q: %w", ErrConnectionClient, name, err)
	}

	return client, nil
}

func (b Builder) seams() ClientSeams {
	if b.Seams == nil {
		return ClientSeams{}
	}

	return *b.Seams
}
