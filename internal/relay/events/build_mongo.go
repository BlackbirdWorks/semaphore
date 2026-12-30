package events

import (
	"cmp"
	"errors"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/blackbirdworks/semaphore/exporter/mongoexporter"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/mongostore"
	"github.com/blackbirdworks/semaphore/internal/relay/storebuild"
	"github.com/blackbirdworks/semaphore/pkgs/cloudtimeout"
	"github.com/blackbirdworks/semaphore/pkgs/storename"
)

// mongoExporter builds the exporter of the usage records of a mongodb connection. The client is made at the first
// flush, not here: a database that is down when the relay starts or reloads does not stop it, and the flush retries.
// The client is the one of the connection (storebuild.MongoDBWriterClient: its URI, TLS setting and options; a URI
// with an unacknowledged write concern, w=0, is refused: the first flush fails with
// [mongoexporter.ErrUnacknowledged]), and the
// exporter disconnects it when it closes or when the entry is rebuilt. The commands have no client span for now: the
// stock instrumentation of driver v2 is not released (opentelemetry-go-contrib#10497), as for the flag source of the
// connection. The entry reads what the exporter writes: its usage source makes a client of its own, from the same
// resolved URI, when the first read comes, and disconnects it when the reader leaves. The exporter disconnects the
// client it made; neither client is shared, so neither close can cut off the other.
func (b Builder) mongoExporter(
	id *identity, exp *bootstrap.Exporter, conns map[string]bootstrap.Connection,
) (builtExporter, error) {
	err := requireUsageEvents(exp, "a mongodb exporter")
	if err != nil {
		return builtExporter{}, err
	}

	conn, err := connectionOf(conns, exp.Connection, bootstrap.TypeMongoDB)
	if err != nil {
		return builtExporter{}, err
	}

	mongoConn := conn.Cloud.MongoDB()

	// the URI is kept for the reload's secret comparison: a rotated secret rebuilds the exporter. The client is made
	// from this same value, not from a second read, so the comparison is about the database it writes to.
	uri, err := b.secret(id, "connection.uri", mongoConn.URI)
	if err != nil {
		return builtExporter{}, err
	}

	err = b.connectionIdentity(id, exp.Connection, conn)
	if err != nil {
		return builtExporter{}, err
	}

	ret, err := usageRetentions(exp)
	if err != nil {
		return builtExporter{}, err
	}

	prefix := cmp.Or(exp.KeyPrefix, mongoexporter.DefaultKeyPrefix)

	err = mongoexporter.CheckKeyPrefix(prefix)
	if err != nil {
		return builtExporter{}, settingsError("keyPrefix", err.Error())
	}

	database := cmp.Or(exp.Database, mongoConn.Database)
	if !storename.ValidMongoDatabase(database) {
		return builtExporter{}, settingsError("database", "is not a valid MongoDB database name")
	}

	secrets := b.Secrets

	// the exporter and the reader each make a client of their own from this one URI (no client is shared, so neither
	// close can cut off the other)
	newClient := func() (*mongo.Client, error) {
		client, dialErr := storebuild.MongoDBClient(mongoConn, uri, secrets)
		if dialErr != nil {
			return nil, fmt.Errorf("mongodb: connection %q: %w", exp.Connection, dialErr)
		}

		return client, nil
	}

	readerClient := b.MongoReader
	if readerClient == nil {
		readerClient = driverReader(newClient, database)
	}

	// a read waits at most as long as a write: the request timeout of the connection, or the default of the writer
	readTimeout := cmp.Or(requestTimeout(mongoConn.Timeouts), cloudtimeout.Default)

	built := &mongoexporter.Exporter{
		Dial: func() (mongoexporter.Database, error) {
			// a writer needs the refusals of the server: a URI with w=0 is refused here, with a fixed text
			client, dialErr := storebuild.MongoDBWriterClient(mongoConn, uri, secrets)
			if errors.Is(dialErr, mongostore.ErrUnacknowledged) {
				return nil, mongoexporter.ErrUnacknowledged
			}

			if dialErr != nil {
				return nil, fmt.Errorf("mongodb: connection %q: %w", exp.Connection, dialErr)
			}

			return mongoexporter.NewDatabase(client, database), nil
		},
		KeyPrefix:         prefix,
		Timeout:           requestTimeout(mongoConn.Timeouts),
		HourlyRetention:   ret.hourly,
		DailyRetention:    ret.daily,
		LastUsedRetention: ret.lastUsed,
		Now:               b.Now,
	}

	check := mongoCheck(hostsOf(uri), readerClient)
	check.Connection, check.Kind = exp.Connection, conn.Type()

	return builtExporter{
		Exporter: built,
		closer:   built,
		check:    check,
		usage:    ret.source(openMongoStore(readerClient, prefix, b.Now, readTimeout), b.Now, b.tracing()),
	}, nil
}
