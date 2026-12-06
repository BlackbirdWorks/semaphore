package events

import (
	"cmp"
	"errors"
	"fmt"

	"github.com/blackbirdworks/semaphore/exporter/mongoexporter"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/mongostore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/storebuild"
)

// mongoExporter builds the exporter of the usage records of a mongodb connection. The client is made at the first
// flush, not here: a database that is down when the relay starts or reloads does not stop it, and the flush retries.
// The client is the one of the connection (storebuild.MongoDBWriterClient: its URI, TLS setting and options; a URI
// with an unacknowledged write concern, w=0, is refused: the first flush fails with
// [mongoexporter.ErrUnacknowledged]), and the
// exporter disconnects it when it closes or when the entry is rebuilt. The commands have no client span for now: the
// stock instrumentation of driver v2 is not released (opentelemetry-go-contrib#10497), as for the flag source of the
// connection. This entry only writes: the usage of a mongodb entry cannot be read back yet.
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

	// the URI is part of the identity: a rotated secret rebuilds the exporter. The client is made from this same value,
	// not from a second read, so the identity always names the database that the exporter writes to.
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
	if !storekit.ValidMongoDatabase(database) {
		return builtExporter{}, settingsError("database", "is not a valid MongoDB database name")
	}

	secrets := b.Secrets

	built := &mongoexporter.Exporter{
		Dial: func() (mongoexporter.Database, error) {
			// a writer needs the refusals of the server: a URI with w=0 is refused here, with a fixed text
			client, dialErr := storebuild.MongoDBWriterClient(mongoConn, uri, secrets)
			if errors.Is(dialErr, mongostore.ErrUnacknowledged) {
				return nil, mongoexporter.ErrUnacknowledged
			}

			if dialErr != nil {
				return nil, fmt.Errorf("mongodb: %w", dialErr)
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

	return builtExporter{Exporter: built, closer: built}, nil
}
