package events_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/blackbirdworks/semaphore/exporter/mongoexporter"
	"github.com/blackbirdworks/semaphore/exporter/postgresexporter"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/postgresstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// noRows is the answer of a table with nothing in it.
type noRows struct{}

func (noRows) Close()                                       {}
func (noRows) Err() error                                   { return nil }
func (noRows) CommandTag() pgconn.CommandTag                { return pgconn.CommandTag{} }
func (noRows) FieldDescriptions() []pgconn.FieldDescription { return nil }
func (noRows) Next() bool                                   { return false }
func (noRows) Scan(...any) error                            { return nil }
func (noRows) Values() ([]any, error)                       { return nil, nil }
func (noRows) RawValues() [][]byte                          { return nil }
func (noRows) Conn() *pgx.Conn                              { return nil }
func (noRows) TypeMap() *pgtype.Map                         { return nil }

// fakePool is a pool that records the statements it is asked.
type fakePool struct {
	sqls []string
	mu   sync.Mutex
}

func (*fakePool) Ping(context.Context) error { return nil }
func (*fakePool) Close()                     {}

func (p *fakePool) Querier() postgresstore.QueryFunc {
	return func(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
		p.mu.Lock()
		defer p.mu.Unlock()

		p.sqls = append(p.sqls, sql)

		return noRows{}, nil
	}
}

// fakeMongo is a client that records the collections it is asked.
type fakeMongo struct {
	collections []string
	mu          sync.Mutex
}

func (*fakeMongo) Ping(context.Context) error       { return nil }
func (*fakeMongo) Disconnect(context.Context) error { return nil }

func (m *fakeMongo) Find(
	_ context.Context, collection string, _ bson.D, _ *options.FindOptionsBuilder,
) (*mongo.Cursor, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.collections = append(m.collections, collection)

	cursor, err := mongo.NewCursorFromDocuments(nil, nil, nil)
	if err != nil {
		return nil, fmt.Errorf("fake cursor: %w", err)
	}

	return cursor, nil
}

// The reader of a postgresql entry reads the tables of the prefix that the exporter of the entry writes.
func TestBuilder_PostgresReader(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		body        string
		wantPrefix  string
		wantBuckets string
		wantLast    string
	}{
		{
			name:        "the default prefix",
			body:        "{kind: postgresql, connection: db, eventType: usage}",
			wantPrefix:  postgresexporter.DefaultTablePrefix,
			wantBuckets: `"semaphore_usage_buckets"`, wantLast: `"semaphore_usage_last"`,
		},
		{
			name:        "another prefix",
			body:        "{kind: postgresql, connection: db, eventType: usage, tableName: acme_pg}",
			wantPrefix:  "acme_pg",
			wantBuckets: `"acme_pg_buckets"`, wantLast: `"acme_pg_last"`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, opts := parseDoc(t, postgresConnections+"exporters:\n  e: "+tt.body+"\n",
				map[string]string{envPGURI: pgURI()})

			pool := &fakePool{}

			built, err := events.Builder{
				Secrets:        opts,
				PostgresReader: func() (events.PostgresReaderPool, error) { return pool, nil },
			}.Exporters(t.Context(), events.SpecsFrom(cfg))
			require.NoError(t, err)
			require.Len(t, built, 1)

			writer, ok := built[0].Inner.Reveal().(*postgresexporter.Exporter)
			require.True(t, ok)
			assert.Equal(t, tt.wantPrefix, writer.TablePrefix)

			require.NotNil(t, built[0].Usage)

			reader, closer, err := built[0].Usage.Open(t.Context())
			require.NoError(t, err)

			defer func() { assert.NoError(t, closer.Close()) }()

			at := time.Date(2099, 6, 16, 12, 0, 0, 0, time.UTC)

			_, err = reader.Counts(t.Context(), "default", store.Hour, at, at.Add(time.Hour), []string{"a"})
			require.NoError(t, err)

			_, err = reader.LastUsed(t.Context(), "default", nil)
			require.NoError(t, err)

			require.Len(t, pool.sqls, 2)
			assert.Contains(t, pool.sqls[0], " FROM "+tt.wantBuckets+" ")
			assert.Contains(t, pool.sqls[1], " FROM "+tt.wantLast+" ")
		})
	}
}

// The reader of a mongodb entry reads the collections of the prefix that the exporter of the entry writes.
func TestBuilder_MongoReader(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		body        string
		wantPrefix  string
		wantBuckets string
		wantLast    string
	}{
		{
			name:        "the default prefix",
			body:        "{kind: mongodb, connection: db, eventType: usage}",
			wantPrefix:  mongoexporter.DefaultKeyPrefix,
			wantBuckets: "semaphore_usage_buckets", wantLast: "semaphore_usage_last",
		},
		{
			name:        "another prefix",
			body:        "{kind: mongodb, connection: db, eventType: usage, keyPrefix: acme_mongo}",
			wantPrefix:  "acme_mongo",
			wantBuckets: "acme_mongo_buckets", wantLast: "acme_mongo_last",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, opts := parseDoc(t, mongoConnections+"exporters:\n  e: "+tt.body+"\n",
				map[string]string{envMongoURI: mongoURI()})

			client := &fakeMongo{}

			built, err := events.Builder{
				Secrets:     opts,
				MongoReader: func() (events.MongoReaderClient, error) { return client, nil },
			}.Exporters(t.Context(), events.SpecsFrom(cfg))
			require.NoError(t, err)
			require.Len(t, built, 1)

			writer, ok := built[0].Inner.Reveal().(*mongoexporter.Exporter)
			require.True(t, ok)
			assert.Equal(t, tt.wantPrefix, writer.KeyPrefix)

			require.NotNil(t, built[0].Usage)

			reader, closer, err := built[0].Usage.Open(t.Context())
			require.NoError(t, err)

			defer func() { assert.NoError(t, closer.Close()) }()

			at := time.Date(2099, 6, 16, 12, 0, 0, 0, time.UTC)

			_, err = reader.Counts(t.Context(), "default", store.Hour, at, at.Add(time.Hour), []string{"a"})
			require.NoError(t, err)

			_, err = reader.LastUsed(t.Context(), "default", []string{"a"})
			require.NoError(t, err)

			assert.Equal(t, []string{tt.wantBuckets, tt.wantLast}, client.collections)
		})
	}
}
