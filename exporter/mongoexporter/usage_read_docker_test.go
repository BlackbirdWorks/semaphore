//go:build docker

package mongoexporter_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/mongoexporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/mongostore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/usagetest"
)

// idField is the name of the key of a document.
const idField = "_id"

// expField is the expiry of a document; goodFlag is the flag of the documents that a read must still return.
const (
	expField  = "exp"
	goodFlag  = "good"
	int32Flag = "int32"
)

// readNow is the one instant of the read tests: the clock of the exporter and of the reader. The contract writes
// around the 15th of June 2099.
func readNow() time.Time { return time.Date(2099, 6, 16, 12, 0, 0, 0, time.UTC) }

// exporterSeeder writes through the real exporter: every Add is one flush.
type exporterSeeder struct {
	tb  testing.TB
	exp *mongoexporter.Exporter
}

func (s exporterSeeder) Add(flag usage.Flag, when time.Time, count int64) {
	s.tb.Helper()

	ctx, cancel := context.WithTimeout(s.tb.Context(), bound)
	defer cancel()

	require.NoError(s.tb, s.exp.Export(ctx, []exporter.ExportableEvent{
		exporter.NewUsageEvent(flag.FlagSet, flag.Key, count, when, when.Add(-time.Minute), when),
	}))
}

// servers hands out a database of its own to every case, on one server.
type servers struct {
	admin *mongo.Client
	uri   string
	next  atomic.Int32
}

func newServers(t *testing.T) *servers {
	t.Helper()

	admin, uri := startMongo(t)

	return &servers{admin: admin, uri: uri}
}

// pair is the exporter and the adapter on one fresh database, with the clock of both.
type pair struct {
	reader *mongostore.Store
	seed   exporterSeeder
	exp    *mongoexporter.Exporter
	base   *mongo.Database
	finds  *findLog
}

// findLog records the finds of the adapter, so that a test can ask the server how it runs them.
type findLog struct {
	inner mongostore.FindFunc
	calls []findCall
}

type findCall struct {
	opts       *options.FindOptionsBuilder
	collection string
	filter     bson.D
}

func (l *findLog) find(
	ctx context.Context, collection string, filter bson.D, opts *options.FindOptionsBuilder,
) (*mongo.Cursor, error) {
	l.calls = append(l.calls, findCall{collection: collection, filter: filter, opts: opts})

	return l.inner(ctx, collection, filter, opts)
}

func (s *servers) pairOn(t *testing.T, lastUsedRetention time.Duration, now func() time.Time) *pair {
	t.Helper()

	name := fmt.Sprintf("case%d", s.next.Add(1))

	exp := &mongoexporter.Exporter{
		Dial: func() (mongoexporter.Database, error) {
			client, err := mongo.Connect(options.Client().ApplyURI(s.uri))
			if err != nil {
				return nil, fmt.Errorf("connect: %w", err)
			}

			return mongoexporter.NewDatabase(client, name), nil
		},
		Now: now, Timeout: bound,
		HourlyRetention: usagefold.DefaultHourlyRetention, DailyRetention: usagefold.DefaultDailyRetention,
		LastUsedRetention: lastUsedRetention,
	}

	t.Cleanup(func() { assert.NoError(t, exp.Close()) })

	database := s.admin.Database(name)
	log := &findLog{inner: mongostore.DatabaseFind(database)}

	reader, err := mongostore.New(log.find, "", mongostore.WithNow(now))
	require.NoError(t, err)

	return &pair{reader: reader, seed: exporterSeeder{tb: t, exp: exp}, exp: exp, base: database, finds: log}
}

// TestStore_ContractRealServer runs the contract that every store passes on a real server, with documents written by
// the real exporter: the reader and the writer agree on the key, the resolution, the seconds and the expiry.
func TestStore_ContractRealServer(t *testing.T) {
	t.Parallel()

	srv := newServers(t)

	for name, retention := range map[string]time.Duration{
		"last use never expires": 0, "last use expires later": usagefold.DefaultLastUsedRetention,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			usagetest.RunStoreContract(t, func(t *testing.T) (usage.Store, usagetest.Seeder) {
				t.Helper()

				rig := srv.pairOn(t, retention, readNow)

				return rig.reader, rig.seed
			})
		})
	}
}

// The fields of the find that the server explains; the command name comes first.
const (
	cmdFind      = "find"
	cmdFilter    = "filter"
	cmdSort      = "sort"
	cmdLimit     = "limit"
	cmdCollation = "collation"
)

// explainStages is the winning plan that the server chooses for a find, as text.
func explainStages(t *testing.T, database *mongo.Database, call findCall) string {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()

	var opts options.FindOptions

	for _, apply := range call.opts.List() {
		require.NoError(t, apply(&opts))
	}

	find := bson.D{{Key: cmdFind, Value: call.collection}, {Key: cmdFilter, Value: call.filter}}
	if opts.Sort != nil {
		find = append(find, bson.E{Key: cmdSort, Value: opts.Sort})
	}

	if opts.Limit != nil {
		find = append(find, bson.E{Key: cmdLimit, Value: *opts.Limit})
	}

	if opts.Collation != nil {
		find = append(find, bson.E{Key: cmdCollation, Value: bson.D{{Key: "locale", Value: opts.Collation.Locale}}})
	}

	var out struct {
		Planner struct {
			Winning bson.Raw `bson:"winningPlan"`
		} `bson:"queryPlanner"`
	}

	require.NoError(t, database.RunCommand(ctx, bson.D{
		{Key: "explain", Value: find}, {Key: "verbosity", Value: "queryPlanner"},
	}).Decode(&out))

	// the plan that wins; the plans that lost may hold a sort or a collection scan
	raw, err := bson.MarshalExtJSON(out.Planner.Winning, false, false)
	require.NoError(t, err)

	return string(raw)
}

// TestStore_RealServer_IndexScans: with the helper indexes of the exporter, each read shape is an index scan with no
// collection scan, and the scan of last uses has no sort stage.
func TestStore_RealServer_IndexScans(t *testing.T) {
	t.Parallel()

	rig := newServers(t).pairOn(t, usagefold.DefaultLastUsedRetention, readNow)
	used := readNow().Add(-2 * time.Hour)

	for i := range 5 {
		rig.seed.Add(usage.Flag{FlagSet: "s", Key: fmt.Sprintf("f%d", i)}, used, 1)
	}

	ctx := t.Context()
	_, err := rig.reader.Counts(
		ctx,
		"s",
		store.Hour,
		used.Truncate(time.Hour),
		used.Add(time.Hour),
		[]string{"f1", "f2"},
	)
	require.NoError(t, err)
	_, err = rig.reader.Counts(ctx, "s", store.Day, used.Truncate(24*time.Hour), used.Add(24*time.Hour), nil)
	require.NoError(t, err)
	_, err = rig.reader.LastUsed(ctx, "s", []string{"f1"})
	require.NoError(t, err)
	_, err = rig.reader.LastUsed(ctx, "s", nil)
	require.NoError(t, err)

	page, err := rig.reader.Scan(ctx, "s", readNow(), store.Page{Limit: 2})
	require.NoError(t, err)
	_, err = rig.reader.Scan(ctx, "s", readNow(), store.Page{Limit: 2, Cursor: page.Next})
	require.NoError(t, err)

	require.Len(t, rig.finds.calls, 6)

	for i, call := range rig.finds.calls {
		plan := explainStages(t, rig.base, call)

		assert.Contains(t, plan, `"stage":"IXSCAN"`, "read %d: %s", i, plan)
		assert.NotContains(t, plan, `"stage":"COLLSCAN"`, "read %d: %s", i, plan)

		if i >= 4 {
			assert.NotContains(t, plan, `"stage":"SORT"`, "the scan is served in index order, read %d: %s", i, plan)
		}
	}
}

// TestStore_RealServer_NoHelperIndexes: the helper indexes are only for speed, reads are right without them.
func TestStore_RealServer_NoHelperIndexes(t *testing.T) {
	t.Parallel()

	rig := newServers(t).pairOn(t, usagefold.DefaultLastUsedRetention, readNow)
	used := readNow().Add(-2 * time.Hour)

	for i := range 4 {
		rig.seed.Add(usage.Flag{FlagSet: "s", Key: fmt.Sprintf("f%d", i)}, used.Add(time.Duration(i/2)*time.Second), 2)
	}

	ctx := t.Context()

	for _, drop := range []struct{ collection, index string }{
		{"semaphore_usage_buckets", "read"}, {"semaphore_usage_last", "scan"},
	} {
		require.NoError(t, rig.base.Collection(drop.collection).Indexes().DropOne(ctx, drop.index))
	}

	series, err := rig.reader.Counts(
		ctx,
		"s",
		store.Hour,
		used.Truncate(time.Hour),
		used.Add(time.Hour),
		[]string{"f1", "f3"},
	)
	require.NoError(t, err)
	assert.Equal(t, int64(2), series[0].Buckets[0].Count)
	assert.Equal(t, int64(2), series[1].Buckets[0].Count)

	page, err := rig.reader.Scan(ctx, "s", readNow(), store.Page{Limit: 3})
	require.NoError(t, err)
	require.Len(t, page.Keys, 3)
	assert.Equal(t, []string{"f0", "f1", "f2"}, []string{page.Keys[0].Key, page.Keys[1].Key, page.Keys[2].Key})

	page, err = rig.reader.Scan(ctx, "s", readNow(), store.Page{Limit: 3, Cursor: page.Next})
	require.NoError(t, err)
	require.Len(t, page.Keys, 1)
	assert.Equal(t, "f3", page.Keys[0].Key)
	assert.Empty(t, page.Next)
}

// TestStore_RealServer_Expiry: documents past their expiry are left out whether or not the time to live monitor
// removed them yet.
func TestStore_RealServer_Expiry(t *testing.T) {
	t.Parallel()

	clock := newClock(readNow())
	rig := newServers(t).pairOn(t, 0, clock.Now)

	used := readNow().Add(-10 * time.Minute)
	rig.seed.Add(usage.Flag{FlagSet: "s", Key: "f"}, used, 4)

	ctx := t.Context()
	hourly := func() int64 {
		series, err := rig.reader.Counts(
			ctx,
			"s",
			store.Hour,
			used.Truncate(time.Hour),
			used.Add(time.Hour),
			[]string{"f"},
		)
		require.NoError(t, err)

		return series[0].Buckets[0].Count
	}

	assert.Equal(t, int64(4), hourly())

	clock.Advance(usagefold.DefaultHourlyRetention + 2*time.Hour)
	assert.Equal(t, int64(0), hourly(), "the bucket expired, the server may still hold it")

	got, err := rig.reader.LastUsed(ctx, "s", []string{"f"})
	require.NoError(t, err)
	assert.True(t, got[0].Seen, "a last use with no expiry never expires")
}

// TestStore_RealServer_ForeignDocuments: documents that the exporter could not have written are skipped by Counts,
// LastUsed and Scan alike, and the documents beside them are read.
func TestStore_RealServer_ForeignDocuments(t *testing.T) {
	t.Parallel()

	rig := newServers(t).pairOn(t, 0, readNow)
	ctx := t.Context()
	start := readNow().Add(-2 * time.Hour).Truncate(time.Hour)
	bucketKey := func(res, flag string) bson.D {
		return bson.D{
			{Key: "s", Value: "s"}, {Key: "r", Value: res}, {Key: "b", Value: start.Unix()}, {Key: "f", Value: flag},
		}
	}
	reordered := bson.D{
		{Key: "f", Value: "reordered"}, {Key: "s", Value: "s"}, {Key: "r", Value: "h"}, {Key: "b", Value: start.Unix()},
	}
	bucketDoc := func(key bson.D, n any) bson.D { return bson.D{{Key: idField, Value: key}, {Key: "n", Value: n}} }

	_, err := rig.base.Collection("semaphore_usage_buckets").InsertMany(ctx, []any{
		bucketDoc(bucketKey("h", goodFlag), int64(3)),
		bucketDoc(bucketKey("h", int32Flag), int32(4)),
		bucketDoc(bucketKey("h", "double"), 4.0),
		bucketDoc(bucketKey("h", "text"), "seven"),
		bucketDoc(bucketKey("h", "negative"), int64(-5)),
		bucketDoc(bucketKey("h", "bad\xff"), int64(5)),
		bucketDoc(bucketKey("w", "week"), int64(5)),
		bucketDoc(reordered, int64(5)),
		bson.D{
			{Key: idField, Value: bucketKey("h", "nullexp")},
			{Key: "n", Value: int64(5)},
			{Key: expField, Value: nil},
		},
		bson.D{{Key: idField, Value: "not a key"}, {Key: "n", Value: int64(5)}},
	})
	require.NoError(t, err)

	series, err := rig.reader.Counts(ctx, "s", store.Hour, start, start.Add(time.Hour), nil)
	require.NoError(t, err)

	got := map[string]int64{}
	for _, one := range series {
		got[one.Key] = one.Buckets[0].Count
	}

	assert.Equal(t, map[string]int64{goodFlag: 3, int32Flag: 4}, got)

	lastKey := func(flag string) bson.D { return bson.D{{Key: "s", Value: "s"}, {Key: "f", Value: flag}} }
	lastDoc := func(key bson.D, at any) bson.D { return bson.D{{Key: idField, Value: key}, {Key: "at", Value: at}} }

	_, err = rig.base.Collection("semaphore_usage_last").InsertMany(ctx, []any{
		lastDoc(lastKey(goodFlag), int64(100)),
		lastDoc(lastKey(int32Flag), int32(101)),
		lastDoc(lastKey("double"), 102.0),
		lastDoc(lastKey("text"), "now"),
		lastDoc(lastKey("negative"), int64(-1)),
		lastDoc(lastKey("bad\xff"), int64(103)),
		lastDoc(bson.D{{Key: "f", Value: "reordered"}, {Key: "s", Value: "s"}}, int64(104)),
		bson.D{{Key: idField, Value: lastKey("nullexp")}, {Key: "at", Value: int64(105)}, {Key: expField, Value: nil}},
		lastDoc(bson.D{{Key: "s", Value: "s"}, {Key: "f", Value: int64(7)}}, int64(106)),
	})
	require.NoError(t, err)

	last, err := rig.reader.LastUsed(ctx, "s", nil)
	require.NoError(t, err)

	lastKeys := make([]string, 0, len(last))
	for _, one := range last {
		lastKeys = append(lastKeys, one.Key)
	}

	assert.Equal(t, []string{goodFlag, int32Flag}, lastKeys)

	var scanned []string

	page := store.Page{Limit: 1}

	for {
		out, scanErr := rig.reader.Scan(ctx, "s", readNow(), page)
		require.NoError(t, scanErr)

		for _, one := range out.Keys {
			scanned = append(scanned, one.Key)
		}

		if out.Next == "" {
			break
		}

		page.Cursor = out.Next
	}

	assert.Equal(t, []string{goodFlag, int32Flag}, scanned)
}

// TestStore_RealServer_ScanBoundedOnForeignRun: ten thousand last uses of a name that the exporter never writes before
// the one good entry (the case that took 5,001 queries) cost a handful of queries for a page of one.
func TestStore_RealServer_ScanBoundedOnForeignRun(t *testing.T) {
	t.Parallel()

	rig := newServers(t).pairOn(t, 0, readNow)

	const poison = 10_000

	docs := make([]any, 0, poison+1)
	for i := range poison {
		docs = append(docs, bson.D{
			{Key: idField, Value: bson.D{{Key: "s", Value: "s"}, {Key: "f", Value: fmt.Sprintf("bad\xff%d", i)}}},
			{Key: "at", Value: int64(i + 1)},
		})
	}

	docs = append(docs, bson.D{
		{Key: idField, Value: bson.D{{Key: "s", Value: "s"}, {Key: "f", Value: goodFlag}}},
		{Key: "at", Value: int64(poison + 10)},
	})

	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()

	_, err := rig.base.Collection("semaphore_usage_last").InsertMany(ctx, docs)
	require.NoError(t, err)

	before := len(rig.finds.calls)

	out, err := rig.reader.Scan(ctx, "s", readNow(), store.Page{Limit: 1})
	require.NoError(t, err)
	require.Len(t, out.Keys, 1)
	assert.Equal(t, goodFlag, out.Keys[0].Key)
	t.Logf("queries for one scan over %d foreign documents: %d", poison, len(rig.finds.calls)-before)
	assert.LessOrEqual(t, len(rig.finds.calls)-before, 30, "5,001 queries before the rounds grew")
}

// TestStore_RealServer_Denied: an answer of the server reaches the caller as its code, with no collection name.
func TestStore_RealServer_Denied(t *testing.T) {
	t.Parallel()

	rig := newServers(t).pairOn(t, 0, readNow)

	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()

	// a filter operator that the server refuses stands for any refusal: the code is that of the server
	bad := mongostore.FindFunc(func(
		ctx context.Context, collection string, _ bson.D, opts *options.FindOptionsBuilder,
	) (*mongo.Cursor, error) {
		return rig.base.Collection(collection).Find(ctx, bson.D{{Key: "$nope", Value: 1}}, opts)
	})

	reader, err := mongostore.New(bad, "")
	require.NoError(t, err)

	_, err = reader.LastUsed(ctx, "s", nil)
	require.ErrorIs(t, err, store.ErrReplied)

	code, ok := store.ReplyCode(err)
	require.True(t, ok)
	assert.Equal(t, "2", code, "BadValue")
	assert.NotContains(t, err.Error(), "semaphore_usage")
}
