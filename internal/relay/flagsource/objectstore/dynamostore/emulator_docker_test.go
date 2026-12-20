//go:build docker

package dynamostore_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/dynamostore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/dynamokey"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

// emulatorEnv is a fresh table of the shared gopherstack emulator in the single table layout, written with the real
// SDK, and a client for the store that goes through the spy.
type emulatorEnv struct {
	admin   *dynamodb.Client
	client  *dynamodb.Client
	spy     *spyTransport
	table   string
	elapsed time.Duration
	mu      sync.Mutex
}

func newEmulatorEnv(t *testing.T) *emulatorEnv {
	t.Helper()

	return newEmulatorEnvWith(t, true)
}

// newEmulatorEnvWith is a fresh table with the index changed, or without it.
func newEmulatorEnvWith(t *testing.T, index bool) *emulatorEnv {
	t.Helper()

	srv := gopherstack.Connect(t)
	cfg := srv.MustAwsConfig(t)
	// The spy forwards to the stock transport and only calls the local emulator, so no timeout is needed.
	spy := &spyTransport{next: http.DefaultTransport} //nolint:forbidigo // reason in the comment above

	env := &emulatorEnv{
		admin: dynamodb.NewFromConfig(cfg),
		spy:   spy,
		table: gopherstack.UniqueName(t, "flags"),
		client: dynamodb.New(dynamodb.Options{
			Region:       gopherstack.Region,
			BaseEndpoint: aws.String(srv.Endpoint),
			Credentials: credentials.NewStaticCredentialsProvider(
				gopherstack.AccessKey,
				gopherstack.SecretKey,
				"",
			),
			HTTPClient: &http.Client{Transport: spy},
		}),
	}

	env.createTable(t, index)

	return env
}

// createTable is the table the docs ask for: keys pk and sk and the index changed on pk and upd, keys only.
func (e *emulatorEnv) createTable(t *testing.T, index bool) {
	t.Helper()

	var indexes []types.GlobalSecondaryIndex

	if index {
		indexes = []types.GlobalSecondaryIndex{{
			IndexName: aws.String(dynamokey.IndexChanged),
			KeySchema: []types.KeySchemaElement{
				{AttributeName: aws.String(dynamokey.AttrPK), KeyType: types.KeyTypeHash},
				{AttributeName: aws.String(dynamokey.AttrUpd), KeyType: types.KeyTypeRange},
			},
			Projection: &types.Projection{ProjectionType: types.ProjectionTypeKeysOnly},
		}}
	}

	attrs := []types.AttributeDefinition{
		{AttributeName: aws.String(dynamokey.AttrPK), AttributeType: types.ScalarAttributeTypeS},
		{AttributeName: aws.String(dynamokey.AttrSK), AttributeType: types.ScalarAttributeTypeS},
	}

	if index {
		attrs = append(attrs, types.AttributeDefinition{
			AttributeName: aws.String(dynamokey.AttrUpd), AttributeType: types.ScalarAttributeTypeN,
		})
	}

	_, err := e.admin.CreateTable(t.Context(), &dynamodb.CreateTableInput{
		TableName:            aws.String(e.table),
		BillingMode:          types.BillingModePayPerRequest,
		AttributeDefinitions: attrs,
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String(dynamokey.AttrPK), KeyType: types.KeyTypeHash},
			{AttributeName: aws.String(dynamokey.AttrSK), KeyType: types.KeyTypeRange},
		},
		GlobalSecondaryIndexes: indexes,
	})
	require.NoError(t, err)
}

func (e *emulatorEnv) put(t *testing.T, item map[string]types.AttributeValue) {
	t.Helper()

	_, err := e.admin.PutItem(t.Context(), &dynamodb.PutItemInput{TableName: aws.String(e.table), Item: item})
	require.NoError(t, err)
}

func (e *emulatorEnv) remove(t *testing.T, file, flag string) {
	t.Helper()

	_, err := e.admin.DeleteItem(t.Context(), &dynamodb.DeleteItemInput{
		TableName: aws.String(e.table),
		Key: map[string]types.AttributeValue{
			dynamokey.AttrPK: &types.AttributeValueMemberS{Value: "v1#" + file},
			dynamokey.AttrSK: &types.AttributeValueMemberS{Value: "flag#" + flag},
		},
	})
	require.NoError(t, err)
}

// emulatorFlag is the item of a flag: the definition is the map {"v": text}. An empty upd leaves the attributes of the
// update out (the item is not in the index).
func emulatorFlag(file, flag, text, upd string, rev int64) map[string]types.AttributeValue {
	item := map[string]types.AttributeValue{
		dynamokey.AttrPK: &types.AttributeValueMemberS{Value: "v1#" + file},
		dynamokey.AttrSK: &types.AttributeValueMemberS{Value: "flag#" + flag},
		"flag":           &types.AttributeValueMemberS{Value: flag},
		"def": &types.AttributeValueMemberM{
			Value: map[string]types.AttributeValue{"v": &types.AttributeValueMemberS{Value: text}},
		},
	}

	if upd != "" {
		item[dynamokey.AttrUpd] = &types.AttributeValueMemberN{Value: upd}
		item["rev"] = &types.AttributeValueMemberN{Value: strconv.FormatInt(rev, 10)}
	}

	return item
}

func emulatorTombstone(file, flag, upd string) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		dynamokey.AttrPK:  &types.AttributeValueMemberS{Value: "v1#" + file},
		dynamokey.AttrSK:  &types.AttributeValueMemberS{Value: "flag#" + flag},
		"flag":            &types.AttributeValueMemberS{Value: flag},
		dynamokey.AttrUpd: &types.AttributeValueMemberN{Value: upd},
		"del":             &types.AttributeValueMemberBOOL{Value: true},
	}
}

func (e *emulatorEnv) now() time.Duration {
	e.mu.Lock()
	defer e.mu.Unlock()

	return e.elapsed
}

func (e *emulatorEnv) advance(d time.Duration) {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.elapsed += d
}

// storeOn is a store whose sets read the elapsed time of the env and which does not wait between retries.
func (e *emulatorEnv) storeOn(t *testing.T) *dynamostore.Store {
	t.Helper()

	store, err := dynamostore.New(direct{client: e.client}, connName, nil,
		dynamostore.WithTable(e.table),
		dynamostore.WithTiming(deltaset.Config{Elapsed: e.now}),
		dynamostore.WithBackoff(func(int) time.Duration { return 0 }),
	)
	require.NoError(t, err)

	return store
}

// emulatorStore is the data of one file behind the contract: the items of the emulator table.
type emulatorStore struct {
	storetest.NoStoreCapabilities

	env  *emulatorEnv
	t    *testing.T
	file string
}

func (s *emulatorStore) Put(key, definition string, updated, rev int64) {
	s.env.put(s.t, emulatorFlag(s.file, key, definition, strconv.FormatInt(updated, 10), rev))
}

func (s *emulatorStore) PutWithoutUpdate(key, definition string) {
	s.env.put(s.t, emulatorFlag(s.file, key, definition, "", 0))
}

func (s *emulatorStore) HardDelete(key string) { s.env.remove(s.t, s.file, key) }

func (s *emulatorStore) Reads() int { return s.env.spy.itemReads() }

func (s *emulatorStore) Tombstone(key string, updated int64) bool {
	s.env.put(s.t, emulatorTombstone(s.file, key, strconv.FormatInt(updated, 10)))

	return true
}

// SetStoreNow makes the spy stamp every answer of the emulator with this Date: the emulator's own clock is real time
// and cannot be set, and the store reads the header it is given.
func (s *emulatorStore) SetStoreNow(ms int64) bool {
	s.env.spy.setFixedDate(time.UnixMilli(ms))

	return true
}

func (s *emulatorStore) PutUnreadable(key string, updated int64) bool {
	item := emulatorFlag(s.file, key, "", strconv.FormatInt(updated, 10), 0)
	item["def"] = &types.AttributeValueMemberM{
		Value: map[string]types.AttributeValue{"blob": &types.AttributeValueMemberB{Value: []byte{0, 1, 2}}},
	}

	s.env.put(s.t, item)

	return true
}

// emulatorAdapter reads one file through a store, as the polling engine does: it holds the ETag.
type emulatorAdapter struct {
	storetest.NoAdapterCapabilities

	env   *emulatorEnv
	t     *testing.T
	store *dynamostore.Store
	flags map[string]string
	other *emulatorAdapter
	file  string
	etag  string
	fail  bool
}

func (*emulatorAdapter) Mode() deltaset.Mode { return deltaset.TombstoneMode }

func (a *emulatorAdapter) Get(ctx context.Context) (map[string]string, bool, error) {
	if a.fail {
		// a refusal the SDK does not retry: every call of the read fails
		a.fail = false

		a.env.spy.arm(&fault{kind: callAny, code: codeDenied, status: http.StatusBadRequest})
		defer a.env.spy.arm(nil)
	}

	got, err := a.store.Get(ctx, objectstore.GetRequest{Key: a.file + ".json", ETag: a.etag, Limit: bodyLimit})

	switch {
	case errors.Is(err, objectstore.ErrNotModified):
		return maps.Clone(a.flags), true, nil
	case err != nil:
		return maps.Clone(a.flags), false, err
	}

	a.flags, a.etag = decode(a.t, got.Bytes), got.ETag

	return maps.Clone(a.flags), false, nil
}

func (a *emulatorAdapter) Advance(d time.Duration) { a.env.advance(d) }

func (a *emulatorAdapter) Restart() {
	a.store = a.env.storeOn(a.t)
	a.flags, a.etag = nil, ""
}

func (a *emulatorAdapter) FailNextRead() { a.fail = true }

func (a *emulatorAdapter) PanicNextRead() bool {
	a.env.spy.setBoom()

	return true
}

func (a *emulatorAdapter) Stats() deltaset.Stats {
	all := a.store.Stats()
	for i := range all {
		if all[i].Key == a.file {
			return all[i].Stats
		}
	}

	return deltaset.Stats{}
}

func (a *emulatorAdapter) SecondFile() (storetest.DeltaFixture, bool) {
	if a.other == nil {
		a.other = &emulatorAdapter{env: a.env, t: a.t, store: a.store, file: "other"}
	}

	return emulatorFixture(a.other), true
}

func emulatorFixture(adapter *emulatorAdapter) storetest.DeltaFixture {
	return storetest.DeltaFixture{
		Adapter: adapter,
		Store:   &emulatorStore{env: adapter.env, t: adapter.t, file: adapter.file},
	}
}

// The shared delta contract against the emulator. The Date header of the emulator is its real time and cannot be set,
// so the spy transport in front of it stamps the answers with the time a row asks for (SetStoreNow).
func TestEmulator_DeltaContract(t *testing.T) {
	t.Parallel()

	storetest.RunDeltaContract(t, func(t *testing.T) storetest.DeltaFixture {
		t.Helper()

		env := newEmulatorEnv(t)

		return emulatorFixture(&emulatorAdapter{env: env, t: t, store: env.storeOn(t), file: deltaFileKey})
	})
}

// The emulator sends a Date header, and the store gives it to the set.
func TestEmulator_SuppliesStoreClock(t *testing.T) {
	t.Parallel()

	env := newEmulatorEnv(t)
	env.put(t, emulatorFlag(deltaFileKey, "a", "uno", "1700000000000", 0))

	adapter := &emulatorAdapter{env: env, t: t, store: env.storeOn(t), file: deltaFileKey}

	flags, _, err := adapter.Get(t.Context())
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"a": "uno"}, flags)
	assert.True(t, adapter.Stats().StoreNowSupplied)
}

// emulatorDef is the item of a flag with the definition map def.
func emulatorDef(flag string, def map[string]types.AttributeValue) map[string]types.AttributeValue {
	item := emulatorFlag(deltaFileKey, flag, "", "1700000000000", 0)
	item["def"] = &types.AttributeValueMemberM{Value: def}

	return item
}

func emulatorGet(t *testing.T, store *dynamostore.Store, etag string, limit int64) (objectstore.Object, error) {
	t.Helper()

	got, err := store.Get(t.Context(), objectstore.GetRequest{Key: deltaKey, ETag: etag, Limit: limit})
	if err != nil {
		return objectstore.Object{}, fmt.Errorf("get: %w", err)
	}

	return got, nil
}

// The items of the table, with every attribute type the store reads, come out as the flag file.
func TestEmulator_Types(t *testing.T) {
	t.Parallel()

	env := newEmulatorEnv(t)
	num := func(text string) types.AttributeValue { return &types.AttributeValueMemberN{Value: text} }
	str := func(text string) types.AttributeValue { return &types.AttributeValueMemberS{Value: text} }

	env.put(t, emulatorDef("zeta", map[string]types.AttributeValue{
		"on":    &types.AttributeValueMemberBOOL{Value: true},
		"none":  &types.AttributeValueMemberNULL{Value: true},
		"pct":   num("12.50"),
		"big":   num("123456789012345678901234567890"),
		"steps": &types.AttributeValueMemberL{Value: []types.AttributeValue{num("1"), str("two")}},
		"rule": &types.AttributeValueMemberM{
			Value: map[string]types.AttributeValue{"variation": str("on"), "a": num("1")},
		},
		"tags": &types.AttributeValueMemberSS{Value: []string{"b", "a"}},
	}))
	env.put(t, emulatorDef("alpha", map[string]types.AttributeValue{}))

	got, err := emulatorGet(t, env.storeOn(t), "", bodyLimit)
	require.NoError(t, err)
	assert.JSONEq(t, `{"alpha":{},"zeta":{"big":123456789012345678901234567890,"none":null,"on":true,"pct":12.5,`+
		`"rule":{"a":1,"variation":"on"},"steps":[1,"two"],"tags":["a","b"]}}`, string(got.Bytes))
}

// A binary attribute cannot be read: with no definition held the flag is not in the file.
func TestEmulator_Binary(t *testing.T) {
	t.Parallel()

	env := newEmulatorEnv(t)
	env.put(t, emulatorDef("ok", map[string]types.AttributeValue{}))
	env.put(t, emulatorDef("blob", map[string]types.AttributeValue{
		"bytes": &types.AttributeValueMemberB{Value: []byte{1, 2}},
	}))

	got, err := emulatorGet(t, env.storeOn(t), "", bodyLimit)
	require.NoError(t, err)
	assert.JSONEq(t, `{"ok":{}}`, string(got.Bytes))
}

// A partition of more than one page of a Query (1 MB) is read whole, and the same partition gives the same ETag.
func TestEmulator_Pages(t *testing.T) {
	t.Parallel()

	env := newEmulatorEnv(t)
	filler := strings.Repeat("x", 100_000)

	var want strings.Builder

	_, _ = want.WriteString("{")

	const items = 25 // 2.5 MB of items: three pages at least

	for i := range items {
		name := "flag-" + strconv.Itoa(1000+i)
		env.put(t, emulatorFlag(deltaFileKey, name, filler, "1700000000000", 0))

		if i > 0 {
			_, _ = want.WriteString(",")
		}

		_, _ = want.WriteString(`"` + name + `":{"v":"` + filler + `"}`)
	}

	_, _ = want.WriteString("}")

	const big = 16 << 20

	store := env.storeOn(t)

	first, err := emulatorGet(t, store, "", big)
	require.NoError(t, err)
	assert.Equal(t, want.String(), string(first.Bytes))

	_, err = emulatorGet(t, store, first.ETag, big)
	require.ErrorIs(t, err, objectstore.ErrNotModified)

	again, err := emulatorGet(t, env.storeOn(t), "", big)
	require.NoError(t, err)
	assert.Equal(t, first.ETag, again.ETag)

	_, err = emulatorGet(t, env.storeOn(t), "", 150_000)
	require.ErrorIs(t, err, objectstore.ErrTooLarge)
}

// An empty partition is the empty file; a table that does not exist is not found.
func TestEmulator_Tables(t *testing.T) {
	t.Parallel()

	env := newEmulatorEnv(t)

	got, err := emulatorGet(t, env.storeOn(t), "", bodyLimit)
	require.NoError(t, err)
	assert.JSONEq(t, `{}`, string(got.Bytes))

	missing, err := dynamostore.New(direct{client: env.client}, connName, nil,
		dynamostore.WithTable(env.table+"-missing"))
	require.NoError(t, err)

	_, err = emulatorGet(t, missing, "", bodyLimit)
	require.ErrorIs(t, err, objectstore.ErrNotFound)
}

// A table without the index changed: the flags load, a later change is served at the next pass by the full read the
// store does instead, and the stats say the delta is unavailable. The emulator answers a Query on a missing index with
// ResourceNotFoundException (real DynamoDB: ValidationException); both take this road.
func TestEmulator_IndexMissing(t *testing.T) {
	t.Parallel()

	env := newEmulatorEnvWith(t, false)
	env.put(t, emulatorFlag(deltaFileKey, "a", "uno", "1700000000000", 0))

	adapter := &emulatorAdapter{env: env, t: t, store: env.storeOn(t), file: deltaFileKey}

	flags, _, err := adapter.Get(t.Context())
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"a": "uno"}, flags)

	env.put(t, emulatorFlag(deltaFileKey, "a", "dos", "1700000000100", 0))

	flags, _, err = adapter.Get(t.Context())
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"a": "dos"}, flags, "the change is served at the next pass")
	assert.True(t, adapter.Stats().DeltaUnavailable)
	assert.Equal(t, deltaset.ReasonDeltaUnavailable, adapter.Stats().LastFullReason)
}

// setFixedDate stamps every answer from now on with this Date, unless setDates gives one.
func (s *spyTransport) setFixedDate(at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.fixed = at
}
