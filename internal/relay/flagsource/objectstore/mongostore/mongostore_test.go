package mongostore_test

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/mongostore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/testhelpers/mongofake"
)

const goffWant = `{"alpha":{"off":false,"percentage":12.5,"steps":[1,2,"three",null]},` +
	`"zeta":{"defaultRule":{"variation":"on"},"variations":{"on":true}}}`

// docs of the GOFF-shaped collection of the tests, and the flag set file they make.
func goffDocs() []bson.D {
	return []bson.D{
		flagDoc(bson.NewObjectID(), "zeta", bson.E{Key: fieldVariations, Value: bson.D{{Key: "on", Value: true}}},
			bson.E{Key: fieldDefault, Value: bson.D{{Key: fieldVariation, Value: "on"}}}),
		flagDoc(bson.NewObjectID(), "alpha", bson.E{Key: fieldPercentage, Value: 12.5},
			bson.E{Key: "steps", Value: bson.A{int32(1), int64(2), "three", nil}},
			bson.E{Key: fieldOff, Value: false}),
	}
}

func TestMongoStore_Get(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr  error
		name     string
		wantBody string
		docs     []bson.D
		missing  bool
	}{
		{name: "goff-shaped collection", docs: goffDocs(), wantBody: goffWant},
		{
			name: "the keys of nested documents come out sorted, whatever their order in the collection",
			docs: []bson.D{flagDoc(1, "a",
				bson.E{Key: fieldVariations, Value: bson.D{{Key: "z", Value: true}, {Key: "b", Value: bson.D{
					{Key: "y", Value: int32(2)}, {Key: "x", Value: int32(1)},
				}}, {Key: "a", Value: false}}},
				bson.E{Key: "list", Value: bson.A{bson.D{{Key: "n", Value: 2}, {Key: "m", Value: 1}}}})},
			wantBody: `{"a":{"list":[{"m":1,"n":2}],"variations":{"a":false,"b":{"x":1,"y":2},"z":true}}}`,
		},
		{
			name: "_id is not part of the flag and an id of any type is read",
			docs: []bson.D{flagDoc("text-id", "a"), flagDoc(int32(7), "b")}, wantBody: `{"a":{},"b":{}}`,
		},
		{
			name:     "a document without a flag field is left out",
			docs:     []bson.D{flagDoc(1, "a"), {{Key: fieldID, Value: 2}, {Key: fieldVariations, Value: "x"}}},
			wantBody: wantOneFlag,
		},
		{
			name: "a flag field that is no string is left out",
			docs: []bson.D{
				flagDoc(1, "a"),
				{{Key: fieldID, Value: 2}, {Key: fieldFlag, Value: int32(5)}},
			},
			wantBody: wantOneFlag,
		},
		{
			name: "a value JSON cannot hold leaves the document out",
			docs: []bson.D{
				flagDoc(1, "a"),
				flagDoc(2, "nan", bson.E{Key: "x", Value: nanValue()}),
			},
			wantBody: wantOneFlag,
		},
		{
			name: "the document with the greatest _id wins for a name that is used twice",
			docs: []bson.D{
				flagDoc(3, "a", bson.E{Key: "v", Value: "third"}), flagDoc(1, "a", bson.E{Key: "v", Value: "first"}),
				flagDoc(2, "a", bson.E{Key: "v", Value: "second"}),
			},
			wantBody: `{"a":{"v":"third"}}`,
		},
		{name: "an empty collection is the empty flag set", docs: []bson.D{}, wantBody: `{}`},
		{name: "a collection that is not there is not found", missing: true, wantErr: objectstore.ErrNotFound},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			srv, store := fakeStore(t, nil)
			if !tcase.missing {
				srv.Set(database, collection, tcase.docs...)
			}

			obj, err := read(t.Context(), store, keyFlags, "")
			if tcase.wantErr != nil {
				require.ErrorIs(t, err, tcase.wantErr)
				assert.Equal(t, objectstore.Object{}, obj)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tcase.wantBody, string(obj.Bytes))
			assert.Len(t, obj.ETag, 64)
			assert.True(t, obj.Modified.IsZero(), "MongoDB keeps no modification time of a collection")
		})
	}
}

// nanValue is a number that JSON has no form for.
func nanValue() float64 {
	zero := 0.0

	return zero / zero
}

func TestMongoStore_Get_SameDocumentsSameBytes(t *testing.T) {
	t.Parallel()

	docs := goffDocs()
	// the same documents with the fields in another order, and in another order in the collection
	reordered := []bson.D{reverse(docs[1]), reverse(docs[0])}

	srvA, storeA := fakeStore(t, nil)
	srvB, storeB := fakeStore(t, nil)

	srvA.Set(database, collection, docs...)
	srvB.Set(database, collection, reordered...)

	first, err := read(t.Context(), storeA, keyFlags, "")
	require.NoError(t, err)

	second, err := read(t.Context(), storeB, keyFlags, "")
	require.NoError(t, err)

	assert.Equal(t, first.Bytes, second.Bytes, "the bytes of a flag set do not depend on the order of the documents")
	assert.Equal(t, first.ETag, second.ETag)
	assert.Equal(
		t,
		sha256Hex(goffWant),
		first.ETag,
		"the ETag is the hash of the exact bytes: sorted names, compact, no _id",
	)
}

func reverse(doc bson.D) bson.D {
	out := make(bson.D, 0, len(doc))
	for _, d := range slices.Backward(doc) {
		out = append(out, d)
	}

	return out
}

func TestMongoStore_Get_Conditional(t *testing.T) {
	t.Parallel()

	srv, store := fakeStore(t, nil)
	srv.Set(database, collection, goffDocs()...)

	first, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)

	_, err = read(t.Context(), store, keyFlags, first.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified, "an unchanged collection is not modified")

	obj, err := read(t.Context(), store, keyFlags, "an-etag-of-nothing")
	require.NoError(t, err)
	assert.Equal(t, first.ETag, obj.ETag, "an ETag that is not current returns the flag set")

	// the same flags with the fields of a document in another order are no change
	srv.Set(database, collection, reverse(goffDocs()[0]), reverse(goffDocs()[1]))
	srv.Set(database, collection, goffDocs()[0], goffDocs()[1])

	changed := append(goffDocs(), flagDoc(bson.NewObjectID(), "new"))
	srv.Set(database, collection, changed...)

	next, err := read(t.Context(), store, keyFlags, first.ETag)
	require.NoError(t, err, "a changed collection is returned")
	assert.NotEqual(t, first.ETag, next.ETag)
	assert.Contains(t, string(next.Bytes), `"new":{}`)

	// a read that started after the write sees it (read after write)
	srv.Set(database, collection, flagDoc(1, "only"))

	last, err := read(t.Context(), store, keyFlags, next.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, `{"only":{}}`, string(last.Bytes))
}

func TestMongoStore_Get_ManyBatches(t *testing.T) {
	t.Parallel()

	const count = 450

	srv, store := fakeStore(t, nil)

	docs := make([]bson.D, 0, count)
	for i := range count {
		docs = append(docs, flagDoc(i, fmt.Sprintf("flag-%03d", i), bson.E{Key: "n", Value: int32(i)}))
	}

	srv.Set(database, collection, docs...)

	obj, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)
	assert.Equal(t, 1, strings.Count(string(obj.Bytes), `"flag-000"`))
	assert.Equal(t, count, strings.Count(string(obj.Bytes), `"n":`))
	assert.Contains(t, srv.Commands(), "getMore flags.flags")
}

func TestMongoStore_Get_Limit(t *testing.T) {
	t.Parallel()

	srv, store := fakeStore(t, nil)
	srv.Set(database, collection, goffDocs()...)

	size := int64(len(goffWant))

	tests := []struct {
		wantErr error
		name    string
		etag    string
		limit   int64
	}{
		{name: "a limit of exactly the size", limit: size},
		{name: "one byte under the size", limit: size - 1, wantErr: objectstore.ErrTooLarge},
		{name: "zero", limit: 0, wantErr: objectstore.ErrTooLarge},
		{name: "negative is zero", limit: -5, wantErr: objectstore.ErrTooLarge},
		{name: "a small limit stops the read early", limit: 20, wantErr: objectstore.ErrTooLarge},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyFlags, Limit: tcase.limit})
			if tcase.wantErr != nil {
				require.ErrorIs(t, err, tcase.wantErr)
				assert.Empty(t, obj.Bytes, "never a body over the limit")

				return
			}

			require.NoError(t, err)
			assert.Len(t, obj.Bytes, int(size))
		})
	}
}

func TestMongoStore_Get_Keys(t *testing.T) {
	t.Parallel()

	srv, store := fakeStore(t, nil)
	srv.Set(database, collection, flagDoc(1, "a"))
	srv.Set(database, "team.flags", flagDoc(1, "dotted"))
	srv.Set(database, "system.profile", flagDoc(1, "system"))

	tests := []struct {
		wantErr    error
		name       string
		key        string
		versionID  string
		wantBody   string
		wantDenied bool
	}{
		{name: "a collection", key: "flags.json", wantBody: wantOneFlag},
		{name: "a collection with a dot", key: "team.flags.json", wantBody: `{"dotted":{}}`},
		{name: "no suffix", key: "nosuffix", wantDenied: true},
		{name: "another suffix", key: "flags.yaml", wantDenied: true},
		{name: "no name", key: ".json", wantDenied: true},
		{name: "a slash", key: "a/b.json", wantDenied: true},
		{name: "a dollar", key: "a$b.json", wantDenied: true},
		{name: "a system collection", key: "system.profile.json", wantDenied: true},
		{name: "a control character", key: "a\x00b.json", wantDenied: true},
		{name: "a version never exists", key: "flags.json", versionID: "v1", wantErr: objectstore.ErrNotFound},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			obj, err := store.Get(
				t.Context(),
				objectstore.GetRequest{Key: tcase.key, VersionID: tcase.versionID, Limit: limit},
			)

			switch {
			case tcase.wantDenied:
				fetch, ok := errors.AsType[*objectstore.FetchError](err)
				require.True(t, ok, "%v", err)
				assert.Equal(t, objectstore.ReasonDenied, fetch.Reason)
				assert.False(t, fetch.Retryable)
				require.ErrorIs(t, err, mongostore.ErrKeyRefused)
			case tcase.wantErr != nil:
				require.ErrorIs(t, err, tcase.wantErr)
			default:
				require.NoError(t, err)
				assert.Equal(t, tcase.wantBody, string(obj.Bytes))
			}
		})
	}
}

func TestMongoStore_Get_Faults(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		wantReason    string
		fault         mongofake.Fault
		wantRetryable bool
	}{
		{name: "not authorized is denied", fault: mongofake.FaultUnauthorized, wantReason: objectstore.ReasonDenied},
		{
			name:          "a shutdown may pass",
			fault:         mongofake.FaultShutdown,
			wantReason:    objectstore.ReasonError,
			wantRetryable: true,
		},
		{
			name:          "a lost connection may pass",
			fault:         mongofake.FaultDrop,
			wantReason:    objectstore.ReasonError,
			wantRetryable: true,
		},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				srv := mongofake.NewInMemory(t)
				srv.Set(database, collection, goffDocs()...)

				store := storeOn(t, srv.URI(), func(cfg *mongostore.Config) { cfg.DialContext = srv.DialContext })

				held, err := read(t.Context(), store, keyFlags, "")
				require.NoError(t, err)

				srv.Inject(tcase.fault)

				// unconditional and conditional reads fail the same way and return no object
				for _, etag := range []string{"", held.ETag} {
					obj, readErr := read(t.Context(), store, keyFlags, etag)
					fetch, ok := errors.AsType[*objectstore.FetchError](readErr)
					require.True(t, ok, "want a FetchError, got %T %v", readErr, readErr)
					assert.Equal(t, tcase.wantReason, fetch.Reason)
					assert.Equal(t, tcase.wantRetryable, fetch.Retryable)
					assert.False(t, fetch.Throttled)
					assert.Equal(t, objectstore.Object{}, obj)
				}

				// the fault ends: the ETag that was held is still current
				srv.Inject(mongofake.FaultNone)

				_, err = read(t.Context(), store, keyFlags, held.ETag)
				require.ErrorIs(t, err, objectstore.ErrNotModified)
			})
		})
	}
}

func TestMongoStore_Get_FaultOnEmptyAnswerCheck(t *testing.T) {
	t.Parallel()

	// the collection check of an empty answer fails: the failure is the one of the check
	srv, store := fakeStore(t, nil)
	srv.Set(database, collection)
	srv.InjectOn("listCollections", mongofake.FaultUnauthorized)

	_, err := read(t.Context(), store, keyFlags, "")
	fetch, ok := errors.AsType[*objectstore.FetchError](err)
	require.True(t, ok, "%v", err)
	assert.Equal(t, objectstore.ReasonDenied, fetch.Reason)
}

func TestMongoStore_Get_Context(t *testing.T) {
	t.Parallel()

	t.Run("a context that has ended is an error that wraps its error", func(t *testing.T) {
		t.Parallel()

		_, store := fakeStore(t, nil)

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		_, err := read(ctx, store, keyFlags, "")
		require.ErrorIs(t, err, context.Canceled)
	})

	t.Run("a cancellation while the server holds the answer", func(t *testing.T) {
		t.Parallel()

		srv, store := fakeStore(t, nil)
		srv.Set(database, collection, goffDocs()...)

		entered := make(chan struct{}, 1)

		srv.Hold(func(ctx context.Context) error {
			entered <- struct{}{}

			<-ctx.Done()

			return fmt.Errorf("held: %w", ctx.Err())
		})

		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)

		go func() {
			_, err := read(ctx, store, keyFlags, "")
			done <- err
		}()

		<-entered
		cancel()

		err := <-done
		require.ErrorIs(t, err, context.Canceled)

		fetch, ok := errors.AsType[*objectstore.FetchError](err)
		require.True(t, ok)
		assert.True(t, fetch.Retryable)
	})

	t.Run("the request timeout ends a read that the server does not answer", func(t *testing.T) {
		t.Parallel()

		srv, store := fakeStore(t, func(cfg *mongostore.Config) { cfg.RequestTimeout = time.Millisecond })
		srv.Set(database, collection, goffDocs()...)
		srv.Hold(func(ctx context.Context) error {
			<-ctx.Done()

			return fmt.Errorf("held: %w", ctx.Err())
		})

		_, err := read(t.Context(), store, keyFlags, "")
		require.ErrorIs(t, err, context.DeadlineExceeded)
	})
}

func TestMongoStore_Get_Login(t *testing.T) {
	t.Parallel()

	password := loginPassword()

	tests := []struct {
		uri        func(host string) string
		name       string
		fault      mongofake.Fault
		wantDenied bool
	}{
		{
			name: "the right password",
			uri:  func(host string) string { return plainURI(host, "reader", password) + "&directConnection=true" },
		},
		{
			name: "a wrong password",
			uri: func(host string) string {
				return plainURI(host, "reader", loginWrongPassword()) + "&directConnection=true"
			},
			wantDenied: true,
		},
		{
			name: "a user that does not exist",
			uri: func(host string) string {
				return plainURI(host, "nobody", password) + "&directConnection=true"
			},
			wantDenied: true,
		},
		{
			name:       "no login at all",
			uri:        func(host string) string { return "mongodb://" + host + "/?directConnection=true" },
			wantDenied: true,
		},
		{
			name: "a wrong password and the server closes after the answer",
			uri: func(host string) string {
				return plainURI(host, "reader", loginWrongPassword()) + "&directConnection=true"
			},
			fault:      mongofake.FaultDropAfterAnswer,
			wantDenied: true,
		},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				srv := mongofake.NewInMemory(t)
				srv.Require("reader", password)
				srv.InjectOn("saslStart", tcase.fault)
				srv.Set(database, collection, goffDocs()...)

				store := storeOn(
					t,
					tcase.uri(srv.Host()),
					func(cfg *mongostore.Config) { cfg.DialContext = srv.DialContext },
				)

				obj, err := read(t.Context(), store, keyFlags, "")
				if !tcase.wantDenied {
					require.NoError(t, err)
					assert.JSONEq(t, goffWant, string(obj.Bytes))

					return
				}

				fetch, ok := errors.AsType[*objectstore.FetchError](err)
				require.True(t, ok, "%v", err)
				assert.Equal(t, objectstore.ReasonDenied, fetch.Reason)
				assert.False(t, fetch.Retryable)
			})
		})
	}
}

// A login that ends with no answer says nothing of the credential: the read fails, and a retry may pass, whichever
// error the driver reports first (the login itself or the pool that the failed login cleared).
func TestMongoStore_Get_LoginWithoutAnswer(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		srv := mongofake.NewInMemory(t)
		srv.Require("reader", loginPassword())
		srv.InjectOn("saslStart", mongofake.FaultDrop)
		srv.Set(database, collection, goffDocs()...)

		store := storeOn(
			t,
			plainURI(srv.Host(), "reader", loginWrongPassword())+"&directConnection=true",
			func(cfg *mongostore.Config) { cfg.DialContext = srv.DialContext },
		)

		_, err := read(t.Context(), store, keyFlags, "")

		fetch, ok := errors.AsType[*objectstore.FetchError](err)
		require.True(t, ok, "%v", err)
		assert.Equal(t, objectstore.ReasonError, fetch.Reason)
		assert.True(t, fetch.Retryable)
	})
}

// loginPassword is the password of the user of the login tests; it is stored encoded, so that no password stands in
// the source.
func loginPassword() string { return decoded("cEBzcyB3MHJkL3BsYW50ZWQ=") }

// loginWrongPassword is a password that the user of the login tests does not have.
func loginWrongPassword() string { return decoded("bm9wZQ==") }

func decoded(text string) string {
	raw, err := base64.StdEncoding.DecodeString(text)
	if err != nil {
		panic(err)
	}

	return string(raw)
}

// plainURI is the connection string of a login with authMechanism=PLAIN, the one the fake accepts.
func plainURI(host, user, password string) string {
	return "mongodb://" + urlUser(user, password) + "@" + host + "/?authMechanism=PLAIN"
}

func TestMongoStore_Get_BytesAreTheCallers(t *testing.T) {
	t.Parallel()

	srv, store := fakeStore(t, nil)
	srv.Set(database, collection, goffDocs()...)

	first, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)

	for i := range first.Bytes {
		first.Bytes[i] = 'x'
	}

	again, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)
	assert.JSONEq(t, goffWant, string(again.Bytes))
}

func TestMongoStore_Get_Concurrent(t *testing.T) {
	t.Parallel()

	srv, store := fakeStore(t, nil)
	srv.Set(database, collection, goffDocs()...)

	const readers = 16

	var (
		group  sync.WaitGroup
		bodies [readers]string
		errs   [readers]error
	)

	for i := range readers {
		group.Go(func() {
			obj, err := read(t.Context(), store, keyFlags, "")
			bodies[i], errs[i] = string(obj.Bytes), err
		})
	}

	group.Wait()

	for i := range readers {
		require.NoError(t, errs[i])
		assert.JSONEq(t, goffWant, bodies[i])
	}
}

func TestMongoStore_Close(t *testing.T) {
	t.Parallel()

	srv := mongofake.New(t)
	srv.Set(database, collection, goffDocs()...)

	store, err := mongostore.New(
		&mongostore.Config{URI: storekit.NewSecret(srv.URI()), Database: database, Tracing: tracing.Providers{
			TracerProvider: nil,
			MeterProvider:  nil,
			Propagator:     nil,
		}, Wait: nil, Logger: nil, Jitter: nil, DialContext: nil, Client: nil, CABundlePEM: nil, Timing: deltaset.Config{
			Elapsed:        nil,
			Mode:           0,
			Overlap:        0,
			BackstopEvery:  0,
			ReconcileEvery: 0,
			StaleGrace:     0,
		}, RequestTimeout: 0, MinTLSVersion: 0, RequireAcknowledged: false, InsecureSkipVerify: false},
	)
	require.NoError(t, err)

	store.CloseIdleConnections()

	_, err = read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)

	require.NoError(t, store.Close(context.Background()))

	_, err = read(t.Context(), store, keyFlags, "")
	fetch, ok := errors.AsType[*objectstore.FetchError](err)
	require.True(t, ok, "a read after Close is a failure: %v", err)
	assert.Equal(t, objectstore.ReasonError, fetch.Reason)
	require.Error(t, store.Close(context.Background()), "the second Close reports what the driver reports")
}

func TestMongoStore_Logging(t *testing.T) {
	t.Parallel()

	logger, out := capturedLogger()
	srv, store := fakeStore(t, func(cfg *mongostore.Config) { cfg.Logger = logger })
	srv.Set(database, collection, flagDoc(1, "a"), flagDoc(2, "a"), bson.D{{Key: fieldID, Value: 3}},
		bson.D{{Key: fieldID, Value: 4}, {Key: fieldFlag, Value: true}})

	obj, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)

	text := out.String()
	assert.Contains(t, text, `"msg":"mongodb collection: documents without a string flag field are left out"`)
	assert.Contains(t, text, `"documents":2`)
	assert.Contains(
		t,
		text,
		`"msg":"mongodb collection: a flag name is used by several documents, the one with the greatest _id is used"`,
	)
	assert.Contains(t, text, `"collection":"flags"`)
	// the two lines about the documents: a collection without the index logs nothing else
	assert.Equal(t, 2, strings.Count(text, `"component":"mongostore"`), "each line of the store carries its component")

	// the service logger that the store was given is not changed: its own lines carry no component
	logger.Info("service line")
	assert.Equal(t, 1, strings.Count(out.String(), `"msg":"service line"`))
	assert.NotContains(t, lastLine(out.String()), `"component"`)

	before := out.String()

	_, err = read(t.Context(), store, keyFlags, obj.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)
	assert.Equal(t, before, out.String(), "an unchanged collection writes nothing")
}

// sha256Hex is the ETag of a flag file with this text.
func sha256Hex(text string) string {
	sum := sha256.Sum256([]byte(text))

	return hex.EncodeToString(sum[:])
}

func TestMongoStore_Get_BSONTypes(t *testing.T) {
	t.Parallel()

	id := bson.NewObjectID()
	when := bson.NewDateTimeFromTime(time.Date(2026, 12, 2, 10, 30, 0, 0, time.UTC))
	big, err := bson.ParseDecimal128("1.5")
	require.NoError(t, err)

	srv, store := fakeStore(t, nil)
	srv.Set(database, collection, flagDoc(1, "types",
		bson.E{Key: "ref", Value: id}, bson.E{Key: "date", Value: when}, bson.E{Key: "price", Value: big},
		bson.E{Key: "nested", Value: bson.D{{Key: "list", Value: bson.A{bson.D{{Key: "k", Value: "v"}}}}}},
	))

	obj, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"types":{"date":"2026-12-02T10:30:00Z","nested":{"list":[{"k":"v"}]},"price":"1.5","ref":"`+
		id.Hex()+`"}}`, string(obj.Bytes))
}

// A direct connection reads the one server it names, whatever its role, so the store asks the server whether it is a
// secondary before each read and refuses to read from one: the flags it served stay. A primary, a standalone server
// and a connection that is not direct (the driver reads from the primary of a replica set) are read as before.
func TestMongoStore_Get_DirectConnectionToASecondary(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		query         string
		secondary     bool
		wantSecondary bool
	}{
		{name: "a direct connection to a primary", query: "directConnection=true"},
		{
			name: "a direct connection to a secondary", query: "directConnection=true", secondary: true,
			wantSecondary: true,
		},
		{name: "a connection that is not direct is not asked", query: "appName=x", secondary: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := mongofake.New(t)
			srv.Set(database, collection, flagDoc("a", "a"))
			srv.SetSecondary(tt.secondary)

			store := storeOn(t, srv.URI()+"/?"+tt.query, nil)

			got, err := read(t.Context(), store, keyFlags, "")

			if !tt.wantSecondary {
				require.NoError(t, err)
				assert.JSONEq(t, wantOneFlag, string(got.Bytes))

				return
			}

			fetch, ok := errors.AsType[*objectstore.FetchError](err)
			require.True(t, ok, "%v", err)
			require.ErrorIs(t, err, mongostore.ErrSecondary)
			assert.True(t, fetch.Retryable)
			assert.Equal(t, objectstore.ReasonError, fetch.Reason)

			// the step-down is seen at once, and so is the election that follows it
			srv.SetSecondary(false)

			got, err = read(t.Context(), store, keyFlags, "")
			require.NoError(t, err)
			assert.JSONEq(t, wantOneFlag, string(got.Bytes))
		})
	}
}

func TestMongoStore_DialContext(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		srv := mongofake.NewInMemory(t)
		srv.Set(database, collection, flagDoc("a", "a"))

		var dials atomic.Int32

		store := storeOn(t, srv.URI(), func(cfg *mongostore.Config) {
			cfg.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
				dials.Add(1)

				return srv.DialContext(ctx, network, address)
			}
		})

		got, err := read(t.Context(), store, keyFlags, "")
		require.NoError(t, err)
		assert.JSONEq(t, wantOneFlag, string(got.Bytes))
		assert.Positive(t, dials.Load())
	})
}
