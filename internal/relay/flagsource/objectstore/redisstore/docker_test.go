//go:build docker

package redisstore_test

import (
	"context"
	"crypto/rand"
	"encoding/json/v2"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	testcontainerredis "github.com/testcontainers/testcontainers-go/modules/redis"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/redisstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	aclGetRange = "+getrange"
	aclExists   = "+exists"
	aclStrlen   = "+strlen"
	aclNone     = "-@all"
	aclCmd      = "ACL"
	aclSetUser  = "SETUSER"

	aclScan     = "+scan"
	aclReaderPW = ">readerpw"
	aclReader   = "reader"
)

const reasonOneServer = "a real server cannot be made to fail, hold or throttle the read of one key: the stub rows do"

// namespaced is a store whose keys all live under a prefix of its own, so that the cases of a suite, which run together
// on one server and each expect an empty server, do not see each other. A key that no store accepts is passed as it is,
// so that the refusal is the store's.
type namespaced struct {
	*redisstore.Store

	ns string
}

// realBackend writes the keys of the namespace of a fixture.
type realBackend struct {
	admin *redis.Client
	ns    string
}

// The servers the rows run against: a real Redis, and a Valkey (the connection of type redis speaks to both).
func serverImages() []struct{ name, image string } {
	return []struct{ name, image string }{
		{name: "redis", image: "docker.io/redis:8-alpine"},
		{name: "valkey", image: "docker.io/valkey/valkey:9-alpine"},
	}
}

// startServer starts a server and returns its address.
func startServer(t *testing.T, image string) string {
	t.Helper()

	container, err := testcontainerredis.Run(t.Context(), image)
	testcontainers.CleanupContainer(t, container)
	require.NoError(t, err)

	address, err := container.Endpoint(t.Context(), "")
	require.NoError(t, err)

	return address
}

// eachServer runs the rows on every server, each on a server of its own.
func eachServer(t *testing.T, run func(t *testing.T, address string)) {
	t.Helper()

	for _, server := range serverImages() {
		t.Run(server.name, func(t *testing.T) {
			t.Parallel()

			run(t, startServer(t, server.image))
		})
	}
}

// adminOn is a client that writes what the rows read: no store, no limit.
func adminOn(t *testing.T, address string) *redis.Client {
	t.Helper()

	admin := redis.NewClient(&redis.Options{Addr: address, DisableIdentity: true})

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = admin.Close() })

	return admin
}

func (n namespaced) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	req.Key = n.key(req.Key)

	got, err := n.Store.Get(ctx, req)
	if err != nil {
		return got, fmt.Errorf("get: %w", err)
	}

	return got, nil
}

func (n namespaced) List(ctx context.Context, req objectstore.ListRequest) (objectstore.ListPage, error) {
	req.Prefix = n.ns + req.Prefix

	if req.Token != "" {
		req.Token = n.ns + req.Token
	}

	page, err := n.Store.List(ctx, req)
	if err != nil {
		return page, fmt.Errorf("list: %w", err)
	}

	page.Next = strings.TrimPrefix(page.Next, n.ns)

	for i := range page.Entries {
		page.Entries[i].Key = strings.TrimPrefix(page.Entries[i].Key, n.ns)
	}

	return page, nil
}

func (n namespaced) Head(ctx context.Context, key string) (objectstore.ListEntry, error) {
	entry, err := n.Store.Head(ctx, n.key(key))
	entry.Key = strings.TrimPrefix(entry.Key, n.ns)

	if err != nil {
		return entry, fmt.Errorf("head: %w", err)
	}

	return entry, nil
}

func (n namespaced) key(key string) string {
	if !storekit.ValidCloudKey(key) {
		return key
	}

	return n.ns + key
}

func (b realBackend) Put(key string, content []byte) error {
	err := b.admin.Set(context.Background(), b.ns+key, content, 0).Err()
	if err != nil {
		return fmt.Errorf("set: %w", err)
	}

	return nil
}

func (b realBackend) Overwrite(key string, content []byte) error { return b.Put(key, content) }

func (b realBackend) Delete(key string) error {
	err := b.admin.Del(context.Background(), b.ns+key).Err()
	if err != nil {
		return fmt.Errorf("del: %w", err)
	}

	return nil
}

func (realBackend) Fail(string, storetest.Fault) error { return storetest.ErrUnsupported }

func (realBackend) Hang(string) (*storetest.Hang, error) { return nil, storetest.ErrUnsupported }

func (realBackend) HangBody(string) (*storetest.Hang, error) { return nil, storetest.ErrUnsupported }

func (realBackend) PutVersion(string, []byte) (string, error) { return "", storetest.ErrUnsupported }

func realWaivers() storetest.Waivers {
	return waivers().With(storetest.CapDeny, reasonOneServer).With(storetest.CapTransient, reasonOneServer).
		With(storetest.CapHang, reasonOneServer).With(storetest.CapHangBody, reasonOneServer)
}

func newNamespaced(t *testing.T, address string) (namespaced, realBackend) {
	t.Helper()

	ns := "case" + rand.Text() + ":"
	store := storeOn(t, address, nil, nil)

	return namespaced{Store: store, ns: ns}, realBackend{admin: adminOn(t, address), ns: ns}
}

// The conformance suite of the object store, and the one of the listing, against the real servers.
func TestDocker_RedisStore_Conformance(t *testing.T) {
	t.Parallel()

	eachServer(t, func(t *testing.T, address string) {
		t.Helper()

		report := storetest.Run(t, "real", realWaivers(), func(t *testing.T) storetest.Fixture {
			t.Helper()

			store, backend := newNamespaced(t, address)

			return storetest.Fixture{Store: store, Backend: backend, Unsupported: realWaivers()}
		})

		assert.ElementsMatch(t, storetest.ExpectedRan(report.Unsupported), report.Ran)

		storetest.RunLister(t, "real", func(t *testing.T) storetest.ListerFixture {
			t.Helper()

			store, backend := newNamespaced(t, address)

			return storetest.ListerFixture{Store: store, Lister: store, Backend: backend, NoModified: reasonNoTime}
		})
	})
}

// A layout of GO Feature Flag, loaded the way the page shows (SET of one JSON flag for each key), read as one flag
// file; a changed key changes the document; the glob characters of the prefix are taken as they are.
func TestDocker_RedisStore_FlagFile(t *testing.T) {
	t.Parallel()

	eachServer(t, func(t *testing.T, address string) {
		t.Helper()

		admin := adminOn(t, address)

		flags := map[string]string{"alpha": flagOne, "beta": flagTwo}
		for name, value := range flags {
			require.NoError(t, admin.Set(t.Context(), prefixGOFF+name, value, 0).Err())
		}

		require.NoError(t, admin.Set(t.Context(), "goffxalpha", "{}", 0).Err(), "a key that is no flag of the prefix")
		require.NoError(t, admin.Set(t.Context(), "w*:a", flagOne, 0).Err())
		require.NoError(t, admin.Set(t.Context(), "wxx:b", flagTwo, 0).Err(), "what the pattern w*: would also match")

		store := storeOn(t, address, nil, func(cfg *redisstore.Config) {
			cfg.FlagFiles = []redisstore.FlagFile{{Key: goffKey, Prefix: prefixGOFF}, {Key: "star.json", Prefix: "w*:"}}
		})

		obj, err := read(t.Context(), store, goffKey, "")
		require.NoError(t, err)

		// what the retriever of GO Feature Flag builds from the same keys
		want := map[string]any{}

		for name, value := range flags {
			var decoded any

			require.NoError(t, json.Unmarshal([]byte(value), &decoded, jsonkit.Lenient()))

			want[name] = decoded
		}

		wantJSON, err := json.Marshal(want, jsonkit.Wire())
		require.NoError(t, err)
		assert.JSONEq(t, string(wantJSON), string(obj.Bytes))

		star, err := read(t.Context(), store, "star.json", "")
		require.NoError(t, err)
		assert.JSONEq(t, `{"a":`+flagOne+`}`, string(star.Bytes), "the prefix is literal")

		require.NoError(t, admin.Set(t.Context(), "goff:beta", flagOne, 0).Err())

		changed, err := read(t.Context(), store, goffKey, obj.ETag)
		require.NoError(t, err)
		assert.NotEqual(t, obj.ETag, changed.ETag)
		assert.JSONEq(t, `{"alpha":`+flagOne+`,"beta":`+flagOne+`}`, string(changed.Bytes))

		_, err = read(t.Context(), store, goffKey, changed.ETag)
		require.ErrorIs(t, err, objectstore.ErrNotModified)

		// every flag deleted is the empty flag file, and a value over the limit is refused by its length
		require.NoError(t, admin.Del(t.Context(), "goff:alpha", "goff:beta", "goff:gamma").Err())

		emptied, err := read(t.Context(), store, goffKey, changed.ETag)
		require.NoError(t, err)
		assert.Equal(t, "{}", string(emptied.Bytes))

		require.NoError(t, admin.Set(t.Context(), "goff:big", `"`+strings.Repeat("x", 4096)+`"`, 0).Err())

		_, err = store.Get(t.Context(), objectstore.GetRequest{Key: goffKey, Limit: 1024})
		require.ErrorIs(t, err, objectstore.ErrTooLarge)
	})
}

// The read-only user of the page: GETRANGE, STRLEN, EXISTS and SCAN on the patterns of keys. A key outside the
// patterns, a command that the user does not have, a wrong password and a user that does not exist are refused as
// denied, with no text of the server.
func TestDocker_RedisStore_ACL(t *testing.T) {
	t.Parallel()

	eachServer(t, func(t *testing.T, address string) {
		t.Helper()

		admin := adminOn(t, address)

		for _, command := range [][]any{
			{
				aclCmd, aclSetUser, aclReader, "on", aclReaderPW, "~flagsets/*", "~flags/*", "~goff:*", aclNone,
				aclGetRange, aclStrlen, aclExists,
				aclScan,
			},
			{aclCmd, aclSetUser, "noscan", "on", aclReaderPW, "~flagsets/*", aclNone, aclGetRange, aclStrlen, aclExists},
			{aclCmd, aclSetUser, "nokeys", "on", aclReaderPW, aclNone, aclGetRange, aclStrlen, aclExists, aclScan},
		} {
			require.NoError(t, admin.Do(t.Context(), command...).Err())
		}

		require.NoError(t, admin.Set(t.Context(), "flagsets/a.yaml", "x: 1\n", 0).Err())
		require.NoError(t, admin.Set(t.Context(), prefixGOFF+"alpha", flagOne, 0).Err())
		require.NoError(t, admin.Set(t.Context(), "secret:other", "no", 0).Err())

		login := func(user, password string) *redisstore.Store {
			// the identity of the client (CLIENT SETINFO) is on, as the relay builds it
			return storeOn(t, address, func(o *redis.UniversalOptions) {
				o.Username, o.Password, o.DisableIdentity = user, password, false
			}, nil)
		}

		reader := login("reader", "readerpw")

		obj, err := read(t.Context(), reader, "flagsets/a.yaml", "")
		require.NoError(t, err)
		assert.Equal(t, "x: 1\n", string(obj.Bytes))

		page, err := reader.List(t.Context(), objectstore.ListRequest{Prefix: "flagsets/"})
		require.NoError(t, err)
		assert.Equal(t, []string{"flagsets/a.yaml"}, keysOf(page.Entries))

		// the flag file of the layout of GO Feature Flag is read with the same user
		goff := storeOn(t, address, func(o *redis.UniversalOptions) {
			o.Username, o.Password, o.DisableIdentity = aclReader, aclPassword(), false
		},
			func(cfg *redisstore.Config) {
				cfg.FlagFiles = []redisstore.FlagFile{{Key: goffKey, Prefix: prefixGOFF}}
			})

		file, err := read(t.Context(), goff, goffKey, "")
		require.NoError(t, err)
		assert.JSONEq(t, `{"alpha":`+flagOne+`}`, string(file.Bytes))

		readErr := func(store *redisstore.Store, key string) error {
			_, failure := read(t.Context(), store, key, "")

			return failure
		}
		listErr := func(store *redisstore.Store, prefix string) error {
			_, failure := store.List(t.Context(), objectstore.ListRequest{Prefix: prefix})
			if failure != nil {
				return fmt.Errorf("list: %w", failure)
			}

			return nil
		}

		denied := []struct {
			run  func() error
			name string
		}{
			{func() error { return readErr(reader, "secret:other") }, "a key outside the pattern"},
			{func() error { return listErr(reader, "") }, "a listing that reaches it"},
			{func() error { return listErr(login("noscan", "readerpw"), "flagsets/") }, "no SCAN"},
			{func() error { return readErr(login("nokeys", "readerpw"), "flagsets/a.yaml") }, "no key pattern"},
			{func() error { return readErr(login("reader", "wrong"), "flagsets/a.yaml") }, "a wrong password"},
			{func() error { return readErr(login("ghost", "x"), "flagsets/a.yaml") }, "a user that is not there"},
		}

		for _, tt := range denied {
			denial := tt.run()

			fetch, ok := errorAs(denial)
			require.True(t, ok, tt.name)
			assert.Equal(t, objectstore.ReasonDenied, fetch.Reason, tt.name)
			require.ErrorIs(t, denial, redisstore.ErrAuth, tt.name)
			assert.NotContains(t, denial.Error(), "readerpw", tt.name)
			assert.NotContains(t, denial.Error(), "NOPERM", tt.name)
			assert.NotContains(t, denial.Error(), "WRONGPASS", tt.name)
		}
	})
}

// A password that changes: a store that was logged in keeps reading, a new connection with the old password is refused
// (WRONGPASS), one with no password at all too (NOAUTH), and the new password is accepted. Both refusals are denied.
func TestDocker_RedisStore_PasswordRotation(t *testing.T) {
	t.Parallel()

	eachServer(t, func(t *testing.T, address string) {
		t.Helper()

		admin := adminOn(t, address)
		require.NoError(t, admin.Set(t.Context(), "a.yaml", "x: 1\n", 0).Err())

		withPassword := func(password string) *redisstore.Store {
			return storeOn(t, address, func(o *redis.UniversalOptions) { o.Password = password }, nil)
		}

		open := withPassword("")
		_, err := read(t.Context(), open, "a.yaml", "")
		require.NoError(t, err)

		// a store whose connections are never reused logs in again for every read, with the password it was given
		redialing := storeOn(t, address, func(o *redis.UniversalOptions) { o.ConnMaxIdleTime = time.Nanosecond }, nil)
		_, err = read(t.Context(), redialing, "a.yaml", "")
		require.NoError(t, err)

		require.NoError(
			t,
			admin.Do(t.Context(), "CONFIG", "SET", "requirepass", testsecret.Decode("cm90YXRlZA==")).Err(),
		)

		_, err = read(t.Context(), open, "a.yaml", "")
		require.NoError(t, err, "the connection that is logged in keeps its login")

		for name, password := range map[string]string{"NOAUTH": "", "WRONGPASS": "old"} {
			_, err = read(t.Context(), withPassword(password), "a.yaml", "")

			fetch, ok := errorAs(err)
			require.True(t, ok, name)
			assert.Equal(t, objectstore.ReasonDenied, fetch.Reason, name)
			require.ErrorIs(t, err, redisstore.ErrAuth, name)
		}

		obj, err := read(t.Context(), withPassword("rotated"), "a.yaml", "")
		require.NoError(t, err)
		assert.Equal(t, "x: 1\n", string(obj.Bytes))

		_, err = read(t.Context(), redialing, "a.yaml", "")
		require.ErrorIs(t, err, redisstore.ErrAuth, "the next login of the store is with the old password")
	})
}

// The sorted set of a flag file on a real Redis and a real Valkey, written with the writer rule of the keysync package
// (a script with the server clock): a full read, a delta, a change and a delete found by the count; the user has only
// the commands of the guide.
func TestDocker_RedisStore_Incremental(t *testing.T) {
	t.Parallel()

	eachServer(t, func(t *testing.T, address string) {
		t.Helper()

		admin := adminOn(t, address)
		writer := redis.NewScript(`local t = redis.call("TIME")
if ARGV[1] == "" then redis.call("ZREM", KEYS[2], ARGV[2]); redis.call("DEL", KEYS[1]) else
redis.call("ZADD", KEYS[2], t[1] * 1000 + math.floor(t[2] / 1000), ARGV[2]); redis.call("SET", KEYS[1], ARGV[1]) end
return 1`)

		write := func(name, value string) {
			t.Helper()

			key := prefixGOFF + name
			require.NoError(t, writer.Run(t.Context(), admin, []string{key, prefixGOFF + ":updated"}, value, key).Err())
		}

		require.NoError(t, admin.Do(t.Context(), aclCmd, aclSetUser, aclReader, "on", aclReaderPW, "~goff:*", aclNone,
			aclGetRange, aclStrlen, aclExists, aclScan, "+multi", "+exec", "+zcard", "+zrangebyscore", "+time").Err())

		write("alpha", flagOne)
		write("beta", flagTwo)

		store := storeOn(t, address, func(o *redis.UniversalOptions) { o.Username, o.Password = aclReader, "readerpw" },
			goffFile(prefixGOFF))

		first, err := read(t.Context(), store, goffKey, "")
		require.NoError(t, err)
		assert.JSONEq(t, `{"alpha":`+flagOne+`,"beta":`+flagTwo+`}`, string(first.Bytes))

		_, err = read(t.Context(), store, goffKey, first.ETag)
		require.ErrorIs(t, err, objectstore.ErrNotModified)

		write("beta", flagOne)

		changed, err := read(t.Context(), store, goffKey, first.ETag)
		require.NoError(t, err)
		assert.JSONEq(t, `{"alpha":`+flagOne+`,"beta":`+flagOne+`}`, string(changed.Bytes))

		write("alpha", "")

		gone, err := read(t.Context(), store, goffKey, changed.ETag)
		require.NoError(t, err)
		assert.JSONEq(t, `{"beta":`+flagOne+`}`, string(gone.Bytes), "a delete is found by the count")

		stats := store.Stats()
		require.Len(t, stats, 1)
		assert.Positive(t, stats[0].Stats.DeltaPasses)
		assert.Equal(t, 1, stats[0].Stats.CountMismatches)
		assert.True(t, stats[0].Stats.StoreNowSupplied)
	})
}

func aclPassword() string {
	return testsecret.Decode("cmVhZGVycHc=")
}
