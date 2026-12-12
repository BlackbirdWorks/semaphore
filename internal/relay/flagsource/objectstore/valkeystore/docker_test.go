//go:build docker

package valkeystore_test

import (
	"context"
	"crypto/rand"
	"encoding/json/v2"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/valkeystore"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// The servers the rows run against: a real Valkey, and a real Redis, which a connection of type redis reads through
// go-redis with the same layout.
func serverImages() []struct{ name, image string } {
	return []struct{ name, image string }{
		{name: "valkey", image: "docker.io/valkey/valkey:8-alpine"},
		{name: "redis", image: "docker.io/redis:7-alpine"},
	}
}

// eachServer runs the rows on every server, each on a server of its own.
func eachServer(t *testing.T, run func(t *testing.T, server *segmenttest.Server)) {
	t.Helper()

	for _, server := range serverImages() {
		t.Run(server.name, func(t *testing.T) {
			t.Parallel()

			run(t, segmenttest.StartServer(t, server.image))
		})
	}
}

// adminOn is a client that writes what the rows read: no store, no limit.
func adminOn(tb testing.TB, server *segmenttest.Server) *admin {
	tb.Helper()

	opt := server.ValkeyOption()
	opt.DisableRetry = false

	client, err := valkey.NewClient(opt)
	require.NoError(tb, err)

	tb.Cleanup(client.Close)

	return &admin{Client: client}
}

// admin is the client of the rows that write.
type admin struct{ valkey.Client }

// set writes a string key.
func set(tb testing.TB, admin *admin, key, value string) {
	tb.Helper()

	require.NoError(tb, admin.Do(tb.Context(), admin.B().Set().Key(key).Value(value).Build()).Error())
}

// realStore is a store on a client of the server, with the settings of the client that the connection gives it.
func realStore(tb testing.TB, server *segmenttest.Server, cfg func(*valkeystore.Config)) *valkeystore.Store {
	tb.Helper()

	opt := server.ValkeyOption()
	opt.DisableRetry = false

	conf := &valkeystore.Config{Dial: func() (valkey.Client, error) { return valkey.NewClient(opt) }}
	if cfg != nil {
		cfg(conf)
	}

	store, err := valkeystore.New(conf)
	require.NoError(tb, err)

	tb.Cleanup(func() { require.NoError(tb, store.Close(context.Background())) })

	return store
}

// namespaced is a store whose keys all live under a prefix of its own, so that the cases of a suite, which run together
// on one server and each expect an empty server, do not see each other.
type namespaced struct {
	*valkeystore.Store

	ns string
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

// realBackend writes the keys of the namespace of a fixture.
type realBackend struct {
	admin *admin
	ns    string
}

func (b realBackend) Put(key string, content []byte) error {
	err := b.admin.Do(context.Background(), b.admin.B().Set().Key(b.ns+key).Value(string(content)).Build()).Error()
	if err != nil {
		return fmt.Errorf("set: %w", err)
	}

	return nil
}

func (b realBackend) Overwrite(key string, content []byte) error { return b.Put(key, content) }

func (b realBackend) Delete(key string) error {
	err := b.admin.Do(context.Background(), b.admin.B().Del().Key(b.ns+key).Build()).Error()
	if err != nil {
		return fmt.Errorf("del: %w", err)
	}

	return nil
}

func (realBackend) Fail(string, storetest.Fault) error { return storetest.ErrUnsupported }

func (realBackend) Hang(string) (*storetest.Hang, error) { return nil, storetest.ErrUnsupported }

func (realBackend) HangBody(string) (*storetest.Hang, error) { return nil, storetest.ErrUnsupported }

func (realBackend) PutVersion(string, []byte) (string, error) { return "", storetest.ErrUnsupported }

const reasonOneServer = "a real server cannot be made to fail, hold or throttle the read of one key: the stub rows do"

func realWaivers() storetest.Waivers {
	return waivers().With(storetest.CapDeny, reasonOneServer).With(storetest.CapTransient, reasonOneServer).
		With(storetest.CapHang, reasonOneServer).With(storetest.CapHangBody, reasonOneServer)
}

func newNamespaced(t *testing.T, server *segmenttest.Server) (namespaced, realBackend) {
	t.Helper()

	ns := "case" + rand.Text() + ":"

	return namespaced{Store: realStore(t, server, nil), ns: ns}, realBackend{admin: adminOn(t, server), ns: ns}
}

// The conformance suite of the object store, and the one of the listing, against the real servers.
func TestDocker_ValkeyStore_Conformance(t *testing.T) {
	t.Parallel()

	eachServer(t, func(t *testing.T, server *segmenttest.Server) {
		t.Helper()

		report := storetest.Run(t, "real", realWaivers(), func(t *testing.T) storetest.Fixture {
			t.Helper()

			store, backend := newNamespaced(t, server)

			return storetest.Fixture{Store: store, Backend: backend, Unsupported: realWaivers()}
		})

		assert.ElementsMatch(t, storetest.ExpectedRan(report.Unsupported), report.Ran)

		storetest.RunLister(t, "real", func(t *testing.T) storetest.ListerFixture {
			t.Helper()

			store, backend := newNamespaced(t, server)

			return storetest.ListerFixture{Store: store, Lister: store, Backend: backend, NoModified: reasonNoTime}
		})
	})
}

// A layout of GO Feature Flag, loaded the way the page shows (SET of one JSON flag for each key), read as one flag
// file; a changed key changes the document; the glob characters of the prefix are taken as they are.
func TestDocker_ValkeyStore_FlagFile(t *testing.T) {
	t.Parallel()

	eachServer(t, func(t *testing.T, server *segmenttest.Server) {
		t.Helper()

		admin := adminOn(t, server)

		flags := map[string]string{"alpha": flagOne, "beta": flagTwo}
		for name, value := range flags {
			set(t, admin, prefixGOFF+name, value)
		}

		set(t, admin, "goffxalpha", "{}") // a key that is no flag of the prefix
		set(t, admin, "w*:a", flagOne)
		set(t, admin, "wxx:b", flagTwo) // what the pattern w*: would also match

		store := realStore(t, server, func(cfg *valkeystore.Config) {
			cfg.FlagFiles = []valkeystore.FlagFile{
				{Key: goffKey, Prefix: prefixGOFF},
				{Key: "star.json", Prefix: "w*:"},
			}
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

		set(t, admin, "goff:beta", flagOne)

		changed, err := read(t.Context(), store, goffKey, obj.ETag)
		require.NoError(t, err)
		assert.NotEqual(t, obj.ETag, changed.ETag)
		assert.JSONEq(t, `{"alpha":`+flagOne+`,"beta":`+flagOne+`}`, string(changed.Bytes))

		_, err = read(t.Context(), store, goffKey, changed.ETag)
		require.ErrorIs(t, err, objectstore.ErrNotModified)

		// a value over the limit is refused by its length
		set(t, admin, "goff:big", `"`+strings.Repeat("x", 4096)+`"`)

		_, err = store.Get(t.Context(), objectstore.GetRequest{Key: goffKey, Limit: 1024})
		require.ErrorIs(t, err, objectstore.ErrTooLarge)
	})
}

// A read-only user: GETRANGE, STRLEN, EXISTS and SCAN on the patterns of keys. A key outside the patterns, a wrong
// password and a user that does not exist are refused as denied, with no text of the server.
func TestDocker_ValkeyStore_ACL(t *testing.T) {
	t.Parallel()

	eachServer(t, func(t *testing.T, server *segmenttest.Server) {
		t.Helper()

		admin := adminOn(t, server)

		acl := admin.B().Arbitrary("ACL", "SETUSER", "reader").Args(
			"on", ">readerpw", "~flagsets/*", "-@all", "+getrange", "+strlen", "+exists", "+scan",
		).Build()
		require.NoError(t, admin.Do(t.Context(), acl).Error())

		set(t, admin, "flagsets/a.yaml", "x: 1\n")
		set(t, admin, "secret:other", "no")

		login := func(user, password string) *valkeystore.Store {
			opt := server.ValkeyOption()
			opt.Username, opt.Password = user, password

			return loginStore(t, &opt)
		}

		reader := login("reader", "readerpw")

		obj, err := read(t.Context(), reader, "flagsets/a.yaml", "")
		require.NoError(t, err)
		assert.Equal(t, "x: 1\n", string(obj.Bytes))

		for name, store := range map[string]*valkeystore.Store{
			"a key outside the patterns": reader,
			"a wrong password":           login("reader", "wrong"),
			"a user that does not exist": login("nobody", "readerpw"),
		} {
			key := "flagsets/a.yaml"
			if name == "a key outside the patterns" {
				key = "secret:other"
			}

			_, readErr := read(t.Context(), store, key, "")
			fetch, ok := errorAs(readErr)
			require.True(t, ok, name)
			assert.Equal(t, objectstore.ReasonDenied, fetch.Reason, name)
			assert.NotContains(t, readErr.Error(), "readerpw", name)
		}
	})
}

// A real Valkey cluster: every primary is scanned and the reads go to the node of each key.
func TestDocker_ValkeyStore_Cluster(t *testing.T) {
	t.Parallel()

	server := segmenttest.StartCluster(t)
	admin := adminOn(t, server)

	want := make([]string, 0, 30)

	for i := range 30 {
		key := prefixSets + pad(i) + ".yaml"

		want = append(want, key)

		set(t, admin, key, fmt.Sprintf("n: %d\n", i))
		set(t, admin, fmt.Sprintf("goff:f%02d", i), fmt.Sprintf(`{"variations":{"v":%d}}`, i))
	}

	store := realStore(t, server, func(cfg *valkeystore.Config) {
		cfg.FlagFiles = []valkeystore.FlagFile{{Key: goffKey, Prefix: prefixGOFF}}
	})

	page, err := store.List(t.Context(), objectstore.ListRequest{Prefix: prefixSets})
	require.NoError(t, err)
	assert.Equal(t, want, keysOf(page.Entries), "the keys of every primary")

	flags, err := read(t.Context(), store, goffKey, "")
	require.NoError(t, err)
	assert.Contains(t, string(flags.Bytes), `"f29":{"variations":{"v":29}}`)
	assert.Contains(t, string(flags.Bytes), `"f00":{"variations":{"v":0}}`)
}

// loginStore is a store on a client with the option of a user.
func loginStore(t *testing.T, opt *valkey.ClientOption) *valkeystore.Store {
	t.Helper()

	store, err := valkeystore.New(
		&valkeystore.Config{Dial: func() (valkey.Client, error) { return valkey.NewClient(*opt) }},
	)
	require.NoError(t, err)

	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

	return store
}

// The sorted set of a flag file on a real server, written with the writer rule of the keysync package (a script
// with the server clock): a full read, a delta, a change and a delete found by the count; the user has only the
// commands of the guide.
func TestDocker_ValkeyStore_Incremental(t *testing.T) {
	t.Parallel()

	eachServer(t, func(t *testing.T, server *segmenttest.Server) {
		t.Helper()

		admin := adminOn(t, server)
		writer := `local t = redis.call("TIME")
if ARGV[1] == "" then redis.call("DEL", KEYS[1]); redis.call("ZREM", KEYS[2], ARGV[2]) else
redis.call("SET", KEYS[1], ARGV[1]); redis.call("ZADD", KEYS[2], t[1] * 1000 + math.floor(t[2] / 1000), ARGV[2]) end
return 1`

		write := func(name, value string) {
			t.Helper()

			key := prefixGOFF + name
			cmd := admin.B().Eval().Script(writer).Numkeys(2).Key(key, prefixGOFF+":updated").Arg(value, key).Build()
			require.NoError(t, admin.Do(t.Context(), cmd).Error())
		}

		acl := admin.B().Arbitrary("ACL", "SETUSER", "reader").Args(
			"on", ">readerpw", "~goff:*", "-@all", "+getrange", "+strlen", "+exists", "+scan", "+multi", "+exec",
			"+zcard", "+zrangebyscore", "+time",
		).Build()
		require.NoError(t, admin.Do(t.Context(), acl).Error())

		write("alpha", flagOne)
		write("beta", flagTwo)

		opt := server.ValkeyOption()
		opt.Username, opt.Password = testsecret.Decode("cmVhZGVy"), testsecret.Decode("cmVhZGVy")+"pw"

		store, err := valkeystore.New(&valkeystore.Config{
			Dial:      func() (valkey.Client, error) { return valkey.NewClient(opt) },
			FlagFiles: []valkeystore.FlagFile{{Key: goffKey, Prefix: prefixGOFF}},
		})
		require.NoError(t, err)

		t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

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
