package redisstore_test

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/redisstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

// dataCommands are the commands of the store as the server saw them: only the handshake of the client is left out, so
// a command that the store should not send shows.
func dataCommands(stub *dialtest.Stub) [][]string {
	var out [][]string

	for _, args := range stub.Commands() {
		switch strings.ToUpper(args[0]) {
		case "HELLO", "CLIENT", "SELECT", "AUTH", "PING", "COMMAND", "CLUSTER":
		default:
			out = append(out, args)
		}
	}

	return out
}

func TestNew(t *testing.T) {
	t.Parallel()

	client := clientOn("127.0.0.1:1", nil)

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = client.Close() })

	tests := []struct {
		name string
		cfg  redisstore.Config
		want bool
	}{
		{name: "a client", cfg: redisstore.Config{Client: client}, want: true},
		{name: "no client", cfg: redisstore.Config{}},
		{name: "a negative timeout", cfg: redisstore.Config{Client: client, RequestTimeout: -1}},
		{name: "a timeout beyond the bound", cfg: redisstore.Config{Client: client, RequestTimeout: 1 << 62}},
		{
			name: "a flag file", want: true,
			cfg: redisstore.Config{Client: client, FlagFiles: []redisstore.FlagFile{{Key: "g/a.JSON", Prefix: "x:"}}},
		},
		{
			name: "a flag file that is not json",
			cfg:  redisstore.Config{Client: client, FlagFiles: []redisstore.FlagFile{{Key: "g.yaml"}}},
		},
		{
			name: "a flag file that is not a clean key",
			cfg:  redisstore.Config{Client: client, FlagFiles: []redisstore.FlagFile{{Key: "../g.json"}}},
		},
		{
			name: "two flag files with one key",
			cfg: redisstore.Config{
				Client: client, FlagFiles: []redisstore.FlagFile{{Key: keyGJSON}, {Key: keyGJSON, Prefix: "x"}},
			},
		},
		{
			name: "a flag file prefix with a control character",
			cfg: redisstore.Config{
				Client: client, FlagFiles: []redisstore.FlagFile{{Key: keyGJSON, Prefix: "a\x00"}},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, err := redisstore.New(&tt.cfg)

			if tt.want {
				require.NoError(t, err)
				assert.NotNil(t, store)

				return
			}

			require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
		})
	}
}

func TestRedisStore_Get(t *testing.T) {
	t.Parallel()

	binary := string([]byte{0, 1, 2, '\n', '\r', 255, 254})
	known := objectstore.GetRequest{Key: "flagsets/a.yaml", Limit: limit}

	tests := []struct {
		wantErr   error
		name      string
		wantBytes string
		req       objectstore.GetRequest
	}{
		{name: "a key", req: known, wantBytes: "flags: yes\n"},
		{name: "a value of any bytes", req: objectstore.GetRequest{Key: "bin.json", Limit: limit}, wantBytes: binary},
		{name: "an empty value", req: objectstore.GetRequest{Key: "empty.json", Limit: limit}},
		{
			name:    "a missing key",
			req:     objectstore.GetRequest{Key: "none.yaml", Limit: limit},
			wantErr: objectstore.ErrNotFound,
		},
		{
			name: "a key that holds a set", req: objectstore.GetRequest{Key: "set.yaml", Limit: limit},
			wantErr: objectstore.ErrNotFound,
		},
		{
			name:    "a version",
			req:     objectstore.GetRequest{Key: known.Key, VersionID: "v1", Limit: limit},
			wantErr: objectstore.ErrNotFound,
		},
		{
			name:    "a value over the limit",
			req:     objectstore.GetRequest{Key: known.Key, Limit: 3},
			wantErr: objectstore.ErrTooLarge,
		},
		{
			name:    "the current ETag",
			req:     objectstore.GetRequest{Key: known.Key, ETag: hashHex("flags: yes\n"), Limit: limit},
			wantErr: objectstore.ErrNotModified,
		},
		{
			// the length is asked before the value: a value over the limit is never read, so its ETag is not known
			name: "the current ETag and a limit below the value", wantErr: objectstore.ErrTooLarge,
			req: objectstore.GetRequest{Key: known.Key, ETag: hashHex("flags: yes\n"), Limit: 1},
		},
		{
			name:      "another ETag",
			req:       objectstore.GetRequest{Key: known.Key, ETag: "other", Limit: limit},
			wantBytes: "flags: yes\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stub := dialtest.StartStub(t, nil, nil)
			stub.Put("flagsets/a.yaml", "flags: yes\n")
			stub.Put("bin.json", binary)
			stub.Put("empty.json", "")
			stub.PutSet("set.yaml", "a")

			store := storeOn(t, stub.Address(), nil, nil)

			obj, err := store.Get(t.Context(), tt.req)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Zero(t, obj)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantBytes, string(obj.Bytes))
			assert.Equal(t, hashHex(tt.wantBytes), obj.ETag)
			assert.True(t, obj.Modified.IsZero(), "Redis keeps no time for a key")
		})
	}
}

// One Get is one GET of the key and nothing else, and a conditional Get that finds the same value sends the same one.
func TestRedisStore_Get_Wire(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put("a b/ü.yaml", "x: 1\n")

	store := storeOn(t, stub.Address(), nil, nil)

	first, err := read(t.Context(), store, "a b/ü.yaml", "")
	require.NoError(t, err)

	_, err = read(t.Context(), store, "a b/ü.yaml", first.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)

	// the length, then the value up to its length and its share of the room that is left: the limit for one key
	size := []string{"strlen", "a b/ü.yaml"}
	value := []string{"getrange", "a b/ü.yaml", "0", strconv.Itoa(limit)}
	assert.Equal(t, [][]string{size, value, size, value}, lower(dataCommands(stub)))
}

// An unclean key is refused before any command.
func TestRedisStore_Get_RefusesKeys(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	store := storeOn(t, stub.Address(), nil, nil)

	for _, key := range []string{"", "/a.yaml", "../a.yaml", "a/../b.yaml", "a\nb.yaml", strings.Repeat("k", 1025)} {
		_, err := read(t.Context(), store, key, "")

		fetch, ok := errorAs(err)
		require.True(t, ok, "key %q", key)
		assert.Equal(t, objectstore.ReasonDenied, fetch.Reason)
	}

	assert.Empty(t, dataCommands(stub), "nothing was sent")
}

func TestRedisStore_Format(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	store := storeOn(
		t,
		stub.Address(),
		func(o *redis.UniversalOptions) { o.Password = testsecret.Decode("UExBTlRFRC1QVw==") },
		nil,
	)

	for _, verb := range []string{"%v", "%+v", "%#v", "%s"} {
		text := fmt.Sprintf(verb, store)

		assert.Equal(t, "RedisStore{}", text)
	}
}

func TestRedisStore_Close(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	store, err := redisstore.New(&redisstore.Config{Client: clientOn(stub.Address(), nil)})
	require.NoError(t, err)

	store.CloseIdleConnections()
	require.NoError(t, store.Close(context.Background()))
	require.NoError(t, store.Close(context.Background()), "a second Close is no error")

	_, err = read(t.Context(), store, "a.yaml", "")

	fetch, ok := errorAs(err)
	require.True(t, ok)
	assert.Equal(t, objectstore.ReasonError, fetch.Reason)
}
