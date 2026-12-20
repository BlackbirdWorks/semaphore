//go:build docker

package storebuild_test

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/valkeydial"
	"github.com/blackbirdworks/semaphore/internal/relay/storebuild"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// One valkey connection of the bootstrap file serves the flags and the segments of a real Valkey: the flag store reads
// a flag set file, and the segment store of the same connection answers a lookup, both dialled from the settings of the
// connection.
const segBeta = "beta"

func TestValkey_FlagsAndSegmentsOnOneConnection(t *testing.T) {
	t.Parallel()

	server := segmenttest.StartServer(t, segmenttest.ValkeyImage)

	admin, err := valkey.NewClient(server.ValkeyOption())
	require.NoError(t, err)

	t.Cleanup(admin.Close)

	require.NoError(t, admin.Do(t.Context(), admin.B().Set().Key("sets/a.yaml").Value("name: a\n").Build()).Error())
	sadd := admin.B().Sadd().Key("semaphore:segment:{" + segBeta + "}").Member("alice").Build()
	require.NoError(t, admin.Do(t.Context(), sadd).Error())

	doc := "version: 2\nconnections:\n  v:\n    type: valkey\n    addresses: [\"" + server.Addrs[0] + "\"]\n" +
		"    forceSingleClient: true\n    pipelining: auto\n"

	cfg, err := bootstrap.Parse([]byte(doc), nil, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	})
	require.NoError(t, err)

	conn := cfg.Connections["v"]

	store, err := storebuild.Valkey(conn.Valkey, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}, tracing.Providers{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: redisSetKey, Limit: 1 << 20})
	require.NoError(t, err)
	assert.Equal(t, "name: a\n", string(obj.Bytes))

	handle, err := valkeydial.New().Plan(&conn, &segmentstore.Env{}).Dial(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, handle.Close()) })

	binding, err := handle.Bind([]segmentruntime.BoundDefinition{
		{Name: segBeta, Layout: segment.LayoutSet},
	})
	require.NoError(t, err)

	lookups := []segment.Lookup{{Segment: segBeta, ID: "alice"}, {Segment: segBeta, ID: "bob"}}
	require.NoError(t, binding.Provider.Contains(t.Context(), lookups))
	assert.Equal(t, segment.Member, lookups[0].State)
	assert.Equal(t, segment.NotMember, lookups[1].State)
}

// Two valkey connections with different client sections serve a flag source and a segment store of one real Valkey at
// the same time, and each keeps its own settings: the server sees the client names, and the database of the second.
func TestValkey_ClientSectionsPerConnection(t *testing.T) {
	t.Parallel()

	server := segmenttest.StartServer(t, segmenttest.ValkeyImage)

	admin, err := valkey.NewClient(server.ValkeyOption())
	require.NoError(t, err)

	t.Cleanup(admin.Close)

	inDB1 := server.ValkeyOption()
	inDB1.SelectDB = 1

	second, err := valkey.NewClient(inDB1)
	require.NoError(t, err)

	t.Cleanup(second.Close)

	require.NoError(t, admin.Do(t.Context(), admin.B().Set().Key("sets/a.yaml").Value("name: a\n").Build()).Error())
	sadd := second.B().Sadd().Key("semaphore:segment:{" + segBeta + "}").Member("alice").Build()
	require.NoError(t, second.Do(t.Context(), sadd).Error())

	doc := "version: 2\nconnections:\n" +
		"  flags: {type: valkey, addresses: [\"" + server.Addrs[0] + "\"], forceSingleClient: true, " +
		"client: {clientName: sem-flags}}\n" +
		"  segs: {type: valkey, addresses: [\"" + server.Addrs[0] + "\"], forceSingleClient: true, " +
		"db: 1, client: {clientName: sem-segs}}\n"

	cfg, err := bootstrap.Parse([]byte(doc), nil, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	})
	require.NoError(t, err)

	flags, segs := cfg.Connections["flags"], cfg.Connections["segs"]

	store, err := storebuild.Valkey(flags.Valkey, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}, tracing.Providers{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: redisSetKey, Limit: 1 << 20})
	require.NoError(t, err)
	assert.Equal(t, "name: a\n", string(obj.Bytes), "the flag source reads database 0")

	handle, err := valkeydial.New().Plan(&segs, &segmentstore.Env{}).Dial(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, handle.Close()) })

	binding, err := handle.Bind([]segmentruntime.BoundDefinition{
		{Name: segBeta, Layout: segment.LayoutSet},
	})
	require.NoError(t, err)

	lookups := []segment.Lookup{{Segment: segBeta, ID: "alice"}}
	require.NoError(t, binding.Provider.Contains(t.Context(), lookups))
	assert.Equal(t, segment.Member, lookups[0].State, "the segment store reads database 1")

	list, err := admin.Do(t.Context(), admin.B().Arbitrary("CLIENT", "LIST").Build()).ToString()
	require.NoError(t, err)

	var flagsLine, segsLine string

	for line := range strings.SplitSeq(list, "\n") {
		switch {
		case strings.Contains(line, "name=sem-flags "):
			flagsLine = line
		case strings.Contains(line, "name=sem-segs "):
			segsLine = line
		}
	}

	assert.Contains(t, flagsLine, " db=0 ")
	assert.Contains(t, segsLine, " db=1 ")
}
