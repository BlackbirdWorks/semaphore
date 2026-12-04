//go:build docker

package storebuild_test

import (
	"context"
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

	cfg, err := bootstrap.Parse([]byte(doc), nil, bootstrap.LoadOptions{})
	require.NoError(t, err)

	conn := cfg.Connections["v"]

	store, err := storebuild.Valkey(conn.Valkey, bootstrap.LoadOptions{}, tracing.Providers{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: redisSetKey, Limit: 1 << 20})
	require.NoError(t, err)
	assert.Equal(t, "name: a\n", string(obj.Bytes))

	handle, err := valkeydial.New().Plan(&conn, segmentstore.Env{}).Dial(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, handle.Close()) })

	binding, err := handle.Bind(segment.MissingNotMember, []segmentruntime.BoundDefinition{
		{Name: segBeta, Layout: segment.LayoutSet},
	})
	require.NoError(t, err)

	lookups := []segment.Lookup{{Segment: segBeta, ID: "alice"}, {Segment: segBeta, ID: "bob"}}
	require.NoError(t, binding.Provider.Contains(t.Context(), lookups))
	assert.Equal(t, segment.Member, lookups[0].State)
	assert.Equal(t, segment.NotMember, lookups[1].State)
}
