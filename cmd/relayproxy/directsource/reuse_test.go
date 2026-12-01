package directsource_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/directsource"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// manyFlags is a flag file of count flags; the flag named changed gets the value 2.
func manyFlags(count int, changed string) string {
	var text strings.Builder

	for i := range count {
		name := fmt.Sprintf("flag%03d", i)

		value := 1
		if name == changed {
			value = 2
		}

		fmt.Fprintf(&text, "%s:\n  variations: {v: %d, w: 0}\n  defaultRule: {variation: v}\n", name, value)
	}

	return text.String()
}

// contentOf reads the objects of a manifest as the relay does (the flag sets from the source, the flag files through
// the wrapped store) and returns them as the content of one generation.
func contentOf(
	t *testing.T, src *directsource.Source, store manifestreader.ObjectStore, manifest *controlplane.Manifest,
) *flagruntime.Content {
	t.Helper()

	cached := src.Wrap(connSrc, store)
	objects := map[string]flagruntime.Object{}

	for i := range manifest.Objects {
		entry := &manifest.Objects[i]
		req := manifestreader.GetRequest{Key: entry.Key, Limit: controlplane.DefaultMaxManifestBytes}

		var (
			got manifestreader.Object
			err error
		)

		if entry.Connection == directsource.VirtualConnection {
			got, err = src.Get(context.Background(), req)
		} else {
			got, err = cached.Get(context.Background(), req)
		}

		require.NoError(t, err)

		objects[entry.Name] = flagruntime.Object{
			Kind: entry.Kind, Format: entry.Format, Checksum: entry.Checksum.Value, Bytes: got.Bytes,
			Origin: manifestreader.OriginOf(entry),
		}
	}

	return &flagruntime.Content{Generation: manifest.Generation, Objects: objects}
}

// TestSource_Get_FlagsReused reads two rounds of the direct way through the builder of the runtime: a round in which
// one flag of a flag file changed reuses the other flags of the file, as the published way does.
func TestSource_Get_FlagsReused(t *testing.T) {
	t.Parallel()

	const count = 200

	store := newMemStore(map[string]string{
		setOneKey: setA,
		fileA:     manyFlags(count, ""),
	})
	src := newSource(t, map[string]*memStore{connSrc: store},
		directsource.SourceSpec{Connection: connSrc, Prefix: setsPrefix})

	svc := flagdef.NewService()
	t.Cleanup(svc.Close)

	builder := flagruntime.NewBuilder(svc, flagruntime.BuilderOptions{})

	obj, err := round(src, "")
	require.NoError(t, err)

	first, err := builder.Build(context.Background(), contentOf(t, src, store, decode(t, obj)))
	require.NoError(t, err)
	builder.Commit(first)
	assert.Zero(t, first.Stats.FlagsReused, "a first build reuses nothing")

	store.put(fileA, manyFlags(count, "flag007"))

	obj, err = round(src, "")
	require.NoError(t, err)

	second, err := builder.Build(context.Background(), contentOf(t, src, store, decode(t, obj)))
	require.NoError(t, err)

	assert.Equal(t, count-1, second.Stats.FlagsReused, "the flags of the file that did not change")
}
