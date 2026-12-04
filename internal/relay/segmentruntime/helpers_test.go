package segmentruntime_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// buildAndCommit builds a content and commits it, as the engine does after the store.
func buildAndCommit(
	t *testing.T, b *flagruntime.Builder, c *flagruntime.Content,
) *flagruntime.Built {
	t.Helper()

	built, err := b.Build(context.Background(), c)
	require.NoError(t, err)

	b.Commit(built)

	return built
}

func revision(c *flagruntime.Content, n uint64) *flagruntime.Content {
	c.Revision = n

	return c
}

func obj(kind string, data []byte) flagruntime.Object {
	return flagruntime.Object{
		Kind: kind, Format: flagspec.FormatYAML, Checksum: flagspec.ChecksumOf(data).Value, Bytes: data,
	}
}

func setsObj(tb testing.TB, sets ...flagspec.FlagSet) flagruntime.Object {
	tb.Helper()

	data, err := flagspec.MarshalFlagSet(&flagspec.FlagSetFile{FlagSets: sets})
	require.NoError(tb, err)

	return obj(flagruntime.KindFlagSets, data)
}

func src(names ...string) []string { return names }

const keyA = "key-a"

func content(gen uint64, in objs) *flagruntime.Content {
	return &flagruntime.Content{Generation: gen, Objects: in}
}

type objs map[string]flagruntime.Object

func newService(tb testing.TB) *flagdef.Service {
	tb.Helper()

	svc := flagdef.NewService()
	tb.Cleanup(svc.Close)

	return svc
}

const audienceSegmentName = "audience"

const memberAlice = "alice"

const memberBob = "bob"

const segTwo = "second"

const segHeader = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n"

const segObject = "people"

func segObj(body string) flagruntime.Object { return obj(flagruntime.KindSegments, []byte(body)) }

const setsName = "sets"

// viewsOf is what the relay hands to the loop: the dynamic segment views of the runtime that the holder serves now.
func viewsOf(holder *flagruntime.Holder) func() []*segmentruntime.View {
	return func() []*segmentruntime.View { return holder.Load().SegmentViews() }
}
