package segmentruntime_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

const keyA = "key-a"

const audienceSegmentName = "audience"

const memberAlice = "alice"

const memberBob = "bob"

const segTwo = "second"

const segHeader = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n"

const segObject = "people"

const setsName = "sets"

type objs map[string]flagruntime.Object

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

func content(gen uint64, in objs) *flagruntime.Content {
	return &flagruntime.Content{Generation: gen, Objects: in}
}

func newService(tb testing.TB) *flagdef.Service {
	tb.Helper()

	svc := flagdef.NewService()
	tb.Cleanup(svc.Close)

	return svc
}

func segObj(body string) flagruntime.Object { return obj(flagruntime.KindSegments, []byte(body)) }

// viewsOf is what the relay hands to the loop: the dynamic segment views of the runtime that the holder serves now.
func viewsOf(holder *flagruntime.Holder) func() []*segmentruntime.View {
	return func() []*segmentruntime.View { return holder.Load().SegmentViews() }
}

// patient gives env a call deadline of a minute, where the test names none. The default (two seconds) and the lookup
// bound of a binding are real time: a loaded machine misses them, and the lookup of a store that would have answered
// comes back unknown. A test of a deadline sets its own, in a bubble.
func patient(env *segmentruntime.Env) *segmentruntime.Env {
	if env.Resolver == nil {
		env.Resolver = &bootstrap.SegmentResolver{}
	}

	if env.Resolver.CallTimeout == nil {
		env.Resolver.CallTimeout = durationOf(time.Minute)
	}

	return env
}
