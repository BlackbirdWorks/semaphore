package redshiftexporter_test

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

// randomText is text of a seeded class: empty, plain, or full of the characters that SQL and JSON treat specially.
func randomText(rng *rand.Rand) string {
	switch rng.IntN(4) {
	case 0:
		return ""
	case 1:
		return fmt.Sprintf("user-%d", rng.IntN(1000))
	case 2:
		return "x'); DROP TABLE t; -- \"quoted\" \\ back\n\t\x00 üßΩ😀 :p1 JSON_PARSE(:p2)"
	default:
		return strings.Repeat("ab'\"", rng.IntN(40))
	}
}

// digestOf is a hash of the statements and the parameters of every batch that the exporter sent, in order.
func digestOf(fake *fakeRedshift) string {
	sum := sha256.New()

	for _, batch := range fake.batches() {
		for _, sql := range batch.Sqls {
			//nolint:errcheck // best-effort write in test handler or fake
			_, _ = fmt.Fprintf(sum, "sql %d %s\n", len(sql), sql)
		}

		for _, param := range batch.Parameters {
			//nolint:errcheck // best-effort write in test handler or fake
			_, _ = fmt.Fprintf(sum, "param %s %d %s\n", param.Name, len(param.Value), param.Value)
		}

		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = fmt.Fprintf(sum, "end %d\n", len(batch.Sqls))
	}

	return hex.EncodeToString(sum.Sum(nil))
}

// randomEvents are n seeded random feature events, and the same number of tracking events.
func randomEvents(n int) ([]exporter.ExportableEvent, []exporter.ExportableEvent) {
	rng := rand.New(rand.NewPCG(3, 5))
	features := make([]exporter.ExportableEvent, 0, n)
	tracking := make([]exporter.ExportableEvent, 0, n)

	for i := range n {
		tracking = append(tracking, &exporter.TrackingEvent{
			Key: randomText(rng), Kind: randomText(rng), ContextKind: randomText(rng), UserKey: randomText(rng),
			CreationDate: rng.Int64N(1 << 40), EvaluationContext: nil,
			TrackingDetails: map[string]any{"a": randomText(rng)},
		})

		event := newFeatureEvent(i)
		event.UserKey, event.Key, event.Variation = randomText(rng), randomText(rng), randomText(rng)
		event.Version, event.Default = randomText(rng), rng.IntN(2) == 0
		event.Value = randomText(rng)
		event.CreationDate = rng.Int64N(1 << 40)

		if rng.IntN(2) == 0 {
			event.Metadata = map[string]any{"m": randomText(rng)}
		}

		features = append(features, event)
	}

	return features, tracking
}

// The statements and the parameters for the same events do not change: the digest was taken from the code before the
// rows were written straight into the statement.
func TestExporter_Export_RowsDigest(t *testing.T) {
	t.Parallel()

	fake := newFakeRedshift(t, &behaviour{})
	exp := clusterSettings().exporter(fake.url)

	ctx := logctx.With(t.Context(), slog.New(slog.DiscardHandler))
	features, tracking := randomEvents(1500)

	require.NoError(t, exp.Export(ctx, features))
	require.NoError(t, exp.Export(ctx, tracking))

	assert.Equal(t, "636f6d3b29f4cb22e251be65d8bb1e12fbc3e8130b0b21372dbdfab7371ceeb3", digestOf(fake))
}

func BenchmarkExport_Rows(b *testing.B) {
	fake := newFakeRedshift(b, &behaviour{})
	exp := clusterSettings().exporter(fake.url)
	ctx := logctx.With(b.Context(), slog.New(slog.DiscardHandler))
	events, _ := randomEvents(2000)

	b.ReportAllocs()

	for b.Loop() {
		err := exp.Export(ctx, events)

		require.NoError(b, err)
	}
}
