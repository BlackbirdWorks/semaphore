package pubsubexporterv2_test

import (
	"log/slog"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/pubsubexporterv2"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

// Several goroutines that export at the first call create the publisher once: under -race the goroutines of Export
// read and write the publisher and the client of the exporter, which fails without a lock.
func TestExporter_ConcurrentFirstExport(t *testing.T) {
	t.Parallel()

	ctx := logctx.With(t.Context(), slog.New(slog.DiscardHandler))
	server := newTestServer(ctx, t, "project", "topic")

	exp := &pubsubexporterv2.Exporter{
		ProjectID: "project", Topic: "topic", Options: []option.ClientOption{option.WithGRPCConn(dial(t, server))},
	}

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = exp.Close() })

	events := []exporter.ExportableEvent{&exporter.FeatureEvent{
		Kind: fixtures.KindFeature, ContextKind: "", UserKey: "", CreationDate: 0, Key: "k", Variation: "", Value: nil,
		Default: false, Version: "", Source: "", Metadata: nil,
	}}

	var wg sync.WaitGroup

	errs := make(chan error, 8)

	for range 8 {
		wg.Go(func() { errs <- exp.Export(ctx, events) })
	}

	wg.Wait()
	close(errs)

	for err := range errs {
		require.NoError(t, err)
	}
}
