//go:build docker

package valkeyexporter_test

import (
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// TestExporter_Export_RealServerDocumentedACL: the ACL SETUSER line of the user guide, taken from the page itself,
// is enough on a real server: a flush and a lost answer that the marker settles run with no refusal (no NOPERM).
func TestExporter_Export_RealServerDocumentedACL(t *testing.T) {
	t.Parallel()

	page, err := os.ReadFile("../../docs/userguide/integrations/exporters/valkey.md")
	require.NoError(t, err)

	var line string

	for text := range strings.SplitSeq(string(page), "\n") {
		if strings.HasPrefix(text, "ACL SETUSER ") {
			line = text
		}
	}

	fields := strings.Fields(line)
	require.Greater(t, len(fields), 4, "the page shows an ACL SETUSER line")

	srv := segmenttest.StartServer(t, segmenttest.ValkeyImage)

	admin, err := valkey.NewClient(srv.ValkeyOption())
	require.NoError(t, err)
	t.Cleanup(admin.Close)

	require.NoError(t, admin.Do(t.Context(), admin.B().Arbitrary("ACL", "SETUSER").Args(fields[2:]...).Build()).Error())

	option := srv.ValkeyOption()
	option.Username, option.Password = fields[2], strings.TrimPrefix(fields[4], ">")

	arm := &atomic.Bool{}
	arm.Store(true)

	exp := hourOnly(env{dial: func() (valkey.Client, error) {
		client, dialErr := valkey.NewClient(option)
		if dialErr != nil {
			return nil, fmt.Errorf("client: %w", dialErr)
		}

		return answerLost{Client: client, arm: arm}, nil
	}})
	exp.KeyPrefix = valkeyexporter.DefaultKeyPrefix

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = exp.Close() })

	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)
	used := now().Add(-time.Minute)
	key := hourKey(valkeyexporter.DefaultKeyPrefix, "s", hourOf(used))

	require.NoError(t, exp.Export(ctx, []exporter.ExportableEvent{usage("s", "a", 3, used)}))
	require.NoError(t, exp.Export(ctx, []exporter.ExportableEvent{usage("s", "a", 4, used)}))

	assert.EqualValues(t, 7, readAll(t, admin, valkeyexporter.DefaultKeyPrefix)[key].Hash["a"], "each count once")
	assert.False(t, exp.MarkerRefused())
	assert.Zero(t, exp.Dropped())
	assert.Zero(t, logs.FilterMessageSnippet("runs without delivery markers").Len())
}
