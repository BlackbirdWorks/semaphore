//go:build docker

package segment_test

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/cmd/cli/segment"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/valkeyadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/valkeystore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// customKeyDoc is a segment with a key of its own: the pending mark lies in another hash slot than the import lock.
const customKeyDoc = `apiVersion: semaphore/v1
kind: Segments
segments:
  - {name: cust, connection: fast, key: "custom:{a}", version: {key: "cust:version"}}
`

// lockReader reads the life of the import lock right after the pending mark was set, as the swap import does.
type lockReader struct {
	store.Store

	read func(ctx context.Context)
}

func (l *lockReader) SetPending(ctx context.Context, lease *store.Lease, key, id string) (string, error) {
	previous, err := l.Store.SetPending(ctx, lease, key, id)
	if err != nil {
		return "", fmt.Errorf("set pending: %w", err)
	}

	l.read(ctx)

	return previous, nil
}

// TestDocker_swapKeepsTheImportLockLife: on a real Valkey the swap import of a segment with a custom key sets its
// pending mark (a strict renewal of the lock, then the write, as the mark lies in another slot) with the life of the
// import lock (one minute, whatever --temp-ttl says: that flag is for the temporary key), and the lock keeps that
// life: a renewal never leaves it at the hour of the temporary key.
func TestDocker_swapKeepsTheImportLockLife(t *testing.T) {
	t.Parallel()

	srv := segmenttest.StartServer(t, segmenttest.ValkeyImage)

	client, err := valkey.NewClient(srv.ValkeyOption())
	require.NoError(t, err)

	t.Cleanup(client.Close)

	keys, err := segmentadmin.ImportKeys("custom:{a}", "")
	require.NoError(t, err)

	var left int64

	connect := func(context.Context, *bootstrap.Connection, bootstrap.LoadOptions) (*segment.Backend, error) {
		seg, segErr := valkeystore.New(client)
		if segErr != nil {
			return nil, fmt.Errorf("store: %w", segErr)
		}

		return &segment.Backend{
			Admin: valkeyadmin.New(client),
			Segments: &lockReader{Store: seg, read: func(ctx context.Context) {
				var readErr error

				left, readErr = client.Do(ctx, client.B().Pttl().Key(keys.Lock).Build()).AsInt64()
				assert.NoError(t, readErr)
			}},
		}, nil
	}

	var out, errOut bytes.Buffer

	err = runWith(t.Context(), connect, strings.NewReader("a\nb\n"),
		map[string]string{bootstrapFile: bootstrapDoc, segmentsFile: customKeyDoc},
		&helper.Streams{Stdout: &out, Stderr: &errOut},
		cmdArgs(cmdImport, "cust", flagFrom, "-"))
	require.NoError(t, err, errOut.String())
	assert.Contains(t, out.String(), wantSwapped)

	life := time.Duration(left) * time.Millisecond

	assert.Greater(t, life, 30*time.Second, "the lock keeps the life of the import after the mark")
	assert.LessOrEqual(
		t,
		life,
		segmentadmin.DefaultLockTTL,
		"and it is the minute of the lock, not the hour of the key",
	)
}
