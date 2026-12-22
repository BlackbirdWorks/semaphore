package segment_test

import (
	"bytes"
	"context"
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/cmd/cli/segment"
	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
)

func TestRun_HelpDoesNotExecuteSubcommand(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		wantUsage string
		args      []string
		wantCalls int
	}{
		{name: "root help", args: []string{"--help"}, wantUsage: "Usage: segment", wantCalls: 0},
		{
			name:      "import help skips store mutation",
			args:      append(swapArgs(), "--help"),
			wantUsage: "Usage: segment import",
			wantCalls: 0,
		},
		{
			name:      "add help skips store mutation",
			args:      append([]string{cmdAdd, "id1", "--help"}, s3Common(fileS3)...),
			wantUsage: "Usage: segment add",
			wantCalls: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			admin, mem, client := admintest.New(), segmentstest.NewMemory(), newFakeS3()
			client.put(keyList, "a\nb\n")

			got := runShared(t, admin, mem, client, tt.args...)
			require.NoError(t, got.err)
			assert.Contains(t, got.stdout, tt.wantUsage)
			assert.Len(t, admin.Calls(), tt.wantCalls, "help must not touch the segment store")
		})
	}
}

func TestRun_CancelledSwapUnmarksPending(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		wantPending string
		cancelOnSet bool
		wantErr     bool
	}{
		{name: "cancelled after pending mark clears mark", cancelOnSet: true, wantErr: true, wantPending: ""},
		{name: "normal swap succeeds without leaving mark", cancelOnSet: false, wantErr: false, wantPending: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			admin, mem, client := admintest.New(), segmentstest.NewMemory(), newFakeS3()
			client.put(keyList, "a\nb\n")

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			if tt.cancelOnSet {
				mem.AfterCall(opSetPending, func() { cancel() })
			}

			var out, errOut bytes.Buffer

			files := map[string]string{
				fileS3:       s3Bootstrap,
				segmentsFile: segmentsDoc,
			}

			deps := segment.Deps{
				LookupEnv: func(string) (string, bool) { return "", false },
				ReadFile: func(name string) ([]byte, error) {
					if body, ok := files[name]; ok {
						return []byte(body), nil
					}

					return nil, io.ErrUnexpectedEOF
				},
				Connect: func(context.Context, *bootstrap.Connection, bootstrap.LoadOptions) (*segment.Backend, error) {
					return backendOf(admin, mem), nil
				},
				NewS3: func(context.Context, *connection.S3Spec, string) (segment.S3Client, error) {
					return client, nil
				},
			}

			err := segment.Run(ctx, swapArgs(), &helper.Streams{Stdout: &out, Stderr: &errOut}, &deps)

			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantPending, mem.Hash(vipMeta)["pending"])
		})
	}
}
