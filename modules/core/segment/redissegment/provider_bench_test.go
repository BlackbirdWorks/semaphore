package redissegment_test

import (
	"context"
	"errors"
	"strconv"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
)

var errBenchEmptyPipeline = errors.New("the provider ran an empty pipeline")

// benchClient answers from constants and records nothing, so the benchmark counts the allocations of the
// provider plus the one Cmd per command that go-redis also allocates.
type benchClient struct{}

func (benchClient) Pipeline() redis.Pipeliner { //nolint:ireturn // the Client interface returns it
	return &benchPipe{}
}

type benchPipe struct {
	redis.Pipeliner

	cmds []*redis.Cmd
}

func (prov *benchPipe) Do(ctx context.Context, args ...any) *redis.Cmd {
	cmd := redis.NewCmd(ctx, args...)
	prov.cmds = append(prov.cmds, cmd)

	return cmd
}

func (prov *benchPipe) Process(_ context.Context, cmd redis.Cmder) error {
	if rc, ok := cmd.(*redis.Cmd); ok {
		prov.cmds = append(prov.cmds, rc)
	}

	return nil
}

func (prov *benchPipe) Len() int { return len(prov.cmds) }

func (prov *benchPipe) Exec(context.Context) ([]redis.Cmder, error) {
	if len(prov.cmds) == 0 {
		return nil, errBenchEmptyPipeline
	}

	for _, cmd := range prov.cmds {
		if cmd.Args()[0] == cmdExists {
			cmd.SetVal(int64(1))

			continue
		}

		replies := make([]any, len(cmd.Args())-2)
		for i := range replies {
			replies[i] = int64(1)
		}

		cmd.SetVal(replies)
	}

	return nil, nil
}

// BenchmarkContains measures the allocations of the provider with a client that answers at once. The pipeline of
// a real client allocates on top of this.
func BenchmarkContains(b *testing.B) {
	for _, cnt := range []int{1, 8} {
		b.Run(strconv.Itoa(cnt)+"lookups", func(b *testing.B) {
			prov, err := redissegment.New(
				benchClient{},
				&redissegment.Options{Segments: twoSegments()},
			)
			require.NoError(b, err)

			lookups := make([]segment.Lookup, cnt)
			for i := range lookups {
				lookups[i] = segment.Lookup{Segment: segBeta, ID: "id" + strconv.Itoa(i)}
			}

			ctx := context.Background()

			b.ReportAllocs()

			for b.Loop() {
				for i := range lookups {
					lookups[i].State = segment.Unknown
				}

				err := prov.Contains(ctx, lookups)
				if err != nil {
					b.Fatalf("Contains failed: %v", err)
				}

				for _, lk := range lookups {
					if lk.State == segment.Unknown {
						b.Fatalf("lookup %q of %q was not answered", lk.ID, lk.Segment)
					}
				}
			}
		})
	}
}
