package redissegment_test

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
)

var (
	errBenchEmptyPipeline     = errors.New("the provider ran an empty pipeline")
	errBenchUnexpectedCommand = errors.New("the provider queued a command of an unexpected type")
)

// benchClient answers from constants and records nothing, so the benchmark counts the allocations of the
// provider plus the one Cmd per command that go-redis also allocates.
type benchClient struct{}

func (benchClient) Pipeline() redis.Pipeliner { //nolint:ireturn // implements redissegment.Client
	return &benchPipe{}
}

// TxPipelined runs fn on a pipeline and executes it, as go-redis does inside MULTI and EXEC.
func (c benchClient) TxPipelined(ctx context.Context, fn func(redis.Pipeliner) error) ([]redis.Cmder, error) {
	pipe := c.Pipeline()

	err := fn(pipe)
	if err != nil {
		return nil, err
	}

	cmds, err := pipe.Exec(ctx)
	if err != nil {
		return nil, fmt.Errorf("exec pipeline: %w", err)
	}

	return cmds, nil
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
	rc, ok := cmd.(*redis.Cmd)
	if !ok {
		return fmt.Errorf("%w: %T", errBenchUnexpectedCommand, cmd)
	}

	prov.cmds = append(prov.cmds, rc)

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
				&redissegment.Options{
					Deployment: redissegment.DeploymentStandalone,
					Segments:   twoSegments(),
					Primaries:  nil,
					Sockets:    nil,
					Observer:   nil,
					Atomic:     nil,
					KeyPrefix:  "",
					MissingKey: "",
					MaxIDBytes: 0,
					Timeout:    0,
					Script:     false,
				},
			)
			require.NoError(b, err)

			lookups := make([]segment.Lookup, cnt)
			for i := range lookups {
				lookups[i] = segment.Lookup{Segment: segBeta, ID: "id" + strconv.Itoa(i)}
			}

			ctx := context.Background()

			b.ReportAllocs()

			for b.Loop() {
				containsAnswered(ctx, b, prov, lookups)
			}
		})
	}
}

// containsAnswered runs one call and fails the benchmark when the call fails or leaves a lookup unanswered: a broken
// pipeline must not benchmark as a success.
func containsAnswered(ctx context.Context, b *testing.B, prov *redissegment.Provider, lookups []segment.Lookup) {
	b.Helper()

	for i := range lookups {
		lookups[i].State = segment.Unknown
	}

	require.NoError(b, prov.Contains(ctx, lookups))

	for _, lk := range lookups {
		if lk.State == segment.Unknown {
			require.Fail(b, "a lookup was not answered", "lookup %q of %q", lk.ID, lk.Segment)
		}
	}
}

// BenchmarkContainsCluster is BenchmarkContains on a cluster with the MULTI/EXEC check: one set segment is one
// transaction, so the call runs one batch.
func BenchmarkContainsCluster(b *testing.B) {
	for _, cnt := range []int{1, 8} {
		b.Run(strconv.Itoa(cnt)+"lookups", func(b *testing.B) {
			prov, err := redissegment.New(
				benchClient{},
				&redissegment.Options{
					Deployment: redissegment.DeploymentCluster, Primaries: noPrimaries{}, Segments: twoSegments(),
					MissingKey: redissegment.MissingUnknown,
					Sockets:    nil,
					Observer:   nil,
					Atomic:     nil,
					KeyPrefix:  "",
					MaxIDBytes: 0,
					Timeout:    0,
					Script:     false,
				},
			)
			require.NoError(b, err)

			lookups := make([]segment.Lookup, cnt)
			for i := range lookups {
				lookups[i] = segment.Lookup{Segment: segBeta, ID: "id" + strconv.Itoa(i)}
			}

			ctx := context.Background()

			b.ReportAllocs()

			for b.Loop() {
				containsAnswered(ctx, b, prov, lookups)
			}
		})
	}
}
