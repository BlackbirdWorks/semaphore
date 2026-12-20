//go:build docker

package valkeysegment_test

import (
	"context"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
)

const (
	mixedKey  = "seg:{mixed}"
	mixedID   = "someone"
	mixedLoop = 20000
)

// Two segments on one store key with different rules, on a real store: the segment that says notMember answers an
// absent key with NotMember, the one that says unknown with Unknown, and both answer the same when the key exists. The
// two are one provider and one write of the client.
func TestE2EMixedRulesShareOneKeyAndOneWrite(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		set  []string // the members of the key; nil is no key at all
		want []segment.State
	}{
		{name: "key absent", want: []segment.State{segment.NotMember, segment.Unknown}},
		{
			name: "key present, id not a member", set: []string{"other"},
			want: []segment.State{segment.NotMember, segment.NotMember},
		},
		{
			name: "key present, id a member", set: []string{mixedID},
			want: []segment.State{segment.Member, segment.Member},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := startServerImage(t, valkeyImage)
			opt := srv.option(plainDial)

			if tt.set != nil {
				load(t, seed(t, opt), mixedKey, tt.set...)
			}

			prov := e2eProvider(t, opt, &valkeysegment.Options{
				Timeout: e2eTimeout,
				Segments: map[string]valkeysegment.SegmentOptions{
					"mixa": {Key: mixedKey, MissingKey: valkeysegment.MissingNotMember},
					"mixb": {Key: mixedKey, MissingKey: valkeysegment.MissingUnknown},
				},
				Observer: nil,
				Atomic:   nil,
				Logger:   nil,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Now:              nil,
				Reconnects:       nil,
				KeyPrefix:        "",
				MissingKey:       "",
				Pipelining:       "",
				MaxIDBytes:       0,
				BlockingPipeline: 0,
				ConnWriteTimeout: 0,
				ConnectTimeout:   0,
				Retry:            false,
			})
			require.NoError(t, prov.Init(context.Background()))

			lookups := []segment.Lookup{lk("mixa", mixedID), lk("mixb", mixedID)}
			before := srv.writes.Load()

			require.NoError(t, prov.Contains(context.Background(), lookups))

			assert.Equal(t, tt.want, states(lookups))
			assert.Equal(t, int64(1), srv.writes.Load()-before, "writes of the client for the call")
		})
	}
}

// A writer deletes and recreates a set while lookups of a segment that says unknown run against it. The set holds the
// id whenever it exists, so with the check and the lookup in one transaction the only answers are Member and Unknown:
// NotMember would be an answer that matches no state of the set. A segment of the other rule on the same key is in
// the same calls and does not take the unknown one out of the transaction.
func TestE2EDeleteRaceNeverAnswersNotMemberForUnknown(t *testing.T) {
	t.Parallel()

	srv := startServerImage(t, valkeyImage)
	opt := srv.defaultOption()
	client := seed(t, opt)

	prov := e2eProvider(t, opt, &valkeysegment.Options{
		Timeout: e2eTimeout,
		Segments: map[string]valkeysegment.SegmentOptions{
			"mixa": {Key: mixedKey, MissingKey: valkeysegment.MissingNotMember},
			"mixb": {Key: mixedKey, MissingKey: valkeysegment.MissingUnknown},
		},
		Observer: nil,
		Atomic:   nil,
		Logger:   nil,
		Tracing: tracing.Providers{
			TracerProvider: nil,
			MeterProvider:  nil,
			Propagator:     nil,
		},
		Now:              nil,
		Reconnects:       nil,
		KeyPrefix:        "",
		MissingKey:       "",
		Pipelining:       "",
		MaxIDBytes:       0,
		BlockingPipeline: 0,
		ConnWriteTimeout: 0,
		ConnectTimeout:   0,
		Retry:            false,
	})
	require.NoError(t, prov.Init(context.Background()))

	var (
		stop    = make(chan struct{})
		written sync.WaitGroup
		counts  [3]atomic.Int64
		cycles  atomic.Int64
		first   = make(chan struct{})
		failed  = make(chan error, 1)
	)

	written.Go(func() { churn(client, stop, &cycles, first, failed) })

	<-first // the lookups start after one full delete and recreate cycle

	var lookers sync.WaitGroup

	for range 4 {
		lookers.Go(func() {
			for range mixedLoop / 4 {
				lookups := []segment.Lookup{lk("mixa", mixedID), lk("mixb", mixedID)}

				err := prov.Contains(context.Background(), lookups)
				if err != nil {
					counts[2].Add(1)

					continue
				}

				switch lookups[1].State {
				case segment.NotMember:
					counts[0].Add(1)
				case segment.Member, segment.Unknown:
					counts[1].Add(1)
				}
			}
		})
	}

	lookers.Wait()
	close(stop)
	written.Wait()

	select {
	case err := <-failed:
		require.NoError(t, err, "the writer could not change the key")
	default:
	}

	assert.Positive(t, cycles.Load(), "the key was deleted and recreated while the lookups ran")
	assert.Equal(t, [3]int64{0, mixedLoop, 0}, [3]int64{counts[0].Load(), counts[1].Load(), counts[2].Load()},
		"NotMember for the unknown segment, Member or Unknown, errors")
}

// churn deletes and recreates the key until stop closes. first closes after the first full cycle (or the failure that
// ended the loop), cycles counts the full cycles, and the first failure goes to failed.
func churn(
	client valkey.Client, stop <-chan struct{}, cycles *atomic.Int64, first chan struct{}, failed chan<- error,
) {
	ctx := context.Background()

	var once sync.Once

	defer once.Do(func() { close(first) })

	for {
		select {
		case <-stop:
			return
		default:
		}

		err := client.Do(ctx, client.B().Sadd().Key(mixedKey).Member(mixedID).Build()).Error()
		if err == nil {
			err = client.Do(ctx, client.B().Del().Key(mixedKey).Build()).Error()
		}

		if err != nil {
			select {
			case failed <- err:
			default:
			}

			return
		}

		cycles.Add(1)
		once.Do(func() { close(first) })
	}
}
