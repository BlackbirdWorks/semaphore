//go:build docker

package valkeysegment_test

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	clusterReady = 60 * time.Second
	clusterPoll  = 200 * time.Millisecond
)

// TestE2EClusterRoundTrips pins what one evaluation costs on a real cluster: the sets are one transaction for each hash
// slot (a MULTI cannot span slots), the member keys of the keys layout are one plain batch that valkey-go splits by
// node, so a call is one round trip for each set slot plus one for the keys; never one for each lookup.
func TestE2EClusterRoundTrips(t *testing.T) {
	t.Parallel()

	opt := startCluster(t)

	var client valkey.Client

	require.Eventually(t, func() bool {
		var err error

		client, err = valkey.NewClient(*opt)

		return err == nil
	}, clusterReady, clusterPoll)
	t.Cleanup(client.Close)

	require.Eventually(t, func() bool {
		return client.Do(context.Background(), client.B().Set().Key("cluster:probe").Value("1").Build()).Error() == nil
	}, clusterReady, clusterPoll)

	tests := []struct {
		name     string
		sets     int
		withKeys bool
		// wantTrips is one for each set (every set is in a slot of its own) and one for the keys.
		wantTrips uint64
	}{
		{name: "one set", sets: 1, wantTrips: 1},
		{name: "one set and the keys", sets: 1, withKeys: true, wantTrips: 2},
		{name: "three sets and the keys", sets: 3, withKeys: true, wantTrips: 4},
		{name: "ten sets and the keys", sets: 10, withKeys: true, wantTrips: 11},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			segs := map[string]valkeysegment.SegmentOptions{}
			lookups := make([]segment.Lookup, 0, tt.sets+1)
			prefix := "rt" + strconv.Itoa(tt.sets) + strconv.FormatBool(tt.withKeys)

			for i := range tt.sets {
				name := prefix + "-set-" + strconv.Itoa(i)
				segs[name] = valkeysegment.SegmentOptions{} // the default key has the hash tag of its own
				load(t, client, "semaphore:segment:{"+name+"}", idAlice)
				lookups = append(lookups, lk(name, idAlice))
			}

			if tt.withKeys {
				name := prefix + "-keys"
				segs[name] = valkeysegment.SegmentOptions{Layout: valkeysegment.LayoutKeys, Key: "rt:" + prefix + ":"}
				loadKey(t, client, "rt:"+prefix+":"+idAlice)

				lookups = append(lookups, lk(name, idAlice))
			}

			counters := &valkeysegment.Counters{}
			prov := e2eProvider(t, opt, &valkeysegment.Options{
				MissingKey: valkeysegment.MissingUnknown, Segments: segs, Timeout: e2eTimeout, Observer: counters,
				Atomic: nil,
				Logger: nil,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Now:              nil,
				Reconnects:       nil,
				KeyPrefix:        "",
				Pipelining:       "",
				MaxIDBytes:       0,
				BlockingPipeline: 0,
				ConnWriteTimeout: 0,
				ConnectTimeout:   0,
				Retry:            false,
			})

			require.NoError(t, prov.Init(context.Background()))
			require.NoError(t, prov.Contains(context.Background(), lookups))

			want := make([]segment.State, len(lookups))
			for i := range want {
				want[i] = segment.Member
			}

			assert.Equal(t, want, states(lookups))
			assert.Equal(t, tt.wantTrips, counters.Snapshot().RoundTrips, "round trips of one call")
		})
	}
}
