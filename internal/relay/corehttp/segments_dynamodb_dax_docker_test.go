//go:build docker

package corehttp_test

import (
	jsonv2 "encoding/json/v2"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentobs"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

const (
	// daxWindowBound bounds the wait for the end of the window after a start: item TTL 1s, metadata interval 5s, plus
	// one interval and the margin of the window, plus room for a slow runner.
	daxWindowBound = 40 * time.Second
	daxWindowTick  = 250 * time.Millisecond
)

// A connection with a daxEndpoint serves the member lookups of the keys and the set layout through the DAX data plane
// of the emulator (the real DAX client of the relay, with the projection of the request): the flags are evaluated
// through the HTTP API, /info shows the accelerator as ok with its requests counted, and the DAX series are in the
// metrics.
func TestE2E_DynamoDBLookupsThroughDAX(t *testing.T) {
	t.Parallel()

	tbl := newDDBTableOn(t, gopherstack.StartDAX)
	require.NotEmpty(t, tbl.daxEndpoint)

	tbl.putFlag(t, ddbFlagKeys, ddbKeysSeg)
	tbl.putFlag(t, ddbFlagSet, ddbSetSeg)
	tbl.addMember(t, ddbKeysSeg, ddbMemberA)
	tbl.updateSet(t, "ADD", ddbSetSeg, ddbMemberA)

	for i, seg := range []string{ddbKeysSeg, ddbSetSeg} {
		tbl.raise(t, seg, 1_796_000_000_000+i)
	}

	env := map[string]string{ddbEnvAK: gopherstack.AccessKey, ddbEnvSK: gopherstack.SecretKey}

	rig := newV2With(t, &v2Options{
		connections: "  " + ddbConn + ":\n    type: dynamodb\n    region: " + gopherstack.Region + "\n    endpoint: " +
			tbl.endpoint + "\n    daxEndpoint: dax://" + tbl.daxEndpoint + "\n    daxItemTtl: 1s\n" +
			"    table: " + tbl.name + "\n" +
			"    timeouts: {request: 5s}\n    retry: {maxAttempts: 3}\n" +
			"    credentials: {type: static, accessKeyId: {fromEnv: E2E_DDB_AK}, secretAccessKey: {fromEnv: E2E_DDB_SK}}\n",
		secrets: bootstrap.LoadOptions{LookupEnv: func(name string) (string, bool) {
			value, ok := env[name]

			return value, ok
		}},
		extra: resolverSection + "observability:\n  metrics: {enabled: true}\n", cold: true,
	})
	rig.flagLines = []string{"{connection: " + ddbConn + ", key: " + ddbFlagFile + ".json}"}
	rig.sets = valkeyRigSets()
	rig.sets[0].Sources = nil
	rig.segments = map[string][]byte{segObjectName: []byte(ddbSegmentsYAML)}

	rig.publish(t)
	rig.poll(t)

	for _, flag := range []string{ddbFlagKeys, ddbFlagSet} {
		for key, want := range map[string]bool{ddbMemberA: true, ddbMemberB: false} {
			require.EventuallyWithT(t, func(collect *assert.CollectT) {
				got, err := tryEval(rig, flag, key)
				if !assert.NoError(collect, err) {
					return
				}

				assert.False(collect, isStoreError(got), "a failed lookup is no answer: %+v", got)
				assert.Equal(collect, want, isMember(got), "%s %s: %+v", flag, key, got)
			}, sdkMetaWait, poll, flag+" "+key)
		}
	}

	acc := awaitAccelerator(t, rig)

	assert.Equal(t, "ok", acc.State)
	assert.Empty(t, acc.Failures)

	families, err := rig.metrics.Registry.Gather()
	require.NoError(t, err)

	names := make([]string, 0, len(families))
	for _, fam := range families {
		names = append(names, fam.GetName())
	}

	for _, name := range []string{
		segmentobs.MetricDAXRequests, segmentobs.MetricDAXWindowReads,
	} {
		assert.Contains(t, strings.Join(names, " "), name)
	}
}

// awaitAccelerator asks until /info shows lookups that went through DAX and returns the state it showed.
func awaitAccelerator(t *testing.T, rig *v2) *model.SegmentAcceleratorInfo {
	t.Helper()

	// After a start the lookups read the table for a window (the longer of the item TTL and the metadata interval, plus
	// one interval): then they go through DAX. Each round asks for a key nobody asked for, so no cache answers it.
	var acc *model.SegmentAcceleratorInfo

	round := 0

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		round++

		got, evalErr := tryEval(rig, ddbFlagKeys, "nobody"+strconv.Itoa(round))
		if assert.NoError(collect, evalErr) {
			assert.False(collect, isMember(got), "%+v", got)
		}

		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, rig.opsURL+"/info", http.NoBody)
		if !assert.NoError(collect, err) {
			return
		}

		resp, err := testClient(t).Do(req)
		if !assert.NoError(collect, err) {
			return
		}

		defer resp.Body.Close()

		body, err := io.ReadAll(resp.Body)
		if !assert.NoError(collect, err) || !assert.Equal(collect, http.StatusOK, resp.StatusCode) {
			return
		}

		var info model.InfoResponse
		if !assert.NoError(collect, jsonv2.Unmarshal(body, &info, jsonkit.Lenient())) ||
			!assert.NotNil(collect, info.Config) || !assert.Len(collect, info.Config.SegmentStores, 1) {
			return
		}

		acc = info.Config.SegmentStores[0].Accelerator
		if assert.NotNil(collect, acc, "the connection has a daxEndpoint") {
			assert.Equal(collect, "ok", acc.State)
			assert.Positive(collect, acc.Requests, "lookups went through DAX")
		}
	}, daxWindowBound, daxWindowTick, "lookups go through DAX after the window")

	return acc
}
