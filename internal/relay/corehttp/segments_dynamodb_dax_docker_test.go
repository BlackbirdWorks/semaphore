//go:build docker

package corehttp_test

import (
	jsonv2 "encoding/json/v2"
	"fmt"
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
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

const (
	// daxWindowStep is the time that passes in each round of the wait: more than the window of a start (item TTL 1s,
	// metadata interval 5s, plus one interval and the margin of the window). The clock of the relay is the one of the
	// test, which moves only when told to, so a window ends when the test lets time pass and not by luck.
	daxWindowStep = time.Hour
	// daxWindowBound bounds the wait for the relay to read the version tokens of the segments (the metadata interval
	// runs on real time) and for the window that follows to end, plus room for a slow runner.
	daxWindowBound = 40 * time.Second
	daxWindowTick  = 250 * time.Millisecond
)

// A connection with a daxEndpoint serves the member lookups of the keys and the set layout through the DAX data plane
// of the emulator (the real DAX client of the relay, with the projection of the request): the flags are evaluated
// through the HTTP API, /info shows the accelerator as ok with its requests counted, and the DAX series are in the
// metrics. The first lookups read the table (the window of a start, with the clock of the relay stopped); then the
// clock is stepped past the window and each layout is shown to go through DAX: the requests to the cluster grow with a
// lookup for a key nobody asked for, and no lookup read the table in place of DAX.
func TestE2E_DynamoDBLookupsThroughDAX(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, throughDAX)
}

func throughDAX(t *testing.T, control *clocktest.Control) {
	t.Helper()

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

	// The row is not about timeouts: the lookup bound (100ms unset) is far above what a lookup needs on an idle machine
	// and below what the race detector and a loaded runner can take, and one lookup past it is counted as a failure of

	rig := newV2With(t, &v2Options{
		connections: "  " + ddbConn + ":\n    type: dynamodb\n    region: " + gopherstack.Region + "\n    endpoint: " +
			tbl.endpoint + "\n    daxEndpoint: dax://" + tbl.daxEndpoint + "\n    daxItemTtl: 1s\n" +
			"    table: " + tbl.name + "\n" +
			"    lookupTimeout: 10s\n    timeouts: {request: 5s}\n    retry: {maxAttempts: 3}\n" +
			"    credentials: {type: static, accessKeyId: {fromEnv: E2E_DDB_AK}, secretAccessKey: {fromEnv: E2E_DDB_SK}}\n",
		secrets: bootstrap.LoadOptions{
			LookupEnv: func(name string) (string, bool) {
				value, ok := env[name]

				return value, ok
			},
			ReadFile:           nil,
			AllowInlineSecrets: false,
			SkipRelayChecks:    false,
		},
		// the call timeout of the resolver caps the lookup bound of the connection (the lower of the two applies), so
		// it is raised above the 10s lookupTimeout of the connection for this rig
		extra: "segments:\n  resolver:\n    callTimeout: 15s\n    default: {noBreaker: true}\n" +
			"observability:\n  metrics: {enabled: true}\n", cold: true,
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

	for _, flag := range []string{ddbFlagKeys, ddbFlagSet} {
		acc := lookupThroughDAX(t, rig, control, flag)

		assert.Equal(t, "ok", acc.State, flag)
		assert.Empty(t, acc.Failures, flag)
	}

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

// lookupThroughDAX waits until a lookup of the flag goes through DAX and returns the accelerator as /info shows it
// after that lookup. Each round lets the window of a start pass (the clock of the test steps), asks for a key of the
// flag that nobody asked for (no cache answers it) and compares /info before and after: the requests to the cluster
// grew and the count of lookups that read the table in place of DAX did not. Rounds fail until the relay has read the
// version tokens of the segments (its metadata interval runs on real time) and the window opened by that has passed.
// A request count above zero alone would prove nothing: /info counts the probes of the relay too.
func lookupThroughDAX(t *testing.T, rig *v2, control *clocktest.Control, flag string) *model.SegmentAcceleratorInfo {
	t.Helper()

	var acc *model.SegmentAcceleratorInfo

	round := 0

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		round++

		control.StepElapsed(daxWindowStep)

		before, status, err := fetchAccelerator(t, rig)
		if !assert.NoError(collect, err) || !assert.Equal(collect, http.StatusOK, status) ||
			!assert.NotNil(collect, before, "/info shows the accelerator") {
			return
		}

		got, err := tryEval(rig, flag, "nobody-asked-"+strconv.Itoa(round))
		if !assert.NoError(collect, err) {
			return
		}

		assert.False(collect, isStoreError(got), "%s: %+v", flag, got)
		assert.False(collect, isMember(got), "%s: %+v", flag, got)

		acc, status, err = fetchAccelerator(t, rig)
		if !assert.NoError(collect, err) || !assert.Equal(collect, http.StatusOK, status) ||
			!assert.NotNil(collect, acc) {
			return
		}

		assert.Greater(collect, acc.Requests, before.Requests, "%s: the lookup went through DAX", flag)
		assert.Equal(collect, before.BypassedLookups, acc.BypassedLookups, "%s: the lookup read the table", flag)
	}, daxWindowBound, daxWindowTick, flag+": lookups go through DAX")

	return acc
}

// fetchAccelerator reads the accelerator of the one segment store from /info: nil with the status of the answer when
// /info is not 200 or shows no single segment store. It never fails the test, so a poll can call it.
func fetchAccelerator(t *testing.T, rig *v2) (*model.SegmentAcceleratorInfo, int, error) {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, rig.opsURL+"/info", http.NoBody)
	if err != nil {
		return nil, 0, fmt.Errorf("build the /info request: %w", err)
	}

	resp, err := testClient(t).Do(req)
	if err != nil {
		return nil, 0, fmt.Errorf("get /info: %w", err)
	}

	defer func() { assert.NoError(t, resp.Body.Close()) }()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, resp.StatusCode, fmt.Errorf("read /info: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		return nil, resp.StatusCode, nil
	}

	var info model.InfoResponse

	err = jsonv2.Unmarshal(body, &info, jsonkit.Lenient())
	if err != nil {
		return nil, resp.StatusCode, fmt.Errorf("decode /info: %w", err)
	}

	if info.Config == nil || len(info.Config.SegmentStores) != 1 {
		return nil, resp.StatusCode, nil
	}

	return info.Config.SegmentStores[0].Accelerator, resp.StatusCode, nil
}
