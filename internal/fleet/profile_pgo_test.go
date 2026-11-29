//go:build pgo

package fleet_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime/pprof"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane/filepublish"
	"github.com/blackbirdworks/semaphore/controlplane/s3publish"
	"github.com/blackbirdworks/semaphore/internal/fleet"
	"github.com/blackbirdworks/semaphore/internal/loadtest/relay"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

// The profile workload is not a test of correctness (TestFleet_FileStore is): it drives the relay with a fixed
// amount of work, mostly single and bulk OFREP evaluation, less /v1 evaluation, one reload in the middle, and writes
// the CPU profile of the steady-state part. It only exists with the pgo tag, so no test shard runs it;
// `task pgo-profile`
// starts it.
const (
	// profileEnv is the file that receives the raw CPU profile; requestsEnv is the number of requests that are profiled.
	profileEnv  = "SEMAPHORE_PGO_PROFILE"
	requestsEnv = "SEMAPHORE_PGO_REQUESTS"
	// defaultRequests is the number of profiled requests when requestsEnv is not set.
	defaultRequests = 2000000
	// warmupShare: the warm-up is one part in warmupShare of the profiled requests, sent before the profile starts.
	warmupShare = 5
	// The mix, in parts of mixTotal requests: single OFREP evaluation, bulk OFREP evaluation, /v1 evaluation.
	mixSingle = 9
	mixBulk   = 7
	mixTotal  = 20
	// flagStride spreads the flags over the requests of a worker.
	flagStride = 31
	// keyTargeting is the targeting key of an OFREP context.
	keyTargeting = "targetingKey"
)

// profileWork is the shared state of one profile run.
type profileWork struct {
	client *http.Client
	flt    *fleet.Fleet
	// warm is closed when the warm-up is done, mid when half of the profiled requests were taken, profiling when the
	// CPU profile has started: no worker sends a request past the warm-up before that.
	warm, mid, profiling chan struct{}
	base                 string
	// ofrepBodies and v1Bodies hold the encoded request body of each (set, context).
	ofrepBodies [][][]byte
	v1Bodies    [][][]byte
	// sent counts the requests taken; failed those that did not answer 200.
	sent   atomic.Int64
	failed atomic.Int64
	// the request numbers at which the warm-up ends, the reload is published, and the work ends
	warmAt, midAt, end int64
	warmOnce, midOnce  sync.Once
}

func newProfileWork(t *testing.T, flt *fleet.Fleet, base string, profiled int64) *profileWork {
	t.Helper()

	work := &profileWork{
		client: &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: workers}},
		flt:    flt, base: base, warm: make(chan struct{}), mid: make(chan struct{}), profiling: make(chan struct{}),
	}
	work.warmAt = profiled / warmupShare
	work.midAt = work.warmAt + profiled/2
	work.end = work.warmAt + profiled

	for _, set := range flt.Sets {
		ofrep, evalV1 := make([][]byte, 0, len(set.Contexts)), make([][]byte, 0, len(set.Contexts))

		for i := range set.Contexts {
			evc := &set.Contexts[i]

			ofrepBody, err := json.Marshal(map[string]any{bodyContext: map[string]any{
				keyTargeting: evc.Key, "plan": evc.Plan, attrCountry: evc.Country,
			}})
			require.NoError(t, err)

			v1Body, err := json.Marshal(map[string]any{
				"evaluationContext": map[string]any{"key": evc.Key, "custom": evc.Attrs()}, "defaultValue": sdkDefault,
			})
			require.NoError(t, err)

			ofrep, evalV1 = append(ofrep, ofrepBody), append(evalV1, v1Body)
		}

		work.ofrepBodies, work.v1Bodies = append(work.ofrepBodies, ofrep), append(work.v1Bodies, evalV1)
	}

	return work
}

// send posts a body and drains the answer: the client does the least work it can, so the profile is the relay's.
func (w *profileWork) send(ctx context.Context, path, key string, body []byte) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.base+path, bytes.NewReader(body))
	if err != nil {
		w.failed.Add(1)

		return
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Api-Key", key)

	resp, err := w.client.Do(req)
	if err != nil {
		w.failed.Add(1)

		return
	}

	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		w.failed.Add(1)
	}
}

// work sends requests until the budget is spent. The request is chosen by its number, so the mix is the same in
// every run.
func (w *profileWork) work(ctx context.Context, worker, workerCount int) {
	mine := make([]int, 0, len(w.flt.Sets)/workerCount+1)

	for i := worker; i < len(w.flt.Sets); i += workerCount {
		mine = append(mine, i)
	}

	for step := 0; ; step++ {
		taken := w.sent.Add(1)
		if taken > w.end || ctx.Err() != nil {
			return
		}

		if taken == w.warmAt {
			w.warmOnce.Do(func() { close(w.warm) })
		}

		if taken >= w.warmAt {
			select {
			case <-w.profiling:
			case <-ctx.Done():
				return
			}
		}

		if taken == w.midAt {
			w.midOnce.Do(func() { close(w.mid) })
		}

		setIdx := mine[step%len(mine)]
		set := w.flt.Sets[setIdx]
		ctxIdx := (step / len(mine)) % len(set.Contexts)
		flag := set.Flags[(step*flagStride)%len(set.Flags)]

		switch slot := taken % mixTotal; {
		case slot < mixSingle:
			w.send(ctx, "/ofrep/v1/evaluate/flags/"+flag.Key, set.APIKey, w.ofrepBodies[setIdx][ctxIdx])
		case slot < mixSingle+mixBulk:
			w.send(ctx, "/ofrep/v1/evaluate/flags", set.APIKey, w.ofrepBodies[setIdx][ctxIdx])
		default:
			w.send(ctx, "/v1/feature/"+flag.Key+"/eval", set.APIKey, w.v1Bodies[setIdx][ctxIdx])
		}
	}
}

// TestFleet_Profile runs the workload on the file store and writes the CPU profile of the steady state.
func TestFleet_Profile(t *testing.T) {
	t.Setenv(serialEnv, "1")

	out := os.Getenv(profileEnv)
	require.NotEmpty(t, out, "%s is the file that receives the profile", profileEnv)

	profiled := int64(defaultRequests)

	if v := os.Getenv(requestsEnv); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		require.NoError(t, err)

		profiled = n
	}

	// the warm-up ends at request profiled/warmupShare: below warmupShare it would be request 0 and never end
	require.GreaterOrEqual(t, profiled, int64(warmupShare))

	flt, err := fleet.New(&fleet.Config{Now: clock.Now(), Size: sizeFromEnv(t), Seed: seed})
	require.NoError(t, err)

	dir := t.TempDir()

	store, err := filepublish.New(dir)
	require.NoError(t, err)

	pub, err := s3publish.New(store, &s3publish.Config{Bucket: "fleet", Channel: channel, Connection: connection})
	require.NoError(t, err)

	_, err = publish(t.Context(), pub, flt, fleet.First)
	require.NoError(t, err)

	rel, err := relay.StartDocument(
		fleet.Bootstrap(fmt.Sprintf("{type: file, path: %q}", dir), pub.ManifestKey(), channel),
		func(string) (string, bool) { return "", false },
		&relay.Options{Listen: true, ReadySeconds: readySeconds},
	)
	require.NoError(t, err)

	defer rel.Close()

	work := newProfileWork(t, flt, rel.BaseURL, profiled)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var wg sync.WaitGroup

	// a flag set is served by one worker: no more workers than sets
	active := min(workers, len(flt.Sets))

	for w := range active {
		wg.Go(func() { work.work(ctx, w, active) })
	}

	// the warm-up: the profile starts once the first requests are done
	select {
	case <-work.warm:
	case <-ctx.Done():
		require.Fail(t, "cancelled during the warm-up")
	}

	file, err := os.Create(out)
	require.NoError(t, err)

	require.NoError(t, pprof.StartCPUProfile(file))
	close(work.profiling)

	select {
	case <-work.mid:
	case <-ctx.Done():
	}

	_, err = publish(ctx, pub, flt, fleet.Reload)
	require.NoError(t, err)

	served, err := rel.Refresh(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 2, served)

	wg.Wait()
	pprof.StopCPUProfile()
	require.NoError(t, file.Close())

	assert.Zero(t, work.failed.Load(), "requests that did not answer 200")
	assert.Greater(t, work.sent.Load(), work.end, "the budget was spent")
}
