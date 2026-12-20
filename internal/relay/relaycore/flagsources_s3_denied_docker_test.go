//go:build docker

package relaycore_test

import (
	"log/slog"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// probeAnswers are the answers of the three probes of the relay.
type probeAnswers struct {
	readyReason string
	readyState  string
	ready       int
	live        int
	started     int
}

func answersOf(harness *rig) probeAnswers {
	probes := corehttp.NewReadiness(harness.core)
	ready, body := probes.Ready()
	live, _ := probes.Live()
	started, _ := probes.Started()

	return probeAnswers{ready: ready, readyReason: body.Reason, readyState: body.State, live: live, started: started}
}

// The only flag source is an S3 bucket whose credentials are refused from the start: the relay is not ready
// (flag-source-unread), is live and has started, serves no flag set and names the source in its status; when the
// refusal ends, the next pass loads the flag set and the relay is ready (serving) and answers the flag.
func TestE2E_FlagSourceS3DeniedThenAcceptedReadiness(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		code string
	}{
		{name: "AccessDenied", code: "AccessDenied"},
		{name: "InvalidAccessKeyId", code: "InvalidAccessKeyId"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := gopherstack.Connect(t)
			bucket := srv.CreateBucket(t, "denied")

			srv.PutObject(t, bucket, "flags/a.yaml", flagsYAML(1))
			srv.PutObject(t, bucket, "flagsets/one.yaml", []byte(setFileOne))

			wire := gopherstack.StartDenyProxy(t, srv.Endpoint, tt.code)
			wire.Deny()

			accessKey, secretKey := gopherstack.DistinctCredentials(t)
			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			opts := secretOptions(map[string]string{"AK": accessKey, "SK": secretKey})
			deps, harness := newDeps(t, opts)
			deps.Logger = logger

			doc := s3Doc(&gopherstack.Server{Endpoint: wire.URL}, bucket, "",
				quietTail("    - {connection: src, prefix: flagsets/}\n", ""))

			harness.start(t, parse(t, doc, opts), deps)

			status := unreadStatus(t, harness)
			assert.False(t, status.Ready)
			require.Len(t, status.Incomplete, 1)
			assert.Equal(t, "src/flagsets/", status.Incomplete[0].Source)
			assert.Equal(t, "unavailable", status.Incomplete[0].Reason)
			assert.Equal(t, "the last pass of the place failed", status.Incomplete[0].Detail)
			assert.NotContains(t, status.Incomplete[0].Detail, secretKey)

			assert.Equal(t, probeAnswers{
				ready: http.StatusServiceUnavailable, readyReason: corehttp.ReasonFlagSourceUnread,
				live: http.StatusOK, started: http.StatusOK,
			}, answersOf(harness), "while the refusal lasts")

			_, route := harness.value("key-one")
			assert.NotEqual(t, flagruntime.RouteFlagSet, route, "no flag set is served while the source is refused")

			wire.Allow()
			harness.poll(t)
			harness.awaitFirstPull(t)

			assert.Equal(t, probeAnswers{
				ready: http.StatusOK, readyState: corehttp.ReadyServing, live: http.StatusOK, started: http.StatusOK,
			}, answersOf(harness), "after the refusal ended")

			got, route := harness.value("key-one")
			assert.Equal(t, flagruntime.RouteFlagSet, route)
			assert.EqualValues(t, 1, got)

			assert.NotZero(t, logs.Len(), "the core logged nothing: the check would pass for nothing")
			gopherstack.AssertNoCredentialIn(t, logs.Dump(), "the log", accessKey, secretKey)
		})
	}
}

// The only flag source is refused for ever: the start ends at startTimeout with the start error, and the readiness
// stays 503 (flag-source-unread) the whole time and after the end; it is never 200.
func TestE2E_FlagSourceS3DeniedNeverAcceptedFailsTheStart(t *testing.T) {
	t.Parallel()

	srv := gopherstack.Connect(t)
	bucket := srv.CreateBucket(t, "denied-never")

	srv.PutObject(t, bucket, "flags/a.yaml", flagsYAML(1))
	srv.PutObject(t, bucket, "flagsets/one.yaml", []byte(setFileOne))

	wire := gopherstack.StartDenyProxy(t, srv.Endpoint, "AccessDenied")
	wire.Deny()

	accessKey, secretKey := gopherstack.DistinctCredentials(t)
	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	opts := secretOptions(map[string]string{"AK": accessKey, "SK": secretKey})
	deps, harness := newDeps(t, opts)
	deps.Logger = logger

	doc := strings.Replace(
		s3Doc(&gopherstack.Server{Endpoint: wire.URL}, bucket, "",
			quietTail("    - {connection: src, prefix: flagsets/}\n", "")),
		"version: 2\n", "version: 2\nstartTimeout: 3s\n", 1,
	)

	harness.start(t, parse(t, doc, opts), deps)

	want := probeAnswers{
		ready: http.StatusServiceUnavailable, readyReason: corehttp.ReasonFlagSourceUnread,
		live: http.StatusOK, started: http.StatusOK,
	}

	_ = unreadStatus(t, harness)

	assert.Equal(t, want, answersOf(harness), "while the start waits")

	runErr := awaitStartFailure(t, harness)

	assert.Contains(t, runErr.Error(), "src")
	assert.NotContains(t, runErr.Error(), secretKey)
	gopherstack.AssertNoCredentialIn(t, runErr.Error(), "the start error", accessKey, secretKey)
	assert.NotZero(t, logs.Len(), "the core logged nothing: the check would pass for nothing")
	gopherstack.AssertNoCredentialIn(t, logs.Dump(), "the log", accessKey, secretKey)
	assert.Equal(t, http.StatusServiceUnavailable, answersOf(harness).ready, "the ready probe is never 200")
}
