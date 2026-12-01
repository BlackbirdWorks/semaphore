//go:build docker

package relaycore_test

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	prom "github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

const s3RequestsSeries = "semaphore_s3_requests_total"

// s3Requests scrapes the metrics endpoint and returns the count of one series of the S3 request metric, by its labels
// (for example `connection="src",operation="get",result="ok"`).
func s3Requests(t *testing.T, handler http.Handler, labels string) float64 {
	t.Helper()

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", http.NoBody))
	require.Equal(t, http.StatusOK, rec.Code)

	prefix := s3RequestsSeries + "{" + labels + "} "

	for line := range strings.SplitSeq(rec.Body.String(), "\n") {
		if value, found := strings.CutPrefix(line, prefix); found {
			count, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
			require.NoError(t, err)

			return count
		}
	}

	return 0
}

// The requests of the S3 clients of the flag sources are counted in semaphore_s3_requests_total{connection,operation,
// result}, one for every attempt, and the series is on the metrics endpoint of the relay.
func TestE2E_FlagSourcesS3RequestsMetric(t *testing.T) {
	t.Parallel()

	srv := gopherstack.Connect(t)
	bucket := srv.CreateBucket(t, "relaycore-metric")

	srv.PutObject(t, bucket, "flags/a.yaml", flagsYAML(1))
	srv.PutObject(t, bucket, "flagsets/one.yaml", []byte(setFileOne))

	hookURL, _ := hookServer(t)
	env := map[string]string{"AK": gopherstack.AccessKey, "SK": gopherstack.SecretKey, hookEnv: hookURL}
	opts := secretOptions(env)
	doc := s3Doc(srv, bucket, "", flagTail("    - {connection: src, prefix: flagsets/}\n", ""))

	deps, harness := newDeps(t, opts)
	registry := prom.NewRegistry()
	deps.Registerer = registry

	harness.start(t, parse(t, doc, opts), deps)
	harness.settle(t)
	harness.awaitGeneration(t, 1)

	handler := promhttp.HandlerFor(registry, promhttp.HandlerOpts{})

	const (
		listOK = `connection="src",operation="list",result="ok"`
		getOK  = `connection="src",operation="get",result="ok"`
	)

	// the cold start listed the source and read the flag set file and the flag file
	assert.InDelta(t, 1, s3Requests(t, handler, listOK), 0)
	assert.InDelta(t, 2, s3Requests(t, handler, getOK), 0)

	// a pass over files that did not change lists again and reads nothing
	harness.poll(t)

	assert.InDelta(t, 2, s3Requests(t, handler, listOK), 0)
	assert.InDelta(t, 2, s3Requests(t, handler, getOK), 0)
}
