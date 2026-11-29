package relaycore_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/ffcontext"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

const (
	httpControlPath = "/control/"
	segsName        = "people"
	apiKeyOne       = "key-one"
	setOneName      = "one"
	flagBeta        = "f"
)

// httpHit is one request that reached the object server.
type httpHit struct {
	path        string
	conditional bool
	status      int
}

// objectServer is a file server of the test: objects in memory with an ETag, conditional requests, and a switch that
// makes it fail. It records every request.
type objectServer struct {
	files map[string][]byte
	// wantAuth is the Authorization header every request must carry; empty means none is required.
	wantAuth string
	hits     []httpHit
	mu       sync.Mutex
	down     bool
}

func (o *objectServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	o.mu.Lock()
	defer o.mu.Unlock()

	key := strings.TrimPrefix(r.URL.Path, httpControlPath)
	data, found := o.files[key]
	sum := sha256.Sum256(data)
	tag := `"` + hex.EncodeToString(sum[:]) + `"`
	hit := httpHit{path: key, conditional: r.Header.Get("If-None-Match") != ""}

	switch {
	case o.wantAuth != "" && r.Header.Get("Authorization") != o.wantAuth:
		hit.status = http.StatusUnauthorized
	case o.down:
		hit.status = http.StatusServiceUnavailable
	case !found:
		hit.status = http.StatusNotFound
	case r.Header.Get("If-None-Match") == tag:
		hit.status = http.StatusNotModified
	default:
		hit.status = http.StatusOK
	}

	o.hits = append(o.hits, hit)

	w.Header().Set("ETag", tag)

	if hit.status == http.StatusOK {
		_, _ = w.Write(data)

		return
	}

	w.WriteHeader(hit.status)
}

func (o *objectServer) put(key string, data []byte) {
	o.mu.Lock()
	defer o.mu.Unlock()

	o.files[key] = append([]byte(nil), data...)
}

func (o *objectServer) goDown() {
	o.mu.Lock()
	defer o.mu.Unlock()

	o.down = true
}

func (o *objectServer) take() []httpHit {
	o.mu.Lock()
	defer o.mu.Unlock()

	out := o.hits
	o.hits = nil

	return out
}

func startObjectServer(t *testing.T) (*objectServer, string) {
	t.Helper()

	objects := &objectServer{files: map[string][]byte{}}
	srv := httptest.NewServer(objects)
	t.Cleanup(srv.Close)

	return objects, srv.URL + strings.TrimSuffix(httpControlPath, "/")
}

func httpDoc(base string) string {
	return "version: 2\nconnections:\n  " + connName + ": {type: http, url: \"" + base + "\"}\n" +
		controlDoc(connName, "")
}

const (
	e2eToken    = "Bearer e2e-CANARY-token"
	tokenEnvVar = "CONTROL_TOKEN"
)

// httpAuthDoc is httpDoc with a header taken from the environment.
func httpAuthDoc(base string) string {
	return "version: 2\nconnections:\n  " + connName + ": {type: http, url: \"" + base +
		"\", headers: {Authorization: {fromEnv: " + tokenEnvVar + "}}}\n" + controlDoc(connName, "")
}

// The scenario of every store, on an HTTP server: flags and flag sets change, and one poll later the evaluation
// follows. The server then goes away and the relay keeps serving what it has.
func TestE2E_HTTPStore(t *testing.T) {
	t.Parallel()

	objects, base := startObjectServer(t)

	runScenario(t, &storeFixture{
		put: objects.put, down: objects.goDown, doc: httpDoc(base), env: map[string]string{},
	}, nil)
}

const segmentFlags = `f:
  variations:
    on: 1
    off: 0
  targeting:
    - name: beta
      query: targetingKey in segment("beta")
      variation: "on"
  defaultRule:
    variation: "off"
`

func segmentsDoc(members string) []byte {
	return []byte(
		"apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: beta\n    members: [" + members + "]\n",
	)
}

// TestE2E_HTTPStore_SegmentsFlagsAndSets: a segment definition, a flag file and a flag set, each changed on the HTTP
// server, are live one poll later, and a quiet poll costs one conditional request for the manifest, whatever the
// number of flag sets.
func TestE2E_HTTPStore_SegmentsFlagsAndSets(t *testing.T) {
	t.Parallel()

	objects, base := startObjectServer(t)
	objects.wantAuth = e2eToken
	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{hookEnv: hookURL, tokenEnvVar: e2eToken})

	pub := &publication{
		t: t, put: objects.put,
		flags:    map[string][]byte{objA: []byte(segmentFlags), objB: flagsYAML(2)},
		segments: map[string][]byte{segsName: segmentsDoc("alice")},
		sets: []controlplane.FlagSet{
			{
				Name:           setOneName,
				Sources:        []string{objA},
				SegmentSources: []string{segsName},
				APIKeys:        []string{apiKeyOne},
			},
			{Name: "two", Sources: []string{objB}, APIKeys: []string{"key-two"}},
		},
	}
	pub.publish()

	deps, harness := newDeps(t, opts)
	harness.start(t, parse(t, httpAuthDoc(base), opts), deps)
	harness.settle(t)
	harness.awaitGeneration(t, 1)

	evaluate := func(user string) any {
		set, route := harness.core.Holder().Load().Route(apiKeyOne)
		require.NotNil(t, set, "route %v", route)

		res, _ := harness.core.Evaluator().
			RawVariation(context.Background(), set, flagBeta, ffcontext.NewEvaluationContext(user), nil)

		return res.Value
	}

	assert.EqualValues(t, 1, evaluate("alice"), "a member of the segment")
	assert.EqualValues(t, 0, evaluate("bob"), "not a member")

	// a changed segment definition: bob joins
	pub.segments[segsName] = segmentsDoc("alice, bob")
	pub.publish()
	harness.poll(t)
	harness.awaitGeneration(t, 2)

	assert.EqualValues(t, 1, evaluate("bob"), "the new member is served after one poll")

	// a changed flag file: the flag now serves another value to the members
	pub.flags[objA] = []byte(strings.Replace(segmentFlags, "on: 1", "on: 7", 1))
	pub.publish()
	harness.poll(t)
	harness.awaitGeneration(t, 3)

	assert.EqualValues(t, 7, evaluate("alice"))
	assert.EqualValues(t, 0, evaluate("carol"))

	// a new flag set
	pub.sets = append(pub.sets, controlplane.FlagSet{
		Name: "three", Sources: []string{objB}, APIKeys: []string{"key-three"},
	}, controlplane.FlagSet{Name: "four", Sources: []string{objB}, APIKeys: []string{"key-four"}})
	pub.publish()
	harness.poll(t)
	harness.awaitGeneration(t, 4)

	_, route := harness.value("key-three")
	assert.Equal(t, flagruntime.RouteFlagSet, route)

	// four flag sets, three flag objects: a quiet poll is one conditional request for the manifest, answered with 304
	objects.take()
	harness.poll(t)

	assert.Equal(t, []httpHit{{path: manifestKey, conditional: true, status: http.StatusNotModified}}, objects.take())

	// the server goes away: the relay keeps serving, and what it reports holds neither the address nor the header
	objects.goDown()
	harness.poll(t)

	assert.EqualValues(t, 7, evaluate("alice"), "the last good flag is still served")

	status := fmt.Sprintf("%+v", harness.core.Status())

	assert.Contains(t, status, manifestreader.ReasonError)
	assert.NotContains(t, status, "CANARY")
	assert.NotContains(t, status, base)
}
