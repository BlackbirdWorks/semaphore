//go:build docker

package corehttp_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	jsonv2 "encoding/json/v2"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	testcontainerredis "github.com/testcontainers/testcontainers-go/modules/redis"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/valkey-io/valkey-go"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/valkeystore"
)

const (
	valkeyImage = "docker.io/valkey/valkey:9-alpine"
	eventually  = 8 * time.Second
	poll        = 25 * time.Millisecond

	valkeySegDoc = segHeaderYAML + "  - name: beta\n    members: [alice]\n" +
		"  - name: audience\n    connection: audiences\n    mode: lookup\n    key: aud\n" +
		"    lru: {hold: false}\n    version: {key: aud-version, interval: 100ms}\n"
	valkeySegDocMoved = segHeaderYAML + "  - name: beta\n    members: [alice]\n" +
		"  - name: audience\n    connection: audiences\n    mode: lookup\n    key: aud-moved\n" +
		"    lru: {hold: false}\n    version: {key: aud-version, interval: 100ms}\n"

	// The clock of this package is frozen: no breaker (its cooldown is read from the clock) and cached answers that
	// never expire, so only the version key can change an answer.
	resolverSection = "segments:\n  resolver:\n    callTimeout: 1s\n    default: {noBreaker: true}\n"
)

// outage is a TCP forwarder between the relay and the store, with a listener that is open from the start: setDown
// cuts the connections and refuses the new ones, which is a store that went away, and setDown(false) is the store
// back at the same address.
type outage struct {
	conns    map[net.Conn]struct{}
	listener net.Listener
	target   string
	wg       sync.WaitGroup
	mu       sync.Mutex
	down     bool
}

func newOutage(tb testing.TB, target string) *outage {
	tb.Helper()

	listener, err := (&net.ListenConfig{}).Listen(tb.Context(), "tcp", "127.0.0.1:0")
	require.NoError(tb, err)

	out := &outage{listener: listener, target: target, conns: map[net.Conn]struct{}{}}

	out.wg.Go(out.accept)
	tb.Cleanup(func() {
		_ = listener.Close()

		out.setDown(true)
		out.wg.Wait()
	})

	return out
}

func (o *outage) address() string { return o.listener.Addr().String() }

func (o *outage) track(conn net.Conn) bool {
	o.mu.Lock()
	defer o.mu.Unlock()

	if o.down {
		return false
	}

	o.conns[conn] = struct{}{}

	return true
}

func (o *outage) setDown(down bool) {
	o.mu.Lock()
	defer o.mu.Unlock()

	o.down = down

	if down {
		for conn := range o.conns {
			_ = conn.Close()
		}
	}
}

func (o *outage) accept() {
	for {
		client, err := o.listener.Accept()
		if err != nil {
			return
		}

		upstream, err := (&net.Dialer{Timeout: time.Second}).DialContext(context.Background(), "tcp", o.target)
		if err != nil || !o.track(client) || !o.track(upstream) {
			_ = client.Close()

			if upstream != nil {
				_ = upstream.Close()
			}

			continue
		}

		o.wg.Go(func() {
			_, _ = io.Copy(upstream, client)
			_ = upstream.Close()
		})
		o.wg.Go(func() {
			_, _ = io.Copy(client, upstream)
			_ = client.Close()
		})
	}
}

func startValkey(tb testing.TB) *valkeyStore {
	tb.Helper()

	container, err := testcontainerredis.Run(tb.Context(), valkeyImage)
	testcontainers.CleanupContainer(tb, container)
	require.NoError(tb, err)

	address, err := container.Endpoint(tb.Context(), "")
	require.NoError(tb, err)

	client, err := valkey.NewClient(valkey.ClientOption{InitAddress: []string{address}})
	require.NoError(tb, err)
	tb.Cleanup(client.Close)

	return &valkeyStore{client: client, address: address}
}

// valkeyStore is a real store and a client of it that writes the members and the version keys.
type valkeyStore struct {
	client  valkey.Client
	address string
}

func (s *valkeyStore) add(tb testing.TB, key, member string) {
	tb.Helper()

	require.NoError(tb, s.client.Do(tb.Context(), s.client.B().Sadd().Key(key).Member(member).Build()).Error())
}

func (s *valkeyStore) setVersion(tb testing.TB, value string) {
	tb.Helper()

	require.NoError(tb, s.client.Do(tb.Context(), s.client.B().Set().Key("aud-version").Value(value).Build()).Error())
}

func valkeyRig(tb testing.TB, address string) *v2 {
	tb.Helper()

	return segmentRigTraced(tb, kindValkey, address, nil)
}

// segmentRigTraced is [valkeyRig] for a store of the kind (redis or valkey: both speak to the same server), with the
// tracer provider of the relay (nil: no tracing).
func segmentRigTraced(tb testing.TB, kind, address string, tracer *sdktrace.TracerProvider) *v2 {
	tb.Helper()

	single, connect := "", "1s"
	if kind == kindValkey {
		single, connect = "forceSingleClient: true, ", "500ms"
	}

	rig := newV2With(tb, &v2Options{
		tracer: tracer,
		connections: "  audiences: {type: " + kind + ", addresses: [\"" + address + "\"], " + single +
			"lookupTimeout: 300ms, timeouts: {connect: " + connect + "}}\n",
		extra: resolverSection, cold: true,
	})
	rig.flags[dynFlagsObject] = []byte(dynFlagsYAML)
	rig.segments = map[string][]byte{segObjectName: []byte(valkeySegDoc)}
	rig.sets = valkeyRigSets()

	rig.publish(tb)
	rig.poll(tb)

	return rig
}

func valkeyRigSets() []flagspec.FlagSet {
	return []flagspec.FlagSet{{
		Name: setName, Sources: []string{flagsObject, dynFlagsObject}, SegmentSources: []string{segObjectName},
		APIKeys: []string{tenantKey},
	}}
}

// tryEval is an evaluation that reports failures as errors, for the loops that wait.
func tryEval(rig *v2, flag, key string) (evalBody, error) {
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, rig.url+pathOFREPOne+flag,
		strings.NewReader(`{"context":{"targetingKey":"`+key+`"}}`))
	if err != nil {
		return evalBody{}, fmt.Errorf("request: %w", err)
	}

	req.Header.Set(xAPIKey, tenantKey)
	req.Header.Set(contentType, "application/json")

	resp, err := rig.client.Do(req)
	if err != nil {
		return evalBody{}, fmt.Errorf("evaluate: %w", err)
	}

	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return evalBody{}, fmt.Errorf("read: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		return evalBody{}, fmt.Errorf("status %d: %s: %w", resp.StatusCode, body, errNotOK)
	}

	var got evalBody

	err = jsonv2.Unmarshal(body, &got, jsonkit.Lenient())
	if err != nil {
		return got, fmt.Errorf("unmarshal: %w", err)
	}

	return got, nil
}

var errNotOK = errors.New("the status is not 200")

func awaitEval(t *testing.T, rig *v2, key string, want func(evalBody) bool, msg string) evalBody {
	t.Helper()

	var last atomic.Pointer[evalBody]

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		got, err := tryEval(rig, "dyn-flag", key)
		if !assert.NoError(collect, err, msg) {
			return
		}

		last.Store(&got)
		assert.True(
			collect,
			want(got),
			"%s: last answer %+v, resolver %+v",
			msg,
			got,
			rig.core.Status().Segments.Resolver,
		)
	}, eventually, poll, msg)

	return *last.Load()
}

func isMember(b evalBody) bool {
	return b.Value && b.Metadata[flagruntime.MetadataSegmentStatus] == nil
}

func isStoreError(b evalBody) bool {
	return !b.Value && b.Metadata[flagruntime.MetadataSegmentStatus] == "STORE_ERROR"
}

// A published dynamic segment is served from a real Valkey: members target through OFREP and the answer of a healthy
// store carries no status and no cacheable key; a change of the version key is seen before the cached answer would
// expire; a store that goes away answers not a member with STORE_ERROR, the relay stays ready and the other flags
// are unaffected; the store back recovers the segment.
func TestE2E_ValkeyDynamicSegmentLifecycle(t *testing.T) {
	t.Parallel()

	store := startValkey(t)
	proxy := newOutage(t, store.address)
	rig := valkeyRig(t, proxy.address())

	store.add(t, "aud", "alice")

	awaitEval(t, rig, "alice", isMember, "a member of the stored set is targeted")

	bob := awaitEval(t, rig, "bob", func(b evalBody) bool {
		return !b.Value && b.Metadata[flagruntime.MetadataSegmentStatus] == nil
	}, "a value that is not in the set is not a member, with a healthy status")
	assert.NotContains(t, bob.Metadata, flagruntime.MetadataCacheable)
	assertNotCacheable(t, rig)

	// bob was cached as not a member for 30s: only the version key can make him one before that
	store.add(t, "aud", "bob")
	store.setVersion(t, "2")

	awaitEval(t, rig, "bob", isMember, "a version bump invalidates the cached answer")

	// the store goes away: a value that was never asked has no cached answer
	proxy.setDown(true)

	awaitEval(t, rig, "carol", isStoreError, "a store that is gone answers STORE_ERROR")
	rig.wantProbe(t, "/readyz", http.StatusOK, bodyServing)

	static := evalOFREP(t, rig, "static-flag", "alice")
	assert.True(t, static.Value, "the flags that use no dynamic segment are unaffected")
	assert.NotContains(t, static.Metadata, flagruntime.MetadataSegmentStatus)

	cfg := infoOf(t, rig)
	require.Len(t, cfg.SegmentStores, 1)

	counts, _ := segmentsInfo(t, cfg)
	assert.Equal(t, 1, counts.DynamicStates.StoreError)

	// the store is back
	proxy.setDown(false)

	awaitEval(t, rig, "dave", func(b evalBody) bool {
		return !b.Value && b.Metadata[flagruntime.MetadataSegmentStatus] == nil
	}, "the segment recovers when the store is back")

	cfg = infoOf(t, rig)
	assert.Equal(t, "connected", cfg.SegmentStores[0].State)
}

// underLoad runs workers that send request (true when the answer is right) while the test swaps the generation: swap
// sets the content of swap number i and the helper publishes it and waits for the engine to apply it. A request counts
// as overlapped when the generation of the engine, read before and after it, differs: it ran while a swap was handed
// over or applied. The swaps go on past the minimum until a request overlapped one, bounded by the test context.
func underLoad(t *testing.T, rig *v2, request func() bool, swap func(i int)) *loadResult {
	t.Helper()

	const (
		minSwaps = 5
		maxSwaps = 200
	)

	res := &loadResult{}
	stop := make(chan struct{})

	var (
		wg       sync.WaitGroup
		stopOnce sync.Once
	)

	// idempotent: it runs before the final assertions, and from the cleanup when a fatal assertion ends the test early
	stopWorkers := func() {
		stopOnce.Do(func() { close(stop) })
		wg.Wait()
	}

	t.Cleanup(stopWorkers)

	generations := func() [2]uint64 {
		source := rig.core.Status().Source

		return [2]uint64{source.LastGeneration, source.Round.Generation}
	}

	for range 4 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}

				before := generations()
				ok := request()
				after := generations()

				res.requests.Add(1)

				if !ok {
					res.failures.Add(1)
				}

				if before != after {
					res.overlapped.Add(1)
				}
			}
		})
	}

	for i := 0; i < minSwaps || (res.overlapped.Load() == 0 && i < maxSwaps && t.Context().Err() == nil); i++ {
		swap(i)
		rig.publish(t)
		rig.poll(t)
	}

	stopWorkers()

	return res
}

// loadResult counts the requests of underLoad: all of them, the wrong ones, and those that ran during a swap.
type loadResult struct {
	requests, failures, overlapped atomic.Int64
}

// A reload that changes the definition swaps the generation atomically: under concurrent load no request fails and
// the member of both generations is a member throughout.
func TestE2E_ValkeyReloadUnderLoad(t *testing.T) {
	t.Parallel()

	store := startValkey(t)
	rig := valkeyRig(t, store.address)

	for _, key := range []string{"aud", "aud-moved"} {
		store.add(t, key, "alice")
	}

	awaitEval(t, rig, "alice", isMember, "the segment serves before the load starts")

	load := underLoad(t, rig, func() bool {
		got, err := tryEval(rig, "dyn-flag", "alice")

		return err == nil && isMember(got)
	}, func(i int) {
		doc := valkeySegDoc
		if i%2 == 0 {
			doc = valkeySegDocMoved
		}

		rig.segments[segObjectName] = []byte(doc)
	})

	assert.Positive(t, load.requests.Load(), "the load ran")
	assert.Positive(t, load.overlapped.Load(), "a request ran while a swap was applied")
	assert.Zero(t, load.failures.Load(), "no request failed or lost its member across the swaps")
}

// A definition with no mode key is a snapshot segment.
const snapshotSegDoc = segHeaderYAML + "  - name: beta\n    members: [alice]\n" +
	"  - name: audience\n    connection: audiences\n    key: aud\n" +
	"    version: {key: aud-version, interval: 100ms}\n"

func (s *valkeyStore) del(tb testing.TB, key string) {
	tb.Helper()

	require.NoError(tb, s.client.Do(tb.Context(), s.client.B().Del().Key(key).Build()).Error())
}

func isNotMemberHealthy(b evalBody) bool {
	return !b.Value && b.Metadata[flagruntime.MetadataSegmentStatus] == nil
}

func isStale(b evalBody) bool {
	return b.Value && b.Metadata[flagruntime.MetadataSegmentStatus] == "STALE"
}

func snapshotRig(tb testing.TB, address string) *v2 {
	tb.Helper()

	rig := newV2With(tb, &v2Options{
		connections: "  audiences: {type: valkey, addresses: [\"" + address + "\"], forceSingleClient: true, " +
			"lookupTimeout: 300ms, timeouts: {connect: 500ms}}\n",
		extra: resolverSection, cold: true,
	})
	rig.flags[dynFlagsObject] = []byte(dynFlagsYAML)
	rig.segments = map[string][]byte{segObjectName: []byte(snapshotSegDoc)}
	rig.sets = valkeyRigSets()

	rig.publish(tb)
	rig.poll(tb)

	return rig
}

// A snapshot segment (no mode written) is served from a real Valkey: a change of the set and its version is targeted
// within a refresh interval with no store call on the request path; a store that goes away keeps answering from the
// held set with STALE while the relay stays ready; the store back is healthy again; a deleted set is not a member.
func TestE2E_ValkeySnapshotSegmentLifecycle(t *testing.T) {
	t.Parallel()

	store := startValkey(t)
	proxy := newOutage(t, store.address)
	rig := snapshotRig(t, proxy.address())

	awaitEval(t, rig, "alice", isNotMemberHealthy, "a set that is not in the store has no member")

	store.add(t, "aud", "alice")
	store.setVersion(t, "1")

	awaitEval(t, rig, "alice", isMember, "a member of the stored set is targeted after a refresh")
	assertNotCacheable(t, rig)

	calls := rig.core.Status().Segments.Resolver.Calls

	for range 20 {
		got := evalOFREP(t, rig, "dyn-flag", "alice")
		assert.True(t, isMember(got))
	}

	assert.Equal(t, calls, rig.core.Status().Segments.Resolver.Calls, "no store call on the request path")

	snapshots := infoOf(t, rig).SegmentBindings
	require.NotNil(t, snapshots)
	require.Len(t, snapshots.Snapshots, 1)
	assert.Equal(t, 1, snapshots.Snapshots[0].Loaded)
	assert.Equal(t, 1, snapshots.Snapshots[0].Members)

	proxy.setDown(true)

	awaitEval(t, rig, "alice", isStale, "the held set keeps answering with STALE when the store is gone")
	rig.awaitReady(t)

	proxy.setDown(false)

	awaitEval(t, rig, "alice", isMember, "the store back is healthy again")

	store.del(t, "aud")
	store.setVersion(t, "2")

	awaitEval(t, rig, "alice", isNotMemberHealthy, "a deleted set is not a member")
}

// A reload that changes only the flags keeps the binding and its held set: under concurrent load no request fails and
// the member stays a member throughout.
func TestE2E_ValkeySnapshotReloadUnderLoad(t *testing.T) {
	t.Parallel()

	store := startValkey(t)
	rig := snapshotRig(t, store.address)

	store.add(t, "aud", "alice")
	store.setVersion(t, "1")

	awaitEval(t, rig, "alice", isMember, "the segment serves before the load starts")

	load := underLoad(t, rig, func() bool {
		got, err := tryEval(rig, "dyn-flag", "alice")
		_, otherErr := tryEval(rig, "static-flag", "alice")

		return err == nil && otherErr == nil && isMember(got)
	}, func(i int) {
		rig.flags[dynFlagsObject] = []byte(
			dynFlagsYAML + "extra-" + letter(i) +
				":\n  variations: {on: true, off: false}\n  defaultRule: {name: default, variation: on}\n",
		)
	})

	assert.Positive(t, load.requests.Load(), "the load ran")
	assert.Positive(t, load.overlapped.Load(), "a request ran while a swap was applied")
	assert.Zero(t, load.failures.Load(), "no request failed or lost its member across the swaps")
	assert.Equal(t, 1, infoOf(t, rig).SegmentBindings.Live, "the reloads kept the one binding")
}

// Publishing a changed segments object (here a static segment of it) swaps the generation at once: the snapshot segment
// that did not change keeps its held set, so under concurrent load no evaluation of it loses targeting.
func TestE2E_ValkeySnapshotObjectChangeUnderLoad(t *testing.T) {
	t.Parallel()

	store := startValkey(t)
	rig := snapshotRig(t, store.address)

	store.add(t, "aud", "alice")
	store.setVersion(t, "1")

	awaitEval(t, rig, "alice", isMember, "the segment serves before the load starts")

	load := underLoad(t, rig, func() bool {
		got, err := tryEval(rig, "dyn-flag", "alice")

		return err == nil && isMember(got)
	}, func(i int) {
		rig.segments[segObjectName] = []byte(
			snapshotSegDoc + "  - name: extra-" + letter(i) +
				"\n    members: [alice]\n",
		)
	})

	assert.Positive(t, load.requests.Load(), "the load ran")
	assert.Positive(t, load.overlapped.Load(), "a request ran while a swap was applied")
	assert.Zero(t, load.failures.Load(), "an unchanged snapshot segment answered from its held set across the swaps")
}

const (
	keychangeVersion = "    version: {key: aud-version, interval: 100ms}\n"
	snapshotSegMoved = segHeaderYAML + "  - name: beta\n    members: [alice]\n" +
		"  - name: audience\n    connection: audiences\n    key: aud-v2\n" + keychangeVersion
)

func gzipText(tb testing.TB, text string) []byte {
	tb.Helper()

	var buf bytes.Buffer

	zw := gzip.NewWriter(&buf)
	_, err := zw.Write([]byte(text))
	require.NoError(tb, err)
	require.NoError(tb, zw.Close())

	return buf.Bytes()
}

// Publishing the definition with another key replaces the segment: no version bump, no version key written. The new
// list answers after the reload, and the old one no longer does. A snapshot segment pulls the new set at once, and a
// lookup segment does not serve the answers that it cached for the old key.
func TestE2E_SegmentKeyChangeServesTheNewList(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		old   string
		moved string
	}{
		{name: "snapshot", old: snapshotSegDoc, moved: snapshotSegMoved},
		{name: "lookup", old: valkeySegDoc, moved: valkeySegDocMoved},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := startValkey(t)
			rig := valkeyRig(t, store.address)

			store.add(t, "aud", "alice")
			store.add(t, "aud-v2", "bob")
			store.add(t, "aud-moved", "bob")
			store.setVersion(t, "1")

			rig.segments[segObjectName] = []byte(tt.old)
			rig.publish(t)
			rig.poll(t)

			awaitEval(t, rig, "alice", isMember, "a member of the old list is targeted (and cached)")
			awaitEval(t, rig, "bob", isNotMemberHealthy, "a member of the new list only is not (and cached)")

			rig.segments[segObjectName] = []byte(tt.moved)
			rig.publish(t)
			rig.poll(t)

			awaitEval(t, rig, "bob", isMember, "a member of the new list is targeted after the reload")
			awaitEval(t, rig, "alice", isNotMemberHealthy, "a member of the old list only is not")
		})
	}
}

// The flags of the ACL test: one for each feature of the stores that needs its own commands.
const (
	kindValkey    = "valkey"
	kindRedis     = "redis"
	cmdExists     = "+exists"
	cmdGet        = "+get"
	cmdHmget      = "+hmget"
	aclMember     = "alice"
	cmdMulti      = "+multi"
	cmdExec       = "+exec"
	cmdSmismember = "+smismember"
	cmdSscan      = "+sscan"
	cmdScard      = "+scard"
	flagUnknown   = "f-unknown"
	flagSnap      = "f-snap"
	flagMeta      = "f-meta"
	flagSet       = "f-set"
	flagKeys      = "f-keys"
)

const aclFlagsYAML = `
f-set:
  variations: {on: true, off: false}
  targeting:
    - {name: m, query: 'targetingKey in segment("aset")', variation: on}
  defaultRule: {name: default, variation: off}
f-keys:
  variations: {on: true, off: false}
  targeting:
    - {name: m, query: 'targetingKey in segment("akeys")', variation: on}
  defaultRule: {name: default, variation: off}
f-unknown:
  variations: {on: true, off: false}
  targeting:
    - {name: m, query: 'targetingKey in segment("aunknown")', variation: on}
  defaultRule: {name: default, variation: off}
f-snap:
  variations: {on: true, off: false}
  targeting:
    - {name: m, query: 'targetingKey in segment("asnap")', variation: on}
  defaultRule: {name: default, variation: off}
f-meta:
  variations: {on: true, off: false}
  targeting:
    - {name: m, query: 'targetingKey in segment("ameta")', variation: on}
  defaultRule: {name: default, variation: off}
`

// aclSegmentsYAML has one segment for each feature: a set that is asked (lookup), keys that are asked, a set whose
// missing key is unknown (the existence check, a transaction for valkey), and a set that is pulled (snapshot).
const aclSegmentsYAML = segHeaderYAML +
	"  - name: aset\n    connection: acl\n    mode: lookup\n    key: aud\n" +
	"  - name: akeys\n    connection: acl\n    mode: lookup\n    layout: keys\n    key: \"staff:\"\n" +
	"  - name: aunknown\n    connection: acl\n    mode: lookup\n    key: aud\n    missingKey: unknown\n" +
	"  - name: asnap\n    connection: acl\n    key: snap\n    version: {key: snap-version, interval: 100ms}\n" +
	"  - name: ameta\n    connection: acl\n    key: meta-set\n"

// aclCase is a kind of store, the commands of its documented read-only ACL line, and what each of them is needed for.
type aclCase struct {
	// needed maps a command of the line to the flags that stop working without it.
	needed map[string][]string
	kind   string
	// line is the documented ACL line: the commands, in the form of ACL SETUSER.
	line []string
}

func aclCases() []aclCase {
	return []aclCase{
		{
			kind: kindValkey,
			line: []string{"+hello", cmdSmismember, cmdExists, cmdSscan, cmdGet, cmdScard, cmdHmget, cmdMulti, cmdExec},
			needed: map[string][]string{
				// not needed: without HELLO the client opens the connection with AUTH (RESP2) and every feature works
				"+hello":      {},
				cmdSmismember: {flagSet, flagUnknown},
				cmdExists:     {flagKeys, flagUnknown},
				cmdSscan:      {flagSnap},
				cmdGet:        {flagSnap},
				// not needed: without it the relay cannot count a set to hold it (the `lru` hold), logs the failure (again
				// when the errors of two held segments alternate) and looks ids up one at a time: every answer is the
				// same
				cmdScard: {},
				// not needed: without it the relay follows no SDK metadata, logs one warning, and every snapshot set is
				// read as it was before the feature (checked in the test)
				cmdHmget: {},
				// not needed: without them the connection (atomic unset) sends the lookups without a transaction and
				// logs one warning
				cmdMulti: {},
				cmdExec:  {},
			},
		},
		{
			kind: kindRedis,
			line: []string{cmdSmismember, cmdExists, cmdSscan, cmdGet, cmdMulti, cmdExec},
			needed: map[string][]string{
				cmdSmismember: {flagSet, flagUnknown},
				cmdExists:     {flagKeys, flagUnknown},
				cmdSscan:      {flagSnap},
				cmdGet:        {flagSnap},
				cmdMulti:      {flagUnknown},
				cmdExec:       {flagUnknown},
			},
		},
	}
}

func aclRig(t *testing.T, store *valkeyStore, kind, user, password string) *v2 {
	t.Helper()

	file := filepath.Join(t.TempDir(), "password")
	require.NoError(t, os.WriteFile(file, []byte(password+"\n"), 0o600))

	conn := "  acl: {type: " + kind + ", addresses: [\"" + store.address + "\"], username: " + user +
		", password: {fromFile: " + file + "}, lookupTimeout: 300ms, timeouts: {connect: 1s}"
	if kind == kindValkey {
		conn += ", forceSingleClient: true"
	}

	conn += "}\n"

	rig := newV2With(
		t,
		&v2Options{
			connections: conn,
			extra:       resolverSection,
			cold:        true,
			secrets:     bootstrap.LoadOptions{ReadFile: os.ReadFile},
		},
	)
	rig.flags[dynFlagsObject] = []byte(aclFlagsYAML)
	rig.segments = map[string][]byte{segObjectName: []byte(aclSegmentsYAML)}
	rig.sets = []flagspec.FlagSet{{
		Name: setName, Sources: []string{flagsObject, dynFlagsObject}, SegmentSources: []string{segObjectName},
		APIKeys: []string{tenantKey},
	}}

	rig.publish(t)
	rig.poll(t)

	return rig
}

// awaitFlag waits until the member of a flag is a member (healthy) or answers STORE_ERROR.
func awaitFlag(t *testing.T, rig *v2, flag string, wantMember bool, msg string) {
	t.Helper()

	// A member is certain whatever the existence check says (a SMISMEMBER hit is a member), so a store that refuses
	// EXISTS still answers for alice: the denied case asks about a value that is in no set, which needs every command.
	who := aclMember
	if !wantMember {
		who = "mallory"
	}

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		got, err := tryEval(rig, flag, who)
		if !assert.NoError(collect, err, msg) {
			return
		}

		if wantMember {
			assert.True(collect, isMember(got), "%s: %+v", msg, got)
		} else {
			assert.True(collect, isStoreError(got), "%s: %+v", msg, got)
		}
	}, eventually, poll, msg)
}

// The documented read-only ACL line is enough and minimal: with it the relay serves every feature of the stores (the
// set and the keys layout, the existence check, the snapshot), and without any one command the feature that needs it
// answers STORE_ERROR while the relay stays ready. The user cannot write.
func TestE2E_ReadOnlyACLIsSufficientAndMinimal(t *testing.T) {
	t.Parallel()

	for _, acl := range aclCases() {
		t.Run(acl.kind, func(t *testing.T) {
			t.Parallel()

			store := startValkey(t)
			store.add(t, "aud", "alice")
			store.add(t, "snap", "alice")
			aclSeedMeta(t, store)

			for _, key := range []string{"snap-version", "staff:alice"} {
				require.NoError(
					t,
					store.client.Do(t.Context(), store.client.B().Set().Key(key).Value("1").Build()).Error(),
				)
			}

			// a failure names the commands that the store refused
			t.Cleanup(func() { logACLDenials(t, store) })

			t.Run("the line is on the page", func(t *testing.T) {
				t.Parallel()

				raw, err := os.ReadFile("../../../docs/configure-flags/segments-dynamic.md")
				require.NoError(t, err)

				assert.Contains(
					t,
					string(raw),
					"ACL SETUSER relay on ><password> ~* -@all "+strings.Join(acl.line, " "),
				)
			})

			t.Run("the line is sufficient", func(t *testing.T) {
				t.Parallel()

				grantACL(t, store, "relay", acl.line)

				rig := aclRig(t, store, acl.kind, "relay", "pw")

				for _, flag := range aclAllFlags() {
					awaitFlag(t, rig, flag, true, flag+" works with the documented line")
				}

				if acl.kind == kindValkey {
					awaitMetaSource(t, rig, segmentruntime.VersionFromSDK, "the line lets the relay follow the SDK")
					assert.Equal(
						t, segmentruntime.VersionFromSDK,
						rig.core.Status().Segments.Sets[setName].Lookups["aset"].VersionSource,
						"the line lets a lookup segment follow the SDK metadata too",
					)
				}

				rig.awaitReady(t)

				// the start-up probe (Init) ran through the connection: it sends PING, which the documented line does not
				// grant, and the relay goes on with the commands that it does
				require.EventuallyWithT(t, func(collect *assert.CollectT) {
					assert.Contains(collect, aclDenied(t.Context(), store), "ping", "Init ran at the start")
				}, 10*time.Second, 50*time.Millisecond)

				assertRelayCannotWrite(t, store)
			})

			for _, removed := range acl.line {
				t.Run("without "+removed, func(t *testing.T) {
					t.Parallel()

					runWithoutCommand(t, store, &acl, removed)
				})
			}
		})
	}
}

func aclAllFlags() []string { return []string{flagSet, flagKeys, flagUnknown, flagSnap, flagMeta} }

// aclSeedMeta writes the members of the segment that follows the SDK metadata through the real writer of the SDK, so
// that the metadata is there.
func aclSeedMeta(t *testing.T, store *valkeyStore) {
	t.Helper()

	backend, err := valkeystore.New(store.client)
	require.NoError(t, err)

	writer, err := segments.New(backend, []segments.Definition{
		{Name: "ameta", Key: "meta-set", Mode: segments.ModeSnapshot},
	})
	require.NoError(t, err)

	_, err = writer.Set(t.Context(), "ameta", []string{aclMember})
	require.NoError(t, err)
}

// awaitMetaSource waits until the status says where the version of the segment ameta comes from.
func awaitMetaSource(t *testing.T, rig *v2, want segmentruntime.VersionSource, msg string) {
	t.Helper()

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		got := rig.core.Status().Segments.Sets[setName].Snapshots["ameta"].VersionSource
		assert.Equal(collect, want, got, msg)
	}, eventually, poll, msg)
}

// logACLDenials logs what the store refused when the test failed.
func aclDenied(ctx context.Context, store *valkeyStore) []string {
	entries, err := store.client.Do(ctx, store.client.B().Arbitrary("ACL", "LOG").Build()).ToArray()
	if err != nil {
		return nil
	}

	denied := make([]string, 0, len(entries))

	for i := range entries {
		fields, _ := entries[i].AsMap()
		object := fields["object"]
		text, _ := object.ToString()
		denied = append(denied, text)
	}

	return denied
}

func logACLDenials(t *testing.T, store *valkeyStore) {
	t.Helper()

	if !t.Failed() {
		return
	}

	entries, err := store.client.Do(context.Background(), store.client.B().Arbitrary("ACL", "LOG").Build()).ToArray()
	if err != nil {
		t.Logf("ACL LOG: %v", err)

		return
	}

	t.Logf("ACL LOG has %d entries", len(entries))

	for i := range entries {
		fields, _ := entries[i].AsMap()
		object, user := fields["object"], fields["username"]
		objectText, _ := object.ToString()
		userText, _ := user.ToString()
		t.Logf("denied for %s: %s", userText, objectText)
	}
}

// grantACL creates the user with the given commands only.
func grantACL(tb testing.TB, store *valkeyStore, user string, commands []string) {
	tb.Helper()

	args := append([]string{user, "on", ">pw", "~*", "-@all"}, commands...)
	cmd := store.client.B().Arbitrary("ACL", "SETUSER").Args(args...).Build()
	require.NoError(tb, store.client.Do(tb.Context(), cmd).Error())
}

// assertRelayCannotWrite checks that the user cannot write, and can read what the line says.
func assertRelayCannotWrite(t *testing.T, store *valkeyStore) {
	t.Helper()

	for cmd, wantOK := range map[string][]string{
		"SET aud x": nil, "SADD aud x": nil, "DEL aud": nil, "FLUSHALL": nil, "CONFIG GET *": nil,
		"SMISMEMBER aud alice": {"OK"}, "GET snap-version": {"OK"},
	} {
		res := aclDryRun(t, store, "relay", cmd)

		if wantOK != nil {
			assert.Equal(t, "OK", res, cmd)
		} else {
			assert.Contains(t, res, "no permissions", cmd)
		}
	}
}

// aclDryRun asks the store whether the user may run the command (ACL DRYRUN).
func aclDryRun(t *testing.T, store *valkeyStore, user, command string) string {
	t.Helper()

	fields := strings.Fields(command)
	res, err := store.client.Do(
		t.Context(),
		store.client.B().Arbitrary("ACL", "DRYRUN").Args(user, fields[0]).Args(fields[1:]...).Build(),
	).ToString()
	require.NoError(t, err, command)

	return res
}

// runWithoutCommand takes one command out of the documented line: the flags that need it fail, the rest work.
func runWithoutCommand(t *testing.T, store *valkeyStore, acl *aclCase, removed string) {
	t.Helper()

	user := "no-" + strings.TrimPrefix(removed, "+")
	rest := slices.DeleteFunc(slices.Clone(acl.line), func(c string) bool { return c == removed })
	grantACL(t, store, user, rest)

	rig := aclRig(t, store, acl.kind, user, "pw")

	for _, flag := range acl.needed[removed] {
		awaitFlag(t, rig, flag, false, flag+" needs "+removed)
	}

	if len(acl.needed[removed]) == 0 {
		for _, flag := range aclAllFlags() {
			awaitFlag(t, rig, flag, true, flag+" works without "+removed)
		}
	}

	if removed == cmdHmget {
		awaitMetaSource(t, rig, "", "without +hmget the relay follows no SDK metadata")
	}

	rig.awaitReady(t)
}

// The certificates are valid for a wide fixed window: TLS verification reads the real time, and the test must not
// depend on it.
func tlsValidFrom() time.Time  { return time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC) }
func tlsValidUntil() time.Time { return time.Date(2120, 1, 1, 0, 0, 0, 0, time.UTC) }

// tlsAuthority is a certificate authority of one test.
type tlsAuthority struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  []byte
}

func newTLSAuthority(tb testing.TB, name string) *tlsAuthority {
	tb.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(tb, err)

	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: name},
		NotBefore: tlsValidFrom(), NotAfter: tlsValidUntil(), IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}

	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(tb, err)

	cert, err := x509.ParseCertificate(der)
	require.NoError(tb, err)

	return &tlsAuthority{cert: cert, key: key, pem: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}
}

// issue returns the PEM certificate and key of a server named for localhost and the loopback addresses.
func (a *tlsAuthority) issue(tb testing.TB) ([]byte, []byte) {
	tb.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(tb, err)

	template := &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "valkey"},
		NotBefore: tlsValidFrom(), NotAfter: tlsValidUntil(),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames: []string{"localhost"}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
	}

	der, err := x509.CreateCertificate(rand.Reader, template, a.cert, &key.PublicKey, a.key)
	require.NoError(tb, err)

	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(tb, err)

	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
}

// startTLSValkey runs a Valkey that only speaks TLS, and returns it with a client of the test that trusts the CA.
func startTLSValkey(tb testing.TB, authority *tlsAuthority) *valkeyStore {
	tb.Helper()

	certPEM, keyPEM := authority.issue(tb)

	req := testcontainers.ContainerRequest{
		Image:        valkeyImage,
		ExposedPorts: []string{"6379/tcp"},
		Files: []testcontainers.ContainerFile{
			{Reader: bytes.NewReader(certPEM), ContainerFilePath: "/tls/server.crt", FileMode: 0o644},
			{Reader: bytes.NewReader(keyPEM), ContainerFilePath: "/tls/server.key", FileMode: 0o644},
			{Reader: bytes.NewReader(authority.pem), ContainerFilePath: "/tls/ca.crt", FileMode: 0o644},
		},
		Cmd: []string{
			"valkey-server", "--port", "0", "--tls-port", "6379", "--tls-cert-file", "/tls/server.crt",
			"--tls-key-file", "/tls/server.key", "--tls-ca-cert-file", "/tls/ca.crt", "--tls-auth-clients", "no",
		},
		WaitingFor: wait.ForLog("Ready to accept connections"),
	}

	container, err := testcontainers.GenericContainer(tb.Context(), testcontainers.GenericContainerRequest{
		ContainerRequest: req, Started: true,
	})
	testcontainers.CleanupContainer(tb, container)
	require.NoError(tb, err)

	host, err := container.Host(tb.Context())
	require.NoError(tb, err)

	port, err := container.MappedPort(tb.Context(), "6379/tcp")
	require.NoError(tb, err)

	address := net.JoinHostPort(host, port.Port())

	pool := x509.NewCertPool()
	require.True(tb, pool.AppendCertsFromPEM(authority.pem))

	client, err := valkey.NewClient(valkey.ClientOption{
		InitAddress: []string{address}, TLSConfig: tlsClientConfig(pool, host),
	})
	require.NoError(tb, err)
	tb.Cleanup(client.Close)

	return &valkeyStore{client: client, address: address}
}

// The connection options for TLS work against a real TLS-only store: the CA bundle file verifies it and the lookups are
// served. A CA that did not sign the certificate, and no TLS at all, are refused with a classified error that names
// neither the address nor the certificate, the segments answer STORE_ERROR, and the relay stays ready.
func TestE2E_SegmentStoreTLS(t *testing.T) {
	t.Parallel()

	for _, kind := range []string{kindValkey, kindRedis} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()

			authority := newTLSAuthority(t, "test ca")
			store := startTLSValkey(t, authority)
			store.add(t, "aud", "alice")
			address := store.address

			dir := t.TempDir()
			goodCA, wrongCA := filepath.Join(dir, "ca.pem"), filepath.Join(dir, "wrong.pem")
			require.NoError(t, os.WriteFile(goodCA, authority.pem, 0o600))
			require.NoError(t, os.WriteFile(wrongCA, newTLSAuthority(t, "other ca").pem, 0o600))

			tests := []struct {
				name       string
				tls        string
				wantClass  string
				wantMember bool
			}{
				{name: "the right CA", tls: ", tls: {enable: true, caBundleFile: " + goodCA + "}", wantMember: true},
				{
					name: "a CA that did not sign it", tls: ", tls: {enable: true, caBundleFile: " + wrongCA + "}",
					wantClass: "tls: the certificate of the store was not verified",
				},
				{name: "no TLS against a TLS store", tls: "", wantClass: "unavailable"},
			}

			for _, tt := range tests {
				t.Run(tt.name, func(t *testing.T) {
					t.Parallel()

					logs := &logBuffer{}

					conn := "  acl: {type: " + kind + ", addresses: [\"" + address + "\"], lookupTimeout: 300ms, " +
						"timeouts: {connect: 1s}" + tt.tls
					if kind == kindValkey {
						conn += ", forceSingleClient: true"
					}

					rig := newV2With(t, &v2Options{
						connections: conn + "}\n", extra: resolverSection, cold: true,
						secrets: bootstrap.LoadOptions{ReadFile: os.ReadFile},
						logger:  slog.New(slog.NewJSONHandler(logs, nil)),
					})
					rig.flags[dynFlagsObject] = []byte(aclFlagsYAML)
					rig.segments = map[string][]byte{segObjectName: []byte(aclSegmentsYAML)}
					rig.sets = []flagspec.FlagSet{{
						Name: setName, Sources: []string{flagsObject, dynFlagsObject},
						SegmentSources: []string{segObjectName}, APIKeys: []string{tenantKey},
					}}

					rig.publish(t)
					rig.poll(t)

					awaitFlag(t, rig, "f-set", tt.wantMember, "the lookups over TLS")
					rig.awaitReady(t)

					if tt.wantMember {
						assert.Equal(t, "connected", infoOf(t, rig).SegmentStores[0].State)

						return
					}

					// valkey dials when the connection is opened; go-redis dials with the first call
					wantLine := map[string]string{kindValkey: "is not reachable", kindRedis: "a segment store fails"}[kind]

					require.Eventually(t, func() bool { return strings.Contains(logs.String(), wantLine) },
						eventually, poll, "the failure is logged once the dial fails")

					// the dial of go-redis ends after the lookups gave up waiting for it (their bound is the lookupTimeout):
					// the line that names the class is written when it ends
					require.Eventually(t, func() bool { return strings.Contains(logs.String(), "is not reachable") },
						eventually, poll, "the dial error is logged")

					out := logs.String()
					assert.NotContains(t, out, address, "the address is never logged with the error")
					assert.NotContains(t, out, "certificate signed by unknown authority", "no raw TLS error text")

					assert.Contains(t, out, tt.wantClass, "the dial error is classified")
				})
			}
		})
	}
}

func tlsClientConfig(pool *x509.CertPool, host string) *tls.Config {
	return &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool, ServerName: host}
}

// letter is the lower case letter that follows "a" by i, as part of a name or a body.
func letter(i int) string {
	return string(rune(min(max('a'+i, math.MinInt32), math.MaxInt32)))
}
