//go:build docker

package corehttp_test

import (
	"bytes"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/cmd/cli/segment"
	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

const (
	canaryMember  = "CANARY-member-id-8c1f"
	canaryOther   = "CANARY-other-id-5e2a"
	canarySnap    = "CANARY-snap-id-71b9"
	canaryOutage  = "CANARY-outage-id-d04c"
	canaryTyped   = "CANARY-typed-id-2f68"
	canaryBadBody = "CANARY-bad-body-9a13"
	canaryPass    = "CANARY-store-password-b5e7"

	canaryFlagsYAML = `
f-lookup:
  variations: {on: true, off: false}
  targeting:
    - {name: m, query: 'targetingKey in segment("aset")', variation: on}
  defaultRule: {name: default, variation: off}
f-snap:
  variations: {on: true, off: false}
  targeting:
    - {name: m, query: 'targetingKey in segment("asnap")', variation: on}
  defaultRule: {name: default, variation: off}
f-typed:
  variations: {on: true, off: false}
  targeting:
    - {name: m, query: 'user.id in segment("aset")', variation: on}
  defaultRule: {name: default, variation: off}
f-rejected:
  variations: {on: true, off: false}
  targeting:
    - {name: m, query: 'targetingKey in segment("arejected")', variation: on}
  defaultRule: {name: default, variation: off}
`
	canarySegmentsYAML = segHeaderYAML +
		"  - name: aset\n    connection: acl\n    mode: lookup\n    key: aud\n    lru: {hold: false}\n" +
		"  - name: asnap\n    connection: acl\n    key: snap\n" +
		"    version: {key: snap-version, interval: 100ms}\n" +
		"  - name: arejected\n    connection: nowhere\n    mode: lookup\n"
)

// cliRig is a relay on a real Valkey, an S3 emulator with a bucket, and the bootstrap file of the command line: the
// relay's own (it holds the flag sources and the store), plus the connection of the sources.
type cliRig struct {
	rig      *v2
	store    *valkeyStore
	srv      *gopherstack.Server
	config   string
	segments string
	bucket   string
}

// A recognisable member id is evaluated through every path of the dynamic segments (a lookup that hits, one that
// misses, a snapshot, a definition that is rejected, a typed attribute, a store that is gone, a request that is
// refused), at debug level, and the password of the store is read from a file and used: neither the id nor the
// password is in any log line, in /info, in the metrics, in the flag configuration or in any error body.
func TestE2E_NoMemberIDAndNoPasswordInAnyOutput(t *testing.T) {
	t.Parallel()

	store := startValkey(t)
	require.NoError(t, store.client.Do(t.Context(), store.client.B().Arbitrary("ACL", "SETUSER").
		Args("relay", "on", ">"+canaryPass, "~*", "+@all").Build()).Error())

	for _, member := range []string{canaryMember, canarySnap, canaryTyped} {
		store.add(t, "aud", member)
	}

	store.add(t, "snap", canarySnap)
	require.NoError(
		t,
		store.client.Do(t.Context(), store.client.B().Set().Key("snap-version").Value("1").Build()).Error(),
	)

	proxy := newOutage(t, store.address)
	file := filepath.Join(t.TempDir(), "password")
	require.NoError(t, os.WriteFile(file, []byte(canaryPass+"\n"), 0o600))

	logs := &logBuffer{}
	rig := newV2With(t, &v2Options{
		connections: "  acl: {type: valkey, addresses: [\"" + proxy.address() + "\"], username: relay, " +
			"password: {fromFile: " + file + "}, forceSingleClient: true, lookupTimeout: 300ms, " +
			"timeouts: {connect: 500ms}}\n",
		extra: resolverSection + "observability:\n  logging: {level: debug}\n" +
			"  metrics: {enabled: true, perSegmentLabels: true}\n",
		cold: true, secrets: bootstrap.LoadOptions{ReadFile: os.ReadFile},
		logger: slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	rig.flags[dynFlagsObject] = []byte(canaryFlagsYAML)
	rig.segments = map[string][]byte{segObjectName: []byte(canarySegmentsYAML)}
	rig.sets = []flagspec.FlagSet{{
		Name: setName, Sources: []string{flagsObject, dynFlagsObject}, SegmentSources: []string{segObjectName},
		APIKeys: []string{tenantKey},
	}}

	rig.publish(t)
	rig.poll(t)

	bodies := map[string]string{}
	evaluate := func(name, flag, body string) {
		code, _, out := do(t, http.MethodPost, rig.url+pathOFREPOne+flag, body, keyHeader(tenantKey))
		bodies[name] = fmt.Sprintf("%d %s", code, out)
	}

	byKey := func(id string) string { return `{"context":{"targetingKey":"` + id + `"}}` }

	// a hit, then the same id again (answered from the cache), a miss, a snapshot member, a typed attribute
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		got, err := tryEval(rig, "f-lookup", canaryMember)
		if assert.NoError(collect, err) {
			assert.True(collect, isMember(got), "%+v", got)
		}
	}, eventually, poll, "the stored member is served")

	// the first load of a snapshot is off the request path: wait until the set is held
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		got, err := tryEval(rig, "f-snap", canarySnap)
		if assert.NoError(collect, err) {
			assert.True(collect, isMember(got), "%+v", got)
		}
	}, eventually, poll, "the snapshot is loaded")

	evaluate("hit", "f-lookup", byKey(canaryMember))
	evaluate("cached", "f-lookup", byKey(canaryMember))
	evaluate("miss", "f-lookup", byKey(canaryOther))
	evaluate("snapshot", "f-snap", byKey(canarySnap))
	evaluate("typed", "f-typed", `{"context":{"targetingKey":"x","user":{"id":"`+canaryTyped+`"}}}`)
	evaluate("rejected", "f-rejected", byKey(canaryMember))

	// bulk, a flag that is not there, a body that is not valid, a request without a key
	_, _, bulk := do(t, http.MethodPost, rig.url+"/ofrep/v1/evaluate/flags", byKey(canaryMember), keyHeader(tenantKey))
	bodies["bulk"] = string(bulk)

	evaluate("unknown flag", "no-such-flag", byKey(canaryMember))
	evaluate("bad body", "f-lookup", `{"context":{"targetingKey":"`+canaryBadBody+`"`)

	noKeyCode, _, noKey := do(t, http.MethodPost, rig.url+pathOFREPOne+"f-lookup", byKey(canaryMember), nil)
	bodies["no key"] = fmt.Sprintf("%d %s", noKeyCode, noKey)

	// the store goes away: ids that were never asked have no cached answer
	proxy.setDown(true)

	require.Eventually(t, func() bool {
		status, _, out := do(
			t,
			http.MethodPost,
			rig.url+pathOFREPOne+"f-lookup",
			byKey(canaryOutage),
			keyHeader(tenantKey),
		)
		bodies["outage"] = fmt.Sprintf("%d %s", status, out)

		return strings.Contains(string(out), "STORE_ERROR")
	}, eventually, poll, "the outage answers STORE_ERROR")

	evaluate("typed outage", "f-typed", `{"context":{"targetingKey":"x","user":{"id":"`+canaryOutage+`"}}}`)

	// the flag sets are built again with the held members after the pull, on the engine loop, a little after the
	// evaluation sees them: the answer is read once it carries the member
	var config []byte

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		_, _, config = do(t, http.MethodPost, rig.url+pathConfig, `{}`, keyHeader(tenantKey))

		assert.Contains(collect, string(config), canarySnap)
	}, eventually, poll, "the configuration answer carries the snapshot member")

	bodies["flag configuration"] = string(config)

	_, _, info := do(t, http.MethodGet, rig.opsURL+"/info", "", nil)
	bodies["info"] = string(info)

	families, err := rig.metrics.Registry.Gather()
	require.NoError(t, err)

	var scraped bytes.Buffer

	for _, fam := range families {
		_, _ = scraped.WriteString(fam.String())
	}

	bodies["metrics"] = scraped.String()
	bodies["logs"] = logs.String()

	// the paths were taken: a hit, and a store error
	assert.Contains(t, bodies["hit"], `"value":true`)
	assert.Contains(t, bodies["miss"], `"value":false`)
	assert.Contains(t, bodies["snapshot"], `"value":true`)
	assert.Contains(t, bodies["typed"], `"value":true`)
	assert.Contains(t, bodies["rejected"], "NOT_CONFIGURED")
	assert.Contains(t, bodies["logs"], "dynamic segment definitions rejected", "the rejection is logged, without an id")
	assert.Contains(t, bodies["metrics"], "semaphore_segment_named_lookups_total", "the opt-in series are on")

	// With server.inProcessEvaluation on, the flag configuration is the one answer that carries members: those of
	// the snapshot segment, written into the rule of f-snap for the in-process clients that hold the key. It carries
	// no other id, and no lookup member.
	assert.Contains(t, bodies["flag configuration"], canarySnap, "the snapshot member is written into the rule")

	for name, out := range bodies {
		for _, secret := range []string{
			canaryMember, canaryOther, canarySnap, canaryOutage, canaryTyped, canaryBadBody, canaryPass,
		} {
			if name == "flag configuration" && secret == canarySnap {
				continue
			}

			// a response may carry back nothing of the request but its own status: the ids are never echoed
			assert.NotContains(t, out, secret, name)
		}
	}
}

// The members of an inlined segment are in the flag configuration only when server.inProcessEvaluation is on and the
// caller holds the key of the flag set: with the setting off the route is not there, and a caller without the key, or
// with another one, gets no body with a member. Logs, metrics and /info never carry the member, with the setting on.
func TestE2E_InlinedMembersOnlyForInProcessAndKeyHolder(t *testing.T) {
	t.Parallel()

	tests := []struct {
		header      http.Header
		name        string
		wantStatus  int
		noInProcess bool
		wantMember  bool
	}{
		{name: "route absent", header: keyHeader(tenantKey), noInProcess: true, wantStatus: http.StatusNotFound},
		{name: "on and key held", header: keyHeader(tenantKey), wantMember: true, wantStatus: http.StatusOK},
		{name: "on and no key", wantStatus: http.StatusUnauthorized},
		{name: "on and wrong key", header: keyHeader(wrongKey), wantStatus: http.StatusUnauthorized},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := startValkey(t)
			store.add(t, "snap", canarySnap)
			store.add(t, "aud", canaryMember)
			require.NoError(
				t,
				store.client.Do(t.Context(), store.client.B().Set().Key("snap-version").Value("1").Build()).Error(),
			)

			logs := &logBuffer{}
			rig := newV2With(t, &v2Options{
				connections: "  acl: {type: valkey, addresses: [\"" + store.address + "\"], forceSingleClient: true}\n",
				extra: resolverSection + "observability:\n  logging: {level: debug}\n" +
					"  metrics: {enabled: true, perSegmentLabels: true}\n",
				cold: true, noInProcess: tt.noInProcess,
				logger: slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
			})
			rig.flags[dynFlagsObject] = []byte(canaryFlagsYAML)
			rig.segments = map[string][]byte{segObjectName: []byte(canarySegmentsYAML)}
			rig.sets = []flagspec.FlagSet{{
				Name: setName, Sources: []string{flagsObject, dynFlagsObject}, SegmentSources: []string{segObjectName},
				APIKeys: []string{tenantKey},
			}}

			rig.publish(t)
			rig.poll(t)

			// the snapshot is held once the relay evaluates with it
			require.EventuallyWithT(t, func(collect *assert.CollectT) {
				got, err := tryEval(rig, "f-snap", canarySnap)
				if assert.NoError(collect, err) {
					assert.True(collect, isMember(got), "%+v", got)
				}
			}, eventually, poll, "the snapshot is loaded")

			// the flag sets are built again with the held members a little after the evaluation sees them: wait until the
			// rebuild has happened (the answer for the key holder carries the member) before any row asserts on the
			// answer, so an absent member is never absent for being early. A route that is off has no answer to wait on.
			if !tt.noInProcess {
				require.EventuallyWithT(t, func(collect *assert.CollectT) {
					_, _, held := do(t, http.MethodPost, rig.url+pathConfig, `{}`, keyHeader(tenantKey))

					assert.Contains(collect, string(held), canarySnap)
				}, eventually, poll, "the configuration answer carries the snapshot member")
			}

			status, _, config := do(t, http.MethodPost, rig.url+pathConfig, `{}`, tt.header)
			assert.Equal(t, tt.wantStatus, status)
			assert.Equal(t, tt.wantMember, strings.Contains(string(config), canarySnap), string(config))
			// a lookup segment is never sent
			assert.NotContains(t, string(config), canaryMember)

			// nothing else carries a member
			families, err := rig.metrics.Registry.Gather()
			require.NoError(t, err)

			var scraped bytes.Buffer

			for _, fam := range families {
				_, _ = scraped.WriteString(fam.String())
			}

			_, _, info := do(t, http.MethodGet, rig.opsURL+"/info", "", nil)

			for name, out := range map[string]string{
				"logs": logs.String(), "metrics": scraped.String(), "info": string(info),
			} {
				for _, secret := range []string{canarySnap, canaryMember} {
					assert.NotContains(t, out, secret, name)
				}
			}
		})
	}
}

func newCLIRig(t *testing.T) *cliRig {
	t.Helper()

	srv, err := gopherstack.StartIsolated(t.Context())
	require.NoError(t, err)
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = srv.Terminate() })

	bucket := srv.CreateBucket(t, "ids")
	store := startValkey(t)
	rig := valkeyRig(t, store.address)

	root := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(root, "key"), []byte(gopherstack.AccessKey), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(root, "secret"), []byte(gopherstack.SecretKey), 0o600))

	source := "  sources:\n    type: s3\n    region: " + gopherstack.Region + "\n    endpoint: " + srv.Endpoint +
		"\n    bucket: " + bucket + "\n    pathStyle: true\n    credentials:\n      type: static\n" +
		"      accessKeyId: {fromFile: " + filepath.Join(root, "key") + "}\n" +
		"      secretAccessKey: {fromFile: " + filepath.Join(root, "secret") + "}\n"

	config := filepath.Join(root, "bootstrap.yaml")
	doc := strings.Replace(rig.base, "connections:\n", "connections:\n"+source, 1) + resolverSection
	require.NoError(t, os.WriteFile(config, []byte(doc), 0o600))

	// the definitions of the segments are in a file of the command line
	segments := filepath.Join(root, "segments.yaml")
	require.NoError(t, os.WriteFile(segments, rig.segments[segObjectName], 0o600))

	return &cliRig{rig: rig, store: store, srv: srv, config: config, segments: segments, bucket: bucket}
}

// run runs the command line, with the segments file of the relay.
func (env *cliRig) run(t *testing.T, args ...string) (string, error) {
	t.Helper()

	var out bytes.Buffer

	deps := segment.DefaultDeps()

	all := append(slices.Clone(args), "--config", env.config, "--segments", env.segments, "--segment", "audience")

	err := segment.Run(t.Context(), all, &helper.Streams{Stdout: &out, Stderr: &out}, &deps)

	return out.String(), err
}

func (env *cliRig) url(key string) string { return "s3://" + env.bucket + "/" + key }

// writes counts every write command that the tool can send: SADD, SREM, SET, DEL, UNLINK, RENAME, PERSIST, PEXPIRE
// and the scripts.
func (s *valkeyStore) writes(tb testing.TB) int {
	tb.Helper()

	info, err := s.client.Do(tb.Context(), s.client.B().Info().Section("commandstats").Build()).ToString()
	require.NoError(tb, err)

	total := 0

	for line := range strings.SplitSeq(info, "\n") {
		name, stats, found := strings.Cut(strings.TrimSpace(line), ":")
		if !found || !strings.HasPrefix(stats, "calls=") {
			continue
		}

		switch name {
		case "cmdstat_sadd", "cmdstat_srem", "cmdstat_eval", "cmdstat_evalsha", "cmdstat_set", "cmdstat_del",
			"cmdstat_unlink", "cmdstat_rename", "cmdstat_persist", "cmdstat_pexpire", "cmdstat_setnx":
			calls, _, _ := strings.Cut(strings.TrimPrefix(stats, "calls="), ",")
			count, convErr := strconv.Atoi(calls)
			require.NoError(tb, convErr)

			total += count
		}
	}

	return total
}

// An import from an object of the emulator, with the segment of the segments file, is what the relay
// answers from: the members of the object are targeted and others are not. The sync of an unchanged object writes
// nothing to the store, a replaced object is imported by the next run, and a prefix of objects is one input.
func TestE2E_CLIImportAndSyncFromS3(t *testing.T) {
	t.Parallel()

	env := newCLIRig(t)

	env.srv.PutObject(t, env.bucket, "ids/list.txt", []byte("alice\nbob\n"))

	out, err := env.run(t, "import", "--from", env.url("ids/list.txt"))
	require.NoError(t, err, out)
	assert.Contains(t, out, "swapped: true")

	awaitEval(t, env.rig, "alice", isMember, "a member of the imported object is targeted")
	awaitEval(t, env.rig, "carol", isNotMemberHealthy, "another id is not")

	before := env.store.writes(t)

	out, err = env.run(t, "sync", "--once", "--from", env.url("ids/list.txt"))
	require.NoError(t, err, out)
	assert.Contains(t, out, "outcome=unchanged")
	assert.Equal(t, before, env.store.writes(t), "an unchanged source writes nothing to the store")

	env.srv.PutObject(t, env.bucket, "ids/list.txt", []byte("alice\ncarol\nheidi\n"))

	out, err = env.run(t, "sync", "--once", "--from", env.url("ids/list.txt"))
	require.NoError(t, err, out)
	assert.Contains(t, out, "outcome=changed")

	// carol was asked before the replacement and cached as not a member: the version bump must invalidate it, though
	// the clock of the tests is frozen
	awaitEval(t, env.rig, "carol", isMember, "the replaced object is imported by the next run")
	awaitEval(t, env.rig, "heidi", isMember, "a member that was never asked is targeted")
	awaitEval(t, env.rig, "bob", isNotMemberHealthy, "a member that left the object is gone")

	before = env.store.writes(t)

	out, err = env.run(t, "sync", "--once", "--from", env.url("ids/list.txt"))
	require.NoError(t, err, out)
	assert.Contains(t, out, "outcome=unchanged")
	assert.Equal(t, before, env.store.writes(t), "the second run of an unchanged source writes nothing")

	env.srv.PutObject(t, env.bucket, "parts/one.txt", []byte("dave\n"))
	env.srv.PutObject(t, env.bucket, "parts/two.txt.gz", gzipText(t, "erin\nfrank"))
	env.srv.PutObject(t, env.bucket, "parts/three.txt", []byte("grace\n"))

	out, err = env.run(t, "import", "--from", env.url("parts/"))
	require.NoError(t, err, out)
	assert.Contains(t, out, "added: 4")

	for _, member := range []string{"dave", "erin", "frank", "grace"} {
		awaitEval(t, env.rig, member, isMember, "a member of a prefix of objects is targeted")
	}

	awaitEval(t, env.rig, "alice", isNotMemberHealthy, "the old set is replaced")

	size, err := env.store.client.Do(t.Context(), env.store.client.B().Scard().Key("aud").Build()).AsInt64()
	require.NoError(t, err)
	assert.Equal(t, int64(4), size, "the set holds the members of the prefix only")
}
