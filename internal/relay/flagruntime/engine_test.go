package flagruntime_test

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// bootstrapBase is the configuration the process started with in the pendingRestart tests.
// socketLine is the unix socket line of bootstrapBase.
const socketLine = "unixSocketPath: /run/a.sock"

const bootstrapBase = `
version: 2
auth:
  adminKeys: [admin-1]
server:
  unixSocketPath: /run/a.sock
  listeners:
    - {name: api, address: ":8080"}
connections:
  main: {type: s3, bucket: b}
  cache: {type: valkey, addresses: ["h:1"], client: {maxFlushDelay: 20us}}
  web: {type: http, url: "https://flags.example.com", client: {maxIdleConns: 4}}
  db: {type: postgresql, uri: {fromEnv: PG_URI}, client: {maxConns: 4}}
flagSets:
  sources: [{connection: main}]
  pollInterval: 30s
cacheDir: /var/a
`

// parsedBase is a bootstrap file that passes the validation of a start.
const parsedBase = `
version: 2
auth:
  adminKeys: [admin-1]
connections:
  main: {type: s3, bucket: b, region: r}
flagSets:
  sources: [{connection: main}]
`

// valueNeverLogged stands for a value of a setting that needs a restart (a path, a connection string).
const valueNeverLogged = "value-that-must-stay-out-of-the-log"

// errRefused is what the veto hook of the tests returns.
var errRefused = errors.New("refused by the hook")

func simpleObjs(t *testing.T, value int) objs {
	t.Helper()

	return objs{
		"f1":     flagsObj(value, "x", "y"),
		setsName: setsObj(t, fset("a", src("f1"), keyA)),
	}
}

func TestEngineAppliesContentWithOneStore(t *testing.T) {
	t.Parallel()

	r := newRig(t, flagruntime.Hooks{})

	empty := r.holder.Load()

	require.NotNil(t, empty, "the holder starts with a valid empty runtime")
	assert.Empty(t, empty.FlagSets)
	assert.Equal(t, uint64(0), empty.Snapshot)
	// the only runtime with snapshot zero serves nothing, so no flag set and no stream event can carry the zero of a
	// real configuration: zero on a stream always means "order unknown" (a flag set that does not report one)
	assert.Empty(t, empty.ByKey)
	assert.Nil(t, empty.Public)

	r.start()

	res := r.feed(content(7, simpleObjs(t, 1)))

	// the new flag set announces its flags: one event
	want := flagruntime.RoundResult{
		Outcome:        flagruntime.OutcomeApplied,
		Code:           flagruntime.CodeApplied,
		Generation:     7,
		Snapshot:       1,
		Events:         1,
		ContentApplied: true,
	}

	assert.Equal(t, want, res)

	current := r.holder.Load()

	assert.Equal(t, uint64(7), current.Generation)
	assert.Equal(t, uint64(1), current.Snapshot)
	assert.Equal(t, uint64(1), current.Status.Snapshot)
	assert.Equal(t, uint64(7), current.Status.Generation)
	assert.Equal(t, res.Reload, current.Status.LastReload)
	assert.Equal(t, res, r.eng.Result())

	fs, ok := routedSet(current, keyA)
	require.True(t, ok)
	assert.Equal(t, "a", fs.Name)
	assert.EqualValues(t, 1, value(fs, "x"))

	res = r.feed(content(8, simpleObjs(t, 2)))

	assert.Equal(t, uint64(2), res.Snapshot, "the snapshot counts the swaps")
	assert.Equal(t, uint64(8), r.holder.Load().Generation)
}

func TestEngineEmptyContentIsAValidRuntime(t *testing.T) {
	t.Parallel()

	r := newRig(t, flagruntime.Hooks{})
	r.start()

	res := r.feed(content(1, objs{}))

	assert.Equal(t, flagruntime.OutcomeApplied, res.Outcome)

	current := r.holder.Load()

	assert.Equal(t, uint64(1), current.Generation)
	assert.Empty(t, current.FlagSets)
	assert.Empty(t, current.ByKey)

	_, ok := routedSet(current, "anything")
	assert.False(t, ok)
	assert.Empty(t, current.Status.FlagSets)
}

func TestEngineGenerationRules(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		second         *flagruntime.Content
		wantOutcome    flagruntime.Outcome
		wantCode       string
		wantGeneration uint64
		wantSnapshot   uint64
		wantStored     bool
	}{
		{
			name:           "a lower generation is ignored",
			second:         content(4, simpleObjs(t, 9)),
			wantOutcome:    flagruntime.OutcomeIgnored,
			wantCode:       flagruntime.CodeStaleGeneration,
			wantGeneration: 5,
			wantSnapshot:   1,
		},
		{
			name:           "the same generation with the same content is ignored",
			second:         content(5, simpleObjs(t, 1)),
			wantOutcome:    flagruntime.OutcomeIgnored,
			wantCode:       flagruntime.CodeDuplicate,
			wantGeneration: 5,
			wantSnapshot:   1,
		},
		{
			name:           "the same generation with other content is a conflict and is rejected",
			second:         content(5, simpleObjs(t, 9)),
			wantOutcome:    flagruntime.OutcomeRejected,
			wantCode:       flagruntime.CodeGenerationConflict,
			wantGeneration: 5,
			wantSnapshot:   1,
		},
		{
			name:           "a higher generation applies",
			second:         content(6, simpleObjs(t, 9)),
			wantOutcome:    flagruntime.OutcomeApplied,
			wantCode:       flagruntime.CodeApplied,
			wantGeneration: 6,
			wantSnapshot:   2,
			wantStored:     true,
		},
		{
			name:           "a higher generation with the same content still applies (no-op content)",
			second:         content(6, simpleObjs(t, 1)),
			wantOutcome:    flagruntime.OutcomeApplied,
			wantCode:       flagruntime.CodeApplied,
			wantGeneration: 6,
			wantSnapshot:   2,
			wantStored:     true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			r := newRig(t, flagruntime.Hooks{})
			r.start()

			r.feed(content(5, simpleObjs(t, 1)))

			before := r.holder.Load()
			res := r.feed(tt.second)
			after := r.holder.Load()

			assert.Equal(t, tt.wantOutcome, res.Outcome)
			assert.Equal(t, tt.wantCode, res.Code)
			assert.Equal(t, tt.wantGeneration, after.Generation)
			assert.Equal(t, tt.wantSnapshot, after.Snapshot)

			if tt.wantStored {
				assert.NotSame(t, before, after)
			} else {
				assert.Same(t, before, after, "nothing is stored")
			}
		})
	}
}

func TestEngineRejectedCandidateChangesNothing(t *testing.T) {
	t.Parallel()

	badFormat := flagsObj(1, "x")
	badFormat.Format = "xml"

	tests := []struct {
		bad      *flagruntime.Content
		name     string
		wantCode string
		veto     bool
	}{
		{
			name:     "generation zero",
			bad:      content(0, simpleObjs(t, 2)),
			wantCode: flagruntime.CodeInvalidContent,
		},
		{
			name:     "unknown object state",
			bad:      content(3, simpleObjs(t, 2).with(objs{"f1": {Kind: flagruntime.KindFlags, State: objectBogus}})),
			wantCode: flagruntime.CodeInvalidContent,
		},
		{
			name: "the invalid state is not an input",
			bad: content(
				3,
				simpleObjs(t, 2).with(objs{"f1": {Kind: flagruntime.KindFlags, State: flagruntime.ObjectInvalid}}),
			),
			wantCode: flagruntime.CodeInvalidContent,
		},
		{
			name:     "unsupported format of a flags object",
			bad:      content(3, simpleObjs(t, 2).with(objs{"f1": badFormat})),
			wantCode: flagruntime.CodeInvalidContent,
		},
		{
			name:     "object with an empty name",
			bad:      content(3, simpleObjs(t, 2).with(objs{"": flagsObj(1, "x")})),
			wantCode: flagruntime.CodeInvalidContent,
		},
		{
			name:     "the candidate is vetoed before the store",
			bad:      content(3, simpleObjs(t, 2)),
			wantCode: flagruntime.CodeVetoed,
			veto:     true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var veto atomic.Bool

			r := newRig(t, flagruntime.Hooks{BeforeSwap: func(*flagruntime.Runtime) error {
				if veto.Load() {
					return errRefused
				}

				return nil
			}})
			r.start()

			r.feed(content(2, simpleObjs(t, 1)))

			before := r.holder.Load()

			veto.Store(tt.veto)

			res := r.feed(tt.bad)

			assert.Equal(t, flagruntime.OutcomeRejected, res.Outcome)
			assert.Equal(t, tt.wantCode, res.Code)
			assert.NotEmpty(t, res.Detail)
			assert.Same(t, before, r.holder.Load(), "a rejected candidate stores nothing")
			assert.Equal(t, res, r.eng.Result(), "the reason is recorded")
			assert.Nil(t, before.Status.LastRejected)

			veto.Store(false)

			res = r.feed(content(4, simpleObjs(t, 3)))

			require.Equal(t, flagruntime.OutcomeApplied, res.Outcome)

			next := r.holder.Load()

			require.NotNil(t, next.Status.LastRejected, "the next status records the last rejection")
			assert.Equal(t, tt.wantCode, next.Status.LastRejected.Code)
			assert.Equal(t, flagruntime.OutcomeRejected, next.Status.LastRejected.Outcome)
			assert.Greater(t, next.Snapshot, before.Snapshot)
		})
	}
}

func TestEngineBuildFailureStoresNothing(t *testing.T) {
	t.Parallel()

	var (
		cancelOnParse atomic.Bool
		r             *rig
	)

	r = newRig(t, flagruntime.Hooks{OnParse: func(flagruntime.ParseEvent) {
		if cancelOnParse.Load() {
			// the context of the build is the context of Run: a build that cannot finish stores nothing
			r.cancel()
		}
	}})
	r.start()

	r.feed(content(1, simpleObjs(t, 1)))

	before := r.holder.Load()

	cancelOnParse.Store(true)

	res := r.feed(content(2, simpleObjs(t, 2)))

	assert.Equal(t, flagruntime.OutcomeRejected, res.Outcome)
	assert.Equal(t, flagruntime.CodeBuildFailed, res.Code)
	assert.Contains(t, res.Detail, "canceled")
	assert.Same(t, before, r.holder.Load(), "a failed build stores nothing")
}

func TestEngineLatestWinsCoalescing(t *testing.T) {
	t.Parallel()

	r := newRig(t, flagruntime.Hooks{})

	for gen := 1; gen <= 5; gen++ {
		r.eng.Submit(content(uint64(gen), simpleObjs(t, gen)))
	}

	r.start()

	res := r.nextRound()

	assert.Equal(t, uint64(5), res.Generation, "only the last content is built")
	assert.Equal(t, uint64(1), res.Snapshot, "one round, one swap")
	assert.Len(t, r.parsed, 2, "the last content has two objects and nothing else was parsed")

	for _, e := range r.parsed {
		assert.Contains(t, []string{"f1", setsName}, e.Name)
	}

	fs, _ := r.holder.Load().FlagSetByName("a")
	assert.EqualValues(t, 5, value(fs, "x"))

	r.stop()

	assert.Empty(t, r.rounds, "no other round ran")
}

func TestEngineCoalescesBootstrapReloads(t *testing.T) {
	t.Parallel()

	r := newRig(t, flagruntime.Hooks{})

	for _, key := range []string{"one", "two", "three"} {
		r.eng.Reload(bootstrapFromYAML(t, "version: 2\nauth:\n  adminKeys: ["+key+"]\n"))
	}

	r.start()

	res := r.nextRound()

	assert.Equal(t, flagruntime.OutcomeApplied, res.Outcome)
	assert.Equal(t, uint64(1), res.Snapshot)
	assert.Equal(t, map[string]struct{}{"three": {}}, r.holder.Load().AdminKeys)
}

func TestEngineContentAndBootstrapInOneRound(t *testing.T) {
	t.Parallel()

	r := newRig(t, flagruntime.Hooks{})

	r.eng.Submit(content(1, simpleObjs(t, 1)))
	r.eng.Reload(bootstrapFromYAML(t, "version: 2\nauth:\n  adminKeys: [adm]\n"))
	r.start()

	res := r.nextRound()

	current := r.holder.Load()

	assert.Equal(t, uint64(1), res.Snapshot, "both inputs land in one swap")
	assert.True(t, isAdmin(current, "adm"))
	assert.False(t, isAdmin(current, "other"))
	assert.Len(t, current.FlagSets, 1)
}

func TestEngineBootstrapAdminKeysAreLiveAndOthersPendRestart(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		edits       [][2]string
		extra       string
		wantAdmin   []string
		wantPending []string
		// parsed edits parsedBase instead, and reads both files as a start does, with the defaults filled in.
		parsed bool
	}{
		{
			name:      "an added admin key applies live and nothing needs a restart",
			edits:     [][2]string{{"[admin-1]", "[admin-1, admin-2]"}},
			wantAdmin: []string{adminOne, "admin-2"},
		},
		{
			name:        "a changed listener is reported and the admin change still applies",
			edits:       [][2]string{{"[admin-1]", "[admin-2]"}, {":8080", ":9090"}},
			wantAdmin:   []string{"admin-2"},
			wantPending: []string{flagruntime.SettingServerListeners},
		},
		{
			name: "a tls block and the h2 protocol added to a listener are reported",
			edits: [][2]string{{
				`{name: api, address: ":8080"}`,
				`{name: api, address: ":8080", protocols: [http1, h2], tls: {certFile: /t/c.pem, keyFile: /t/k.pem}}`,
			}},
			wantAdmin:   []string{adminOne},
			wantPending: []string{flagruntime.SettingServerListeners},
		},
		{
			name: "a changed shutdown setting is reported",
			edits: [][2]string{
				{"unixSocketPath: /run/a.sock", "unixSocketPath: /run/a.sock\n  shutdown: {drainDelay: 5s}"},
			},
			wantAdmin:   []string{adminOne},
			wantPending: []string{flagruntime.SettingServerShutdown},
		},
		{
			name: "a changed unix socket, cache dir and poll interval are reported",
			edits: [][2]string{
				{"/run/a.sock", "/run/b.sock"}, {"/var/a", "/var/b"}, {"pollInterval: 30s", "pollInterval: 45s"},
			},
			wantAdmin: []string{adminOne},
			wantPending: []string{
				flagruntime.SettingCacheDir,
				flagruntime.SettingFlagSetsPolling,
				flagruntime.SettingServerUnixSocket,
			},
		},
		{
			name: "a changed unix socket mode is reported",
			edits: [][2]string{
				{socketLine, socketLine + "\n  unixSocketMode: \"0600\""},
			},
			wantAdmin:   []string{adminOne},
			wantPending: []string{flagruntime.SettingServerUnixMode},
		},
		{
			name:        "a changed connection and poll interval are reported",
			edits:       [][2]string{{"bucket: b", "bucket: other"}, {"pollInterval: 30s", "pollInterval: 45s"}},
			wantAdmin:   []string{adminOne},
			wantPending: []string{flagruntime.SettingConnections, flagruntime.SettingFlagSetsPolling},
		},
		{
			name:        "a changed client section of a connection is reported",
			edits:       [][2]string{{"maxFlushDelay: 20us", "maxFlushDelay: 40us"}},
			wantAdmin:   []string{adminOne},
			wantPending: []string{flagruntime.SettingConnections},
		},
		{
			name:        "a changed client section of an http connection is reported",
			edits:       [][2]string{{"maxIdleConns: 4", "maxIdleConns: 8"}},
			wantAdmin:   []string{adminOne},
			wantPending: []string{flagruntime.SettingConnections},
		},
		{
			name:        "a changed client section of a postgresql connection is reported",
			edits:       [][2]string{{"maxConns: 4", "maxConns: 8"}},
			wantAdmin:   []string{adminOne},
			wantPending: []string{flagruntime.SettingConnections},
		},
		{
			name: "a connection that became an http one is reported",
			edits: [][2]string{
				{"main: {type: s3, bucket: b}", "main: {type: http, url: \"https://files.example.com/c\"}"},
			},
			wantAdmin:   []string{adminOne},
			wantPending: []string{flagruntime.SettingConnections},
		},
		{
			name: "a removed cache dir is reported",
			edits: [][2]string{
				{"cacheDir: /var/a\n", ""},
			},
			wantAdmin:   []string{adminOne},
			wantPending: []string{flagruntime.SettingCacheDir},
		},
		{
			name:      "exporters, notifiers and observability are reported",
			extra:     "exporters: {e: {type: file}}\nnotifiers: {n: {type: slack}}\nobservability: {logging: {level: debug}}\n",
			wantAdmin: []string{adminOne},
			wantPending: []string{
				flagruntime.SettingExporters, flagruntime.SettingNotifiers, flagruntime.SettingObservability,
			},
		},
		{
			name: "the ops, event stream, stream limits, validate limits and banner settings are reported",
			edits: [][2]string{
				{
					"unixSocketPath: /run/a.sock",
					"unixSocketPath: /run/a.sock\n  hideBanner: true\n  inProcessEvaluation: true\n  ops: {pprof: {enabled: true}}\n" +
						"  validateFlags: {maxJsonBodySize: 2MiB}\n" +
						"  streams: {maxConnections: 5, sse: {enabled: true, publicUrl: \"https://f.example.com\"}}\n" +
						"  collector: {maxBodySize: 32MiB}",
				},
			},
			wantAdmin: []string{adminOne},
			wantPending: []string{
				flagruntime.SettingServerCollector,
				flagruntime.SettingServerHideBanner,
				flagruntime.SettingServerInProcess,
				flagruntime.SettingServerOps,
				flagruntime.SettingServerStreams,
				flagruntime.SettingServerValidate,
			},
		},
		{
			name:      "streams written as not enabled are the same as left out",
			edits:     [][2]string{{socketLine, socketLine + "\n  streams: {sse: {enabled: false}, websocket: {}}"}},
			wantAdmin: []string{adminOne},
		},
		{
			name:   "stream limits written with their default values are the same as left out",
			parsed: true,
			edits: [][2]string{
				{
					"connections:",
					"server:\n  streams: {maxConnections: 10000, reconnectMin: 1s, reconnectMax: 15s}\nconnections:",
				},
			},
			wantAdmin: []string{adminOne},
		},
		{
			name:   "a change of one stream limit from its default is reported",
			parsed: true,
			edits: [][2]string{
				{"connections:", "server:\n  streams: {reconnectMax: 16s}\nconnections:"},
			},
			wantAdmin:   []string{adminOne},
			wantPending: []string{flagruntime.SettingServerStreams},
		},
		{
			name: "a change of the client clock setting is reported",
			edits: [][2]string{
				{socketLine, socketLine + "\n  allowContextDateTime: false"},
			},
			wantAdmin:   []string{adminOne},
			wantPending: []string{flagruntime.SettingServerDateTime},
		},
		{
			name: "a change of the flag source check settings is reported",
			edits: [][2]string{
				{socketLine, socketLine + "\n  configSync: {minInterval: 2s}"},
			},
			wantAdmin:   []string{adminOne},
			wantPending: []string{flagruntime.SettingServerConfigSync},
		},
		{
			name: "a change of the collector event limit alone is reported",
			edits: [][2]string{
				{socketLine, socketLine + "\n  collector: {maxEvents: 5000}"},
			},
			wantAdmin:   []string{adminOne},
			wantPending: []string{flagruntime.SettingServerCollector},
		},
		{
			name:        "the evaluation settings are reported",
			extra:       "evaluation: {environment: staging}\n",
			wantAdmin:   []string{adminOne},
			wantPending: []string{flagruntime.SettingEvaluation},
		},
		{
			name:        "a change limited to the segment resolver settings is reported",
			extra:       "segments: {resolver: {callTimeout: 3s}}\n",
			wantAdmin:   []string{adminOne},
			wantPending: []string{flagruntime.SettingSegments},
		},
		{
			name:        "a changed version is reported",
			edits:       [][2]string{{"version: 2", "version: 3"}},
			wantAdmin:   []string{adminOne},
			wantPending: []string{flagruntime.SettingVersion},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			base, load := bootstrapBase, bootstrapFromYAML
			if tt.parsed {
				base, load = parsedBase, parsedBootstrap
			}

			next := base

			for _, edit := range tt.edits {
				require.Contains(t, next, edit[0], "the edit applies to the base")

				next = strings.Replace(next, edit[0], edit[1], 1)
			}

			next += tt.extra

			rig := newRig(t, flagruntime.Hooks{}, flagruntime.WithInitialBootstrap(load(t, base)))
			rig.start()

			rig.feed(content(1, simpleObjs(t, 1)))

			before := rig.holder.Load()
			res := rig.reload(load(t, next))

			after := rig.holder.Load()

			assert.Equal(t, flagruntime.OutcomeApplied, res.Outcome)
			assert.Equal(t, before.Generation, after.Generation, "a bootstrap change keeps the content generation")
			assert.Equal(t, before.Snapshot+1, after.Snapshot)
			assert.Len(t, after.AdminKeys, len(tt.wantAdmin))

			for _, key := range tt.wantAdmin {
				assert.True(t, isAdmin(after, key), "admin key %s", key)
			}

			assert.Equal(t, tt.wantPending, after.Status.PendingRestart)
			assert.Same(t, before.FlagSets["a"], after.FlagSets["a"], "the flag sets are untouched")
			assert.Equal(t, uint64(1), after.Status.Generation)
		})
	}
}

func TestEngineBootstrapNoChangeStoresNothing(t *testing.T) {
	t.Parallel()

	const cfg = "version: 2\nauth:\n  adminKeys: [admin-1]\n"

	r := newRig(t, flagruntime.Hooks{})
	r.start()

	first := r.reload(bootstrapFromYAML(t, cfg))

	assert.Equal(t, flagruntime.OutcomeApplied, first.Outcome, "the first configuration sets the admin keys")

	before := r.holder.Load()
	res := r.reload(bootstrapFromYAML(t, cfg))

	assert.Equal(t, flagruntime.OutcomeIgnored, res.Outcome)
	assert.Equal(t, "unchanged", res.Code)
	assert.Same(t, before, r.holder.Load())
}

func TestEngineBootstrapAdminKeyThatDoesNotResolveIsRejected(t *testing.T) {
	t.Parallel()

	const canary = "CANARY-ENV-NAME-VALUE"

	r := newRig(t, flagruntime.Hooks{}, flagruntime.WithSecretOptions(bootstrap.LoadOptions{
		LookupEnv: func(name string) (string, bool) { return canary, name == "KNOWN" },
	}))
	r.start()

	r.reload(bootstrapFromYAML(t, "version: 2\nauth:\n  adminKeys: [{fromEnv: KNOWN}]\n"))

	before := r.holder.Load()

	assert.True(t, isAdmin(before, canary), "a reference resolves through the injected environment")

	res := r.reload(bootstrapFromYAML(t, "version: 2\nauth:\n  adminKeys: [{fromEnv: UNKNOWN}]\n"))

	assert.Equal(t, flagruntime.OutcomeRejected, res.Outcome)
	assert.Equal(t, flagruntime.CodeInvalidBootstrap, res.Code)
	assert.Same(t, before, r.holder.Load(), "an unresolved admin key changes nothing")
	assert.NotContains(t, res.Detail, canary)
	assert.Contains(t, res.Detail, "adminKeys[0]")
}

// The number of events is a property of the round, not of the stored runtime: the status has no such member.
func TestStoredStatusHasNoEventCount(t *testing.T) {
	t.Parallel()

	harness := newRig(t, flagruntime.Hooks{})
	harness.start()

	round := harness.feed(content(1, simpleObjs(t, 1)))

	stored, err := json.Marshal(harness.holder.Load().Status, jsonkit.Wire())
	require.NoError(t, err)

	var status map[string]jsontext.Value

	require.NoError(t, json.Unmarshal(stored, &status, jsonkit.Lenient()))

	assert.JSONEq(t, `{"outcome":"applied","code":"applied","detail":"","generation":1,"snapshot":1}`,
		string(status["lastReload"]), "the status carries the reload, and no event count")

	reported, err := json.Marshal(round, jsonkit.Wire())
	require.NoError(t, err)

	assert.JSONEq(t,
		`{"outcome":"applied","code":"applied","detail":"","generation":1,"snapshot":1,"events":1}`, string(reported))
}

// A first configuration that changes nothing must still be the baseline of pendingRestart.
func TestEngineFirstUnchangedBootstrapIsTheBaseline(t *testing.T) {
	t.Parallel()

	const first = "version: 2\nserver:\n  listeners:\n    - {name: api, address: \":8080\"}\n"

	harness := newRig(t, flagruntime.Hooks{})
	harness.start()

	before := harness.holder.Load()
	res := harness.reload(bootstrapFromYAML(t, first))

	assert.Equal(t, flagruntime.OutcomeIgnored, res.Outcome, "the first configuration changes nothing")
	assert.Same(t, before, harness.holder.Load())

	res = harness.reload(
		bootstrapFromYAML(t, "version: 2\nserver:\n  listeners:\n    - {name: api, address: \":9090\"}\n"),
	)

	assert.Equal(t, flagruntime.OutcomeApplied, res.Outcome)
	assert.Equal(t, []string{flagruntime.SettingServerListeners}, harness.holder.Load().Status.PendingRestart)
}

func TestEngineResultBeforeAnyRound(t *testing.T) {
	t.Parallel()

	harness := newRig(t, flagruntime.Hooks{})

	assert.Equal(t, flagruntime.RoundResult{}, harness.eng.Result())
}

// The configuration of a vetoed round is not the baseline of pendingRestart.
func TestVetoedBootstrapIsNotTheBaseline(t *testing.T) {
	t.Parallel()

	var veto atomic.Bool

	veto.Store(true)

	harness := newRig(t, flagruntime.Hooks{BeforeSwap: func(*flagruntime.Runtime) error {
		if veto.Load() {
			return errRefused
		}

		return nil
	}})
	harness.start()

	const template = "version: 2\nauth:\n  adminKeys: [%s]\nserver:\n  listeners:\n    - {name: api, address: \"%s\"}\n"

	vetoed := harness.reload(bootstrapFromYAML(t, fmt.Sprintf(template, "k1", ":8080")))

	assert.Equal(t, flagruntime.CodeVetoed, vetoed.Code)

	veto.Store(false)

	// the first accepted configuration has another listener: it is the baseline, so nothing is pending
	accepted := harness.reload(bootstrapFromYAML(t, fmt.Sprintf(template, "k2", ":9090")))

	assert.Equal(t, flagruntime.OutcomeApplied, accepted.Outcome)
	assert.Empty(t, harness.holder.Load().Status.PendingRestart)

	harness.reload(bootstrapFromYAML(t, fmt.Sprintf(template, "k3", ":7070")))

	assert.Equal(t, []string{flagruntime.SettingServerListeners}, harness.holder.Load().Status.PendingRestart)
}

func TestEngineEqualGenerationRule(t *testing.T) {
	t.Parallel()

	base := simpleObjs(t, 1)
	stale := func(reason string) flagruntime.Object {
		return flagruntime.Object{Kind: flagruntime.KindFlags, State: flagruntime.ObjectStale, Reason: reason}
	}
	withF1 := func(object flagruntime.Object) objs { return base.with(objs{"f1": object}) }

	tests := []struct {
		first          objs
		second         objs
		name           string
		wantOutcome    flagruntime.Outcome
		wantCode       string
		wantSetState   flagruntime.SetState
		wantSnapshot   uint64
		wantRunsSecond bool
	}{
		{
			name: "the same content again is ignored", first: base, second: base,
			wantOutcome: flagruntime.OutcomeIgnored, wantCode: flagruntime.CodeDuplicate,
			wantSetState: flagruntime.StateServing, wantSnapshot: 1,
		},
		{
			name:           "pending to ok is built",
			first:          withF1(flagruntime.Object{Kind: flagruntime.KindFlags, State: flagruntime.ObjectPending}),
			second:         base,
			wantOutcome:    flagruntime.OutcomeApplied,
			wantCode:       flagruntime.CodeApplied,
			wantSetState:   flagruntime.StateServing,
			wantSnapshot:   2,
			wantRunsSecond: true,
		},
		{
			name:           "missing to ok is built",
			first:          withF1(flagruntime.Object{Kind: flagruntime.KindFlags, State: flagruntime.ObjectMissing}),
			second:         base,
			wantOutcome:    flagruntime.OutcomeApplied,
			wantCode:       flagruntime.CodeApplied,
			wantSetState:   flagruntime.StateServing,
			wantSnapshot:   2,
			wantRunsSecond: true,
		},
		{
			name: "stale to ok is built", first: withF1(stale("etag")), second: base,
			wantOutcome: flagruntime.OutcomeApplied, wantCode: flagruntime.CodeApplied,
			wantSetState: flagruntime.StateServing, wantSnapshot: 2, wantRunsSecond: true,
		},
		{
			name: "ok to stale is built and keeps the last good flags", first: base, second: withF1(stale("etag")),
			wantOutcome: flagruntime.OutcomeApplied, wantCode: flagruntime.CodeApplied,
			wantSetState: flagruntime.StateDegraded, wantSnapshot: 2, wantRunsSecond: true,
		},
		{
			name: "ok to missing is built", first: base,
			second:      withF1(flagruntime.Object{Kind: flagruntime.KindFlags, State: flagruntime.ObjectMissing}),
			wantOutcome: flagruntime.OutcomeApplied, wantCode: flagruntime.CodeApplied,
			wantSetState: flagruntime.StateDegraded, wantSnapshot: 2, wantRunsSecond: true,
		},
		{
			name: "ok to pending is built", first: base,
			second:      withF1(flagruntime.Object{Kind: flagruntime.KindFlags, State: flagruntime.ObjectPending}),
			wantOutcome: flagruntime.OutcomeApplied, wantCode: flagruntime.CodeApplied,
			wantSetState: flagruntime.StateDegraded, wantSnapshot: 2, wantRunsSecond: true,
		},
		{
			name: "a new reason of the same state is built", first: withF1(stale("one")), second: withF1(stale("two")),
			wantOutcome: flagruntime.OutcomeApplied, wantCode: flagruntime.CodeApplied,
			wantSetState: flagruntime.StatePending, wantSnapshot: 2, wantRunsSecond: true,
		},
		{
			name:  "stale to ok with other bytes is built: nothing carried content on the stale side",
			first: withF1(stale("etag")), second: withF1(flagsObj(2, "x", "y")),
			wantOutcome: flagruntime.OutcomeApplied, wantCode: flagruntime.CodeApplied,
			wantSetState: flagruntime.StateServing, wantSnapshot: 2, wantRunsSecond: true,
		},
		{
			name:  "another checksum for a name where both sides carry content is a conflict",
			first: base, second: withF1(flagsObj(2, "x", "y")),
			wantOutcome: flagruntime.OutcomeRejected, wantCode: flagruntime.CodeGenerationConflict,
			wantSetState: flagruntime.StateServing, wantSnapshot: 1,
		},
		{
			name:         "an additional object is a conflict",
			first:        base,
			second:       base.with(objs{extraName: flagsObj(1, "z")}),
			wantOutcome:  flagruntime.OutcomeRejected,
			wantCode:     flagruntime.CodeGenerationConflict,
			wantSetState: flagruntime.StateServing,
			wantSnapshot: 1,
		},
		{
			name: "a missing object is a conflict", first: base.with(objs{extraName: flagsObj(1, "z")}), second: base,
			wantOutcome: flagruntime.OutcomeRejected, wantCode: flagruntime.CodeGenerationConflict,
			wantSetState: flagruntime.StateServing, wantSnapshot: 1,
		},
		{
			name: "another object of the same count is a conflict", first: base,
			second:      base.without("f1").with(objs{"f9": flagsObj(1, "x", "y")}),
			wantOutcome: flagruntime.OutcomeRejected, wantCode: flagruntime.CodeGenerationConflict,
			wantSetState: flagruntime.StateServing, wantSnapshot: 1,
		},
		{
			name: "another kind for a name is a conflict", first: base,
			second:      withF1(obj(flagruntime.KindFlagSets, flagsYAML(1, "x"))),
			wantOutcome: flagruntime.OutcomeRejected, wantCode: flagruntime.CodeGenerationConflict,
			wantSetState: flagruntime.StateServing, wantSnapshot: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			harness := newRig(t, flagruntime.Hooks{})
			harness.start()

			harness.feed(content(5, tt.first))

			before := harness.holder.Load()
			res := harness.feed(content(5, tt.second))
			after := harness.holder.Load()

			assert.Equal(t, tt.wantOutcome, res.Outcome)
			assert.Equal(t, tt.wantCode, res.Code)
			assert.Equal(t, tt.wantSnapshot, after.Snapshot)
			assert.Equal(t, uint64(5), after.Generation)

			if tt.wantRunsSecond {
				assert.NotSame(t, before, after)
			} else {
				assert.Same(t, before, after, "nothing is stored")
			}

			set, ok := routedSet(after, keyA)
			require.True(t, ok)
			assert.Equal(t, tt.wantSetState, set.State)
		})
	}
}

// A name that changes kind between two generations is first reported with the kind of its fallback bytes while the
// new object is failing, and later with its new kind, at the same generation. That is a state change of the object,
// not another document: the engine applies it, and the new document is served without a third generation.
func TestKindChange_RecoversAtTheSameGeneration(t *testing.T) {
	t.Parallel()

	harness := newRig(t, flagruntime.Hooks{})
	harness.start()

	flags := flagsObj(1, "f")
	doc := setsObj(t, fset("z", src(flagsName), "key-z"))
	moved := setsObj(t, fset("moved", src(flagsName), "key-moved"))

	// generation 1: sharedName is a flags object
	first := objs{flagsName: flags, sharedName: flags, setsName: doc}
	require.Equal(t, flagruntime.OutcomeApplied, harness.feed(content(1, first)).Outcome)

	// generation 2, first snapshot: the document lists sharedName as a document, its fetch failed, so it is stale and
	// still carries the flags (kind flags)
	stalled := first.with(objs{sharedName: stale(&flags)})
	require.Equal(t, flagruntime.OutcomeApplied, harness.feed(content(2, stalled)).Outcome)

	// generation 2, second snapshot: the document arrived, with its own kind
	res := harness.feed(content(2, first.with(objs{sharedName: moved})))
	assert.Equal(t, flagruntime.OutcomeApplied, res.Outcome, res.Detail)
	assert.Equal(t, flagruntime.CodeApplied, res.Code)

	run := harness.holder.Load()

	for _, key := range []string{"key-z", "key-moved"} {
		_, ok := routedSet(run, key)
		assert.True(t, ok, key)
	}
}

// Two objects that both carry their current content, with other kinds at the same generation, are a conflict: the
// document of that generation is not the one that runs.
func TestKindChange_BothCurrentIsAConflict(t *testing.T) {
	t.Parallel()

	harness := newRig(t, flagruntime.Hooks{})
	harness.start()

	doc := setsObj(t, fset("z", src(flagsName), "key-z"))
	moved := setsObj(t, fset("moved", src(flagsName), "key-moved"))

	require.Equal(
		t,
		flagruntime.OutcomeApplied,
		harness.feed(
			content(1, objs{flagsName: flagsObj(1, "f"), sharedName: flagsObj(1, "g"), setsName: doc}),
		).Outcome,
	)

	res := harness.feed(content(1, objs{flagsName: flagsObj(1, "f"), sharedName: moved, setsName: doc}))

	assert.Equal(t, flagruntime.OutcomeRejected, res.Outcome)
	assert.Equal(t, flagruntime.CodeGenerationConflict, res.Code)
}

// A round reports whether it stored the content it took. A round that stores a bootstrap change (an admin key) and
// rejects the content of its revision is an applied round, but not a content decision: whoever saves the applied
// content must not save that revision.
func TestRoundResultSaysWhetherTheContentWasStored(t *testing.T) {
	t.Parallel()

	gate := make(chan struct{})
	entered := make(chan struct{}, 1)

	harness := newRig(t, flagruntime.Hooks{AfterRound: func(res flagruntime.RoundResult) {
		if res.Revision == 1 {
			entered <- struct{}{}

			<-gate
		}
	}})
	harness.start()

	// registered after the rig: the gate opens before the rig stops the engine
	t.Cleanup(func() {
		select {
		case <-gate:
		default:
			close(gate)
		}
	})

	harness.eng.Submit(revision(content(1, simpleObjs(t, 1)), 1))

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "the engine did not end its first round")
	}

	// both wait while the engine is held: the next round takes the rejected content and the bootstrap file together
	bad := revision(content(2, simpleObjs(t, 2).with(objs{"f1": {Kind: flagruntime.KindFlags, State: objectBogus}})), 2)
	harness.eng.Submit(bad)
	harness.eng.Reload(bootstrapFromYAML(t, "version: 2\nauth:\n  adminKeys: [CANARY-ADMIN-KEY-2]\n"))

	close(gate)

	first := harness.nextRound()
	assert.Equal(t, uint64(1), first.Revision)
	assert.True(t, first.ContentApplied, "the first round stored its content")

	second := harness.nextRound()
	assert.Equal(t, uint64(2), second.Revision)
	assert.Equal(t, flagruntime.OutcomeApplied, second.Outcome, "the bootstrap change was stored")
	assert.False(t, second.ContentApplied, "the content of the revision was not")
	assert.Equal(t, uint64(1), harness.holder.Load().Generation, "the runtime still runs the first generation")
}

func revision(c *flagruntime.Content, n uint64) *flagruntime.Content {
	c.Revision = n

	return c
}

// await runs Await in a goroutine and returns the channel of its answer.
func await(t *testing.T, eng *flagruntime.Engine, holder *flagruntime.Holder, rev uint64) chan flagruntime.Reload {
	t.Helper()

	out := make(chan flagruntime.Reload, 1)

	go func() {
		got, err := eng.Await(t.Context(), rev)
		assert.NoError(t, err)

		// what the call answers is what the runtime serves: the recovered flags are there when it returns
		flagSet, ok := holder.Load().FlagSets["a"]
		assert.True(t, ok && flagSet.Flags != nil)

		if ok {
			assert.Contains(t, flagSet.Flags, "x", "the flags served when the call returned")
		}

		out <- got
	}()

	return out
}

// Await waits for the revision of a snapshot, not for a generation: an object that recovers at the generation the
// runtime already serves is a revision of its own, decided only when the engine applied it, and the engine that
// keeps the latest content only answers the waiters of the revisions it dropped.
func TestEngineAwaitsTheRevision(t *testing.T) {
	t.Parallel()

	gate := make(chan struct{})
	entered := make(chan struct{}, 8)

	harness := newRig(t, flagruntime.Hooks{BeforeSwap: func(candidate *flagruntime.Runtime) error {
		if candidate.Snapshot >= 2 {
			entered <- struct{}{}

			<-gate
		}

		return nil
	}})
	harness.start()

	// registered after the rig: the cleanups run last in, first out, so the gate opens before the rig stops the
	// engine, and a run that failed ends at once
	t.Cleanup(func() {
		select {
		case <-gate:
		default:
			close(gate)
		}
	})

	stale := flagruntime.Object{Kind: flagruntime.KindFlags, State: flagruntime.ObjectStale, Reason: "gone"}
	res := harness.feed(revision(content(1, simpleObjs(t, 1).with(objs{"f1": stale})), 1))
	require.Equal(t, flagruntime.OutcomeApplied, res.Outcome)

	applied, err := harness.eng.Await(t.Context(), 1)
	require.NoError(t, err)
	assert.Equal(t, flagruntime.OutcomeApplied, applied.Outcome)

	// the object recovers at the same generation: the runtime serves generation 1 all along, the revision 2 is not
	// decided before the engine applied it
	harness.eng.Submit(revision(content(1, simpleObjs(t, 1)), 2))

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "the engine did not reach the swap")
	}

	// a call that is cancelled while the engine is paused is not answered with a decision: there is none yet
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()

	_, err = harness.eng.Await(cancelled, 2)
	require.ErrorIs(t, err, context.Canceled, "the recovery is not decided before the engine applied it")

	waited := await(t, harness.eng, harness.holder, 2)

	assert.Empty(t, harness.holder.Load().FlagSets["a"].Flags, "the flag set serves no flag before the apply")

	// the revisions 3 and 4 wait while the engine is paused: it keeps the latest, and both waiters are answered
	harness.eng.Submit(revision(content(2, simpleObjs(t, 2)), 3))
	harness.eng.Submit(revision(content(3, simpleObjs(t, 3)), 4))

	third, fourth := await(t, harness.eng, harness.holder, 3), await(t, harness.eng, harness.holder, 4)

	close(gate)

	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()

	for name, ch := range map[string]chan flagruntime.Reload{"2": waited, "3": third, "4": fourth} {
		select {
		case got := <-ch:
			assert.Equal(t, flagruntime.OutcomeApplied, got.Outcome, "revision "+name)
		case <-deadline.C:
			require.FailNow(t, "a call did not return", "revision %s", name)
		}
	}

	assert.Contains(t, harness.holder.Load().FlagSets["a"].Flags, "x", "the flag set serves the recovered flags")
}

// A content the engine rejects is a decision too, with its code; a cancelled context ends the wait.
func TestEngineAwaitRejectedAndCancelled(t *testing.T) {
	t.Parallel()

	harness := newRig(t, flagruntime.Hooks{})
	harness.start()

	res := harness.feed(revision(content(1, simpleObjs(t, 1)), 1))
	require.Equal(t, flagruntime.OutcomeApplied, res.Outcome)

	bad := revision(content(2, simpleObjs(t, 2).with(objs{"f1": {Kind: flagruntime.KindFlags, State: objectBogus}})), 2)
	res = harness.feed(bad)
	require.Equal(t, flagruntime.OutcomeRejected, res.Outcome)

	rejected, err := harness.eng.Await(t.Context(), 2)
	require.NoError(t, err)
	assert.Equal(t, flagruntime.OutcomeRejected, rejected.Outcome)
	assert.Equal(t, flagruntime.CodeInvalidContent, rejected.Code)

	none, err := harness.eng.Await(t.Context(), 0)
	require.NoError(t, err, "revision 0 has nothing to wait for")
	assert.Equal(t, flagruntime.OutcomeApplied, none.Outcome)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err = harness.eng.Await(ctx, 9)
	require.ErrorIs(t, err, context.Canceled)
}

// The decision of a revision comes with the generation the engine served when it decided: a swap that is stored after
// the decision, and before the caller looks at the runtime, does not change the answer.
func TestEngineAwaitDecisionHoldsTheGenerationOfTheDecision(t *testing.T) {
	t.Parallel()

	gate := make(chan struct{})
	entered := make(chan struct{}, 8)

	harness := newRig(t, flagruntime.Hooks{AfterSwap: func(_ context.Context, candidate *flagruntime.Runtime) {
		if candidate.Generation >= 2 {
			entered <- struct{}{}

			<-gate
		}
	}})
	harness.start()

	// registered after the rig: the gate opens before the rig stops the engine
	t.Cleanup(func() {
		select {
		case <-gate:
		default:
			close(gate)
		}
	})

	res := harness.feed(revision(content(1, simpleObjs(t, 1)), 1))
	require.Equal(t, flagruntime.OutcomeApplied, res.Outcome)

	// the generation 2 is stored, and the engine is held before it ends the round: the decision of the revision 1 is
	// the last one
	harness.eng.Submit(revision(content(2, simpleObjs(t, 2)), 2))

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "the engine did not reach the swap")
	}

	require.Equal(t, uint64(2), harness.holder.Load().Generation, "the runtime already serves the generation 2")

	first, err := harness.eng.AwaitDecision(t.Context(), 1)
	require.NoError(t, err)
	assert.Equal(t, flagruntime.OutcomeApplied, first.Reload.Outcome)
	assert.Equal(t, uint64(1), first.Reload.Generation)
	assert.Equal(t, uint64(1), first.Running, "the generation of the decision, not the one stored since")

	close(gate)

	second, err := harness.eng.AwaitDecision(t.Context(), 2)
	require.NoError(t, err)
	assert.Equal(t, uint64(2), second.Running)
}

func namedSets(names ...string) []flagspec.FlagSet {
	out := make([]flagspec.FlagSet, 0, len(names))
	for _, name := range names {
		out = append(out, fset(name, src("f1"), "key-"+name))
	}

	return out
}

func TestWithdrawnListIsBoundedAndNewestKept(t *testing.T) {
	t.Parallel()

	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{WithdrawnCap: 3})
	base := objs{"f1": flagsObj(1, "x")}
	all := []string{"s1", "s2", "s3", "s4", "s5", "s6"}

	steps := []struct {
		name string
		sets []string
		want []flagruntime.WithdrawnSet
	}{
		{name: "all present", sets: all, want: nil},
		{
			name: "one removed", sets: []string{"s2", "s3", "s4", "s5", "s6"},
			want: []flagruntime.WithdrawnSet{{Name: "s1", Generation: 2}},
		},
		{
			name: "two more removed in one generation",
			sets: []string{"s4", "s5", "s6"},
			want: []flagruntime.WithdrawnSet{
				{Name: "s1", Generation: 2},
				{Name: "s2", Generation: 3},
				{Name: "s3", Generation: 3},
			},
		},
		{
			name: "the cap drops the oldest",
			sets: []string{"s6"},
			want: []flagruntime.WithdrawnSet{
				{Name: "s3", Generation: 3},
				{Name: "s4", Generation: 4},
				{Name: "s5", Generation: 4},
			},
		},
		{
			name: "a flag set that returns leaves the list", sets: []string{"s4", "s6"},
			want: []flagruntime.WithdrawnSet{{Name: "s3", Generation: 3}, {Name: "s5", Generation: 4}},
		},
	}

	for idx, step := range steps {
		built := buildAndCommit(
			t,
			builder,
			content(uint64(idx+1), base.with(objs{setsName: setsObj(t, namedSets(step.sets...)...)})),
		)

		assert.Len(t, built.Runtime.FlagSets, len(step.sets), step.name)

		if step.want == nil {
			assert.Empty(t, built.Runtime.Status.Withdrawn, step.name)
		} else {
			assert.Equal(t, step.want, built.Runtime.Status.Withdrawn, step.name)
		}
	}
}

func TestWithdrawnSetsEmitARemovedEventAndFreeTheirKeys(t *testing.T) {
	t.Parallel()

	harness := newRig(t, flagruntime.Hooks{}, flagruntime.WithWithdrawnCap(2))
	harness.start()

	base := objs{"f1": flagsObj(1, "x")}

	harness.feed(content(1, base.with(objs{setsName: setsObj(t, namedSets("a", "b")...)})))
	harness.nextChange()
	harness.nextChange()

	harness.feed(content(2, base.with(objs{setsName: setsObj(t, namedSets("b")...)})))

	removed := harness.nextChange()

	assert.Equal(t, "a", removed.FlagSet)
	assert.True(t, removed.Removed)

	current := harness.holder.Load()

	_, routed := routedSet(current, "key-a")
	assert.False(t, routed, "the key of a withdrawn flag set is unknown")
	assert.Equal(t, []flagruntime.WithdrawnSet{{Name: "a", Generation: 2}}, current.Status.Withdrawn)

	harness.feed(
		content(3, base.with(objs{setsName: setsObj(t, fset("c", src("f1"), "key-a"), fset("b", src("f1"), "key-b"))})),
	)

	owner, routed := routedSet(harness.holder.Load(), "key-a")
	require.True(t, routed)
	assert.Equal(t, "c", owner.Name, "the freed key goes to the new flag set")
}

// A change that needs a restart is logged once, by name, at warn level; the same change in the next reload, and a
// change of the admin keys alone, say nothing more.
func TestEngineBootstrapPendingRestartIsLogged(t *testing.T) {
	t.Parallel()

	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	rig := newRigLogger(t, logger, flagruntime.Hooks{},
		flagruntime.WithInitialBootstrap(bootstrapFromYAML(t, bootstrapBase)))
	rig.start()
	rig.feed(content(1, simpleObjs(t, 1)))

	changed := bootstrapBase + "exporters: {e: {type: file, path: " + valueNeverLogged + "}}\n"

	rig.reload(bootstrapFromYAML(t, changed))
	rig.reload(bootstrapFromYAML(t, changed))

	var got []map[string]any

	for _, entry := range logs.All() {
		if entry.Level == slog.LevelWarn && strings.Contains(entry.Message, "need a restart") {
			got = append(got, entry.ContextMap())
		}
	}

	assert.Equal(t, []map[string]any{{"component": "engine", "settings": []string{flagruntime.SettingExporters}}}, got)

	for _, entry := range logs.All() {
		assert.NotContains(t, entry.Message+fmt.Sprint(entry.ContextMap()), valueNeverLogged, "a value is never logged")
	}
}
