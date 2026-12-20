package flagruntime_test

import (
	"bytes"
	"context"
	"encoding/base64"
	jsonv2 "encoding/json/v2"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// recordingHandler keeps every record that is logged, to scan it for a key: the message, the attributes of the
// record, and the attributes and groups that were bound to the logger with With and WithGroup.
type recordingHandler struct {
	records *[]string
	mu      *sync.Mutex
	groups  string
	bound   []string
}

func newRecordingHandler() recordingHandler {
	return recordingHandler{records: &[]string{}, mu: &sync.Mutex{}}
}

func (recordingHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h recordingHandler) Handle(
	_ context.Context,
	rec slog.Record, //nolint:gocritic // the slog.Handler signature
) error {
	var line bytes.Buffer

	_, _ = line.WriteString(rec.Message)

	for _, attr := range h.bound {
		_, _ = line.WriteString(" " + attr)
	}

	rec.Attrs(func(attr slog.Attr) bool {
		_, _ = line.WriteString(" " + h.groups + attr.Key + "=" + attr.Value.String())

		return true
	})

	h.mu.Lock()
	*h.records = append(*h.records, line.String())
	h.mu.Unlock()

	return nil
}

// WithAttrs returns a handler that writes the bound attributes with every record, as a real handler does.
func (h recordingHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	bound := append([]string(nil), h.bound...)
	for _, attr := range attrs {
		bound = append(bound, h.groups+attr.Key+"="+attr.Value.String())
	}

	h.bound = bound

	return h
}

// WithGroup returns a handler whose later attributes are prefixed by the group.
func (h recordingHandler) WithGroup(name string) slog.Handler {
	h.groups += name + "."

	return h
}

func (h recordingHandler) text() string {
	h.mu.Lock()
	defer h.mu.Unlock()

	var all bytes.Buffer
	for _, rec := range *h.records {
		_, _ = all.WriteString(rec + "\n")
	}

	return all.String()
}

// routeRig starts an engine on a content and returns it with the running runtime.
func routeRig(t *testing.T, handler slog.Handler, first *flagruntime.Content) *rig {
	t.Helper()

	harness := newRigLogger(t, slog.New(handler), flagruntime.Hooks{})
	harness.start()

	res := harness.feed(first)
	require.Equal(t, flagruntime.OutcomeApplied, res.Outcome, res.Detail)

	return harness
}

// Every kind of key resolves to the route the HTTP layer maps to a status: a known key to its flag set, an unknown
// key and the empty key to 401, an admin key to no flag set, a key of a pending flag set (a placeholder) to the
// upstream style empty answers. The error of a route is a sentinel and never holds the key.
func TestRoute_Kinds(t *testing.T) {
	t.Parallel()

	harness := routeRig(t, slog.DiscardHandler, content(1, objs{
		flagsName: flagsObj(1, "f"),
		setsName: setsObj(t,
			fset("live", src(flagsName), keyA, keyB),
			fset(pendingSet, src("nope"), "key-pending")),
	}))
	harness.eng.Reload(bootstrapFromYAML(t, "auth:\n  adminKeys:\n    - "+adminOne+"\n"))
	harness.nextRound()

	run := harness.holder.Load()

	tests := []struct {
		wantErr      error
		name         string
		key          string
		wantFlagSet  string
		wantRouteStr string
		wantState    flagruntime.SetState
		wantRoute    flagruntime.Route
	}{
		{
			name:         "known key",
			key:          keyA,
			wantRoute:    flagruntime.RouteFlagSet,
			wantFlagSet:  "live",
			wantState:    flagruntime.StateServing,
			wantRouteStr: "flagSet",
		},
		{
			name:         "second key of the same set",
			key:          keyB,
			wantRoute:    flagruntime.RouteFlagSet,
			wantFlagSet:  "live",
			wantState:    flagruntime.StateServing,
			wantRouteStr: "flagSet",
		},
		{
			name:         "pending flag set",
			key:          "key-pending",
			wantRoute:    flagruntime.RoutePending,
			wantFlagSet:  pendingSet,
			wantState:    flagruntime.StatePending,
			wantErr:      flagruntime.ErrFlagSetUnavailable,
			wantRouteStr: pendingSet,
		},
		{name: "admin key", key: adminOne, wantRoute: flagruntime.RouteAdmin, wantRouteStr: "admin"},
		{
			name: "unknown key", key: "nobody", wantRoute: flagruntime.RouteUnknown, wantErr: flagruntime.ErrUnknownKey,
			wantRouteStr: unknownStr,
		},
		{
			name: "empty key", key: "", wantRoute: flagruntime.RouteUnknown, wantErr: flagruntime.ErrUnknownKey,
			wantRouteStr: unknownStr,
		},
		{
			name:         "prefix of a key",
			key:          keyA[:3],
			wantRoute:    flagruntime.RouteUnknown,
			wantErr:      flagruntime.ErrUnknownKey,
			wantRouteStr: unknownStr,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set, route := run.Route(tt.key)
			assert.Equal(t, tt.wantRoute, route)
			assert.Equal(t, tt.wantRouteStr, route.String())
			assert.Equal(t, tt.wantErr, route.Err())

			if tt.wantFlagSet == "" {
				assert.Nil(t, set)

				return
			}

			require.NotNil(t, set)
			assert.Equal(t, tt.wantFlagSet, set.Name)
			assert.Equal(t, tt.wantState, set.State, "the state of the flag set the key routes to")
		})
	}
}

// An out-of-range route is unknown: the HTTP layer never maps a route to a success by accident.
func TestRoute_UnknownValue(t *testing.T) {
	t.Parallel()

	assert.Equal(t, unknownStr, flagruntime.Route(200).String())
	assert.Equal(t, flagruntime.ErrUnknownKey, flagruntime.Route(200).Err())
}

// A valid key of an unavailable flag set follows upstream: a single evaluation says the flag is not found, a bulk
// evaluation is valid and empty, the listings are empty and the change hash is the one of the empty set.
func TestRoute_PendingFlagSetAnswers(t *testing.T) {
	t.Parallel()

	harness := routeRig(t, slog.DiscardHandler, content(1, objs{
		setsName: setsObj(t, fset(pendingSet, src("not-listed"), "key-pending")),
	}))

	set, route := harness.holder.Load().Route("key-pending")
	require.Equal(t, flagruntime.RoutePending, route)
	require.NotNil(t, set)
	assert.Equal(t, flagruntime.StatePending, set.State)

	eval := flagruntime.NewEvaluator(newService(t), nil)
	ctx := ffcontext.NewEvaluationContext("u")

	single, err := eval.RawVariation(t.Context(), set, "any", ctx, nil)
	require.ErrorIs(t, err, flagruntime.ErrFlagNotPresent)
	assert.Equal(t, flagdef.ErrorCodeFlagNotFound, single.ErrorCode)
	assert.Equal(t, flagdef.ReasonError, single.Reason)

	all := eval.AllFlagsState(t.Context(), set, ctx)
	assert.True(t, all.IsValid())
	assert.Equal(t, `{"valid":true}`, mustJSON(t, all))
	assert.Empty(t, set.Configuration(nil))

	empty, err := (*flagruntime.FlagSet)(nil).Change()
	require.NoError(t, err)

	change, err := set.Change()
	require.NoError(t, err)
	assert.Equal(t, empty, change)
}

// A flag set whose file was removed leaves the routing table in that generation: its keys are unknown at once and
// another flag set can hold them in the same generation. A key rotation (both keys listed) never fails the
// surviving key.
func TestRoute_RemovalReuseAndRotation(t *testing.T) {
	t.Parallel()

	flags := flagsObj(1, "f")
	harness := routeRig(t, slog.DiscardHandler, content(1, objs{
		flagsName: flags,
		setsName:  setsObj(t, fset("old", src(flagsName), keyA), fset("other", src(flagsName), keyB)),
	}))

	routeOf := func(key string) (string, flagruntime.Route) {
		set, route := harness.holder.Load().Route(key)
		if set == nil {
			return "", route
		}

		return set.Name, route
	}

	name, route := routeOf(keyA)
	assert.Equal(t, "old", name)
	assert.Equal(t, flagruntime.RouteFlagSet, route)

	// generation 2: rotation overlap, both keys of the flag set "other" are listed; "old" is removed and its key is
	// taken over by "new" in the same generation
	harness.feed(content(2, objs{
		flagsName: flags,
		setsName:  setsObj(t, fset("other", src(flagsName), keyB, "key-b2"), fset("new", src(flagsName), keyA)),
	}))

	for _, key := range []string{keyB, "key-b2"} {
		name, route = routeOf(key)
		assert.Equal(t, "other", name, key)
		assert.Equal(t, flagruntime.RouteFlagSet, route, key)
	}

	name, route = routeOf(keyA)
	assert.Equal(t, "new", name, "the key of the removed flag set is reusable at once")
	assert.Equal(t, flagruntime.RouteFlagSet, route)

	// generation 3: the first key of the rotation is dropped; the surviving one never stops working, and the key
	// of a set that is removed is unknown in that generation
	harness.feed(content(3, objs{
		flagsName: flags,
		setsName:  setsObj(t, fset("other", src(flagsName), "key-b2")),
	}))

	name, route = routeOf("key-b2")
	assert.Equal(t, "other", name)
	assert.Equal(t, flagruntime.RouteFlagSet, route)

	for _, key := range []string{keyA, keyB} {
		name, route = routeOf(key)
		assert.Empty(t, name, key)
		assert.Equal(t, flagruntime.RouteUnknown, route, key)
	}

	assert.Equal(t, []flagruntime.WithdrawnSet{{Name: "old", Generation: 2}, {Name: "new", Generation: 3}},
		harness.holder.Load().Status.Withdrawn)
}

// No API key ever shows in an error, in the status or in what the engine logs: the canary key is written in a
// valid flag set, in a rejected entry, and in a duplicate, and is searched in the JSON of the status, the result of
// the round, the errors of the routes and every log record.
func TestRoute_KeyIsNeverExposed(t *testing.T) {
	t.Parallel()

	handler := newRecordingHandler()
	canaryDup := secretCanary() + "-dup"
	harness := routeRig(t, handler, content(1, objs{
		flagsName: flagsObj(1, "f"),
		setsName: setsObj(t,
			fset("good", src(flagsName), secretCanary(), canaryDup),
			fset("dup", src(flagsName), secretCanary()),
			fset("bad", src("missing-source"), secretCanary()+"-bad"),
			fset("", src(flagsName), secretCanary()+"-noname")),
	}))

	run := harness.holder.Load()
	status, err := jsonv2.Marshal(run.Status, jsonkit.Wire())
	require.NoError(t, err)

	result, err := jsonv2.Marshal(harness.eng.Result(), jsonkit.Wire())
	require.NoError(t, err)

	var routeErrors bytes.Buffer

	for _, key := range []string{secretCanary(), canaryDup, "unknown-" + secretCanary()} {
		_, route := run.Route(key)
		_, _ = routeErrors.WriteString(errText(route.Err()))
	}

	_, err = run.FlagSets["good"].Change()
	require.NoError(t, err)

	eval := flagruntime.NewEvaluator(newService(t), nil)
	_, evalErr := eval.RawVariation(t.Context(),
		run.FlagSets["good"],
		"no-such-flag",
		ffcontext.NewEvaluationContext(secretCanary()),
		nil,
	)

	for name, text := range map[string]string{
		"status": string(status), "round result": string(result), "route errors": routeErrors.String(),
		"logs": handler.text(), "evaluation error": errText(evalErr),
	} {
		assert.NotContains(t, text, secretCanary(), name)
	}

	assert.NotEmpty(t, status)
	assert.Contains(t, string(status), `"apiKeys":`, "the status carries counts, not keys")
	assert.Equal(t, 2, run.FlagSets["good"].APIKeys)
	assert.NotErrorIs(t, flagruntime.ErrUnknownKey, flagruntime.ErrFlagSetUnavailable)
}

// The recorder keeps what is bound to the logger as well as what a record carries: a key that is logged through
// logger.With, logger.WithGroup or a record attribute is in the text, so the assertions that a key is never logged
// cannot pass because the recorder dropped it.
func TestRecordingHandler_CapturesBoundAttributes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		log      func(logger *slog.Logger)
		name     string
		wantText string
	}{
		{
			name:     "attribute of the record",
			log:      func(logger *slog.Logger) { logger.Info("msg", slog.String("apiKey", secretCanary())) },
			wantText: "msg apiKey=" + secretCanary() + "\n",
		},
		{
			name:     "attribute bound with With",
			log:      func(logger *slog.Logger) { logger.With(slog.String("apiKey", secretCanary())).Info("msg") },
			wantText: "msg apiKey=" + secretCanary() + "\n",
		},
		{
			name: "attribute bound with With in a group",
			log: func(logger *slog.Logger) {
				logger.WithGroup("auth").With(slog.String("apiKey", secretCanary())).Info("msg", slog.String("k", "v"))
			},
			wantText: "msg auth.apiKey=" + secretCanary() + " auth.k=v\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			handler := newRecordingHandler()
			tt.log(slog.New(handler))

			assert.Equal(t, tt.wantText, handler.text())
		})
	}
}

// Plain string keys route whatever their shape: the lookup refuses a key longer than the longest configured key
// without hashing it, and a key that is a prefix, an extension or a one-byte change of a configured key is unknown.
func TestRoute_KeyShapes(t *testing.T) {
	t.Parallel()

	uuidKey := testsecret.Decode("MGIzYzFhNTItOWYxZS00ZDVhLThmMGUtMmE2ZDdjMWI5ZTQ0")
	plainKey := tenantKeyText
	oneByte := "k"
	spaced := "a key with spaces, and: punctuation/é"
	adminUID := "7d1c2e44-0a5b-4f63-9c1d-3b8e6a2f5d70"

	longKey := strings.Repeat("L", 4096)

	harness := routeRig(t, slog.DiscardHandler, content(1, objs{
		flagsName: flagsObj(1, "f"),
		setsName:  setsObj(t, fset("keyshape-set", src(flagsName), plainKey, uuidKey, oneByte, spaced, longKey)),
	}))
	harness.eng.Reload(bootstrapFromYAML(t, "auth:\n  adminKeys:\n    - "+adminUID+"\n"))
	harness.nextRound()

	run := harness.holder.Load()

	tests := []struct {
		name      string
		key       string
		wantRoute flagruntime.Route
	}{
		{name: "plain string key", key: plainKey, wantRoute: flagruntime.RouteFlagSet},
		{name: "UUID shaped key", key: uuidKey, wantRoute: flagruntime.RouteFlagSet},
		{name: "one byte key", key: oneByte, wantRoute: flagruntime.RouteFlagSet},
		{name: "spaces, punctuation and a non ASCII byte", key: spaced, wantRoute: flagruntime.RouteFlagSet},
		{name: "a long configured key still works", key: longKey, wantRoute: flagruntime.RouteFlagSet},
		{name: "UUID shaped admin key", key: adminUID, wantRoute: flagruntime.RouteAdmin},
		{name: "prefix of a key", key: plainKey[:len(plainKey)-1], wantRoute: flagruntime.RouteUnknown},
		{name: "extension of a key", key: plainKey + "x", wantRoute: flagruntime.RouteUnknown},
		{name: "last byte of a UUID changed", key: uuidKey[:len(uuidKey)-1] + "5", wantRoute: flagruntime.RouteUnknown},
		{name: "case of a key changed", key: strings.ToUpper(plainKey), wantRoute: flagruntime.RouteUnknown},
		{name: "last byte of the long key changed", key: longKey[:4095] + "M", wantRoute: flagruntime.RouteUnknown},
		{name: "longer than the longest key", key: longKey + "L", wantRoute: flagruntime.RouteUnknown},
		{name: "64 KiB", key: strings.Repeat("k", 64<<10), wantRoute: flagruntime.RouteUnknown},
		{name: "binary bytes", key: "\x00\xff\xfe", wantRoute: flagruntime.RouteUnknown},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, route := run.Route(tt.key)
			assert.Equal(t, tt.wantRoute, route)
		})
	}
}

// A runtime that the engine did not build has no index: the lookup reads its maps, with the same answers.
func TestRoute_RuntimeWithoutIndex(t *testing.T) {
	t.Parallel()

	uuidKey := testsecret.Decode("MGIzYzFhNTItOWYxZS00ZDVhLThmMGUtMmE2ZDdjMWI5ZTQ0")

	run := &flagruntime.Runtime{
		ByKey: map[string]*flagruntime.FlagSet{
			tenantKeyText: {Name: "keyshape-set", State: flagruntime.StateServing},
			uuidKey:       {Name: "waiting", State: flagruntime.StatePending},
		},
		AdminKeys: map[string]struct{}{adminKeyText: {}},
	}

	tests := []struct {
		name      string
		key       string
		wantRoute flagruntime.Route
	}{
		{name: "plain string key", key: tenantKeyText, wantRoute: flagruntime.RouteFlagSet},
		{name: "UUID shaped key of a pending set", key: uuidKey, wantRoute: flagruntime.RoutePending},
		{name: "plain admin key", key: adminKeyText, wantRoute: flagruntime.RouteAdmin},
		{name: "unknown key", key: "nobody", wantRoute: flagruntime.RouteUnknown},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, route := run.Route(tt.key)
			assert.Equal(t, tt.wantRoute, route)
		})
	}
}

// The keys the routing tests repeat.
const (
	adminKeyText  = "admin-key"
	tenantKeyText = "tenant-key"
)

// mapRoute is the lookup of the relay before the index: two map reads, a flag set key first.
func mapRoute(run *flagruntime.Runtime, key string) (*flagruntime.FlagSet, flagruntime.Route) {
	if key == "" {
		return run.Route("")
	}

	if fs, ok := run.ByKey[key]; ok {
		if fs.State == flagruntime.StatePending {
			return fs, flagruntime.RoutePending
		}

		return fs, flagruntime.RouteFlagSet
	}

	if _, ok := run.AdminKeys[key]; ok {
		return nil, flagruntime.RouteAdmin
	}

	return nil, flagruntime.RouteUnknown
}

// variants are the ways a client may present a key next to a configured one.
func variants(key string) []string {
	out := []string{
		key, key + "x", key + " ", " " + key, key + "\x00", strings.ToUpper(key), strings.ToLower(key),
		key + key, "",
	}

	if key != "" {
		out = append(out, key[:len(key)-1], key[1:])
	}

	for i := range len(key) {
		changed := []byte(key)
		changed[i] ^= 1
		out = append(out, string(changed))
	}

	return out
}

// For generations of every shape (no key, one, many; keys that share prefixes, differ in the last byte, differ in
// length; non ASCII, spaces; admin keys; a key shared by an admin key and a flag set; public flags beside keyed ones)
// the runtime routes every presented key as the maps of that runtime do.
func TestRoute_IndexMatchesMaps(t *testing.T) {
	t.Parallel()

	uuidKey := testsecret.Decode("MGIzYzFhNTItOWYxZS00ZDVhLThmMGUtMmE2ZDdjMWI5ZTQ0")

	tests := []struct {
		name  string
		sets  [][]string
		admin []string
	}{
		{name: "no keys at all", sets: [][]string{{}}},
		{name: "one key", sets: [][]string{{tenantKeyText}}},
		{name: "one UUID", sets: [][]string{{uuidKey}}},
		{name: "prefixes", sets: [][]string{{"key", "key-", "key-a"}, {"key-ab", "key-abc"}}},
		{name: "last byte", sets: [][]string{{uuidKey[:35] + "4", uuidKey[:35] + "5"}, {uuidKey[:35] + "6"}}},
		{name: "lengths", sets: [][]string{{"k", "kk", strings.Repeat("k", 300), strings.Repeat("k", 4096)}}},
		{name: "odd bytes", sets: [][]string{{"é-ключ", "with space", "A", "a"}}},
		{name: "public beside keyed", sets: [][]string{{tenantKeyText}, {}}, admin: []string{adminKeyText}},
		{name: "admin only", sets: [][]string{{}}, admin: []string{adminKeyText, uuidKey}},
		{
			name:  "key of an admin and a flag set",
			sets:  [][]string{{"shared-key", "extra-key"}},
			admin: []string{"shared-key"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var sets []flagspec.FlagSet

			for i, keys := range tt.sets {
				sets = append(sets, fset(fmt.Sprintf("set-%d", i), src(flagsName), keys...))
			}

			harness := routeRig(t, slog.DiscardHandler, content(1, objs{
				flagsName: flagsObj(1, "f"),
				setsName:  setsObj(t, sets...),
			}))

			if len(tt.admin) > 0 {
				harness.eng.Reload(bootstrapFromYAML(t, "auth:\n  adminKeys:\n"+yamlList(tt.admin)))
				harness.nextRound()
			}

			run := harness.holder.Load()

			var probes []string

			for _, keys := range tt.sets {
				for _, key := range keys {
					probes = append(probes, variants(key)...)
				}
			}

			for _, key := range tt.admin {
				probes = append(probes, variants(key)...)
			}

			probes = append(probes, "", "nobody", "\x00", strings.Repeat("z", 64<<10))

			for _, key := range probes {
				wantSet, wantRoute := mapRoute(run, key)
				gotSet, gotRoute := run.Route(key)

				require.Equal(t, wantRoute, gotRoute, "route of %q", key)
				require.Same(t, wantSet, gotSet, "flag set of %q", key)
			}
		})
	}
}

func yamlList(items []string) string {
	var out strings.Builder

	for _, item := range items {
		_, _ = out.WriteString("    - " + item + "\n")
	}

	return out.String()
}

// Generations swap while requests are routed: every request sees one whole generation (the key it asks for routes as
// that generation's maps say), a key that a generation removes stops working with it and a key it adds works with it.
func TestRoute_IndexAcrossGenerations(t *testing.T) {
	t.Parallel()

	generation := func(round int) *flagruntime.Content {
		return content(uint64(max(round, 0)), objs{
			flagsName: flagsObj(1, "f"),
			setsName: setsObj(t, fset("rotating", src(flagsName),
				fmt.Sprintf("key-%d", round), fmt.Sprintf("key-%d", round+1), "stable-key")),
		})
	}

	harness := routeRig(t, slog.DiscardHandler, generation(1))

	stop := make(chan struct{})

	var wg sync.WaitGroup

	for range 4 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}

				run := harness.holder.Load()
				for key := range run.ByKey {
					_, route := run.Route(key)
					assert.Equal(t, flagruntime.RouteFlagSet, route, "a key of the generation it was read from")
				}

				_, route := run.Route("stable-key")
				assert.Equal(t, flagruntime.RouteFlagSet, route)

				_, route = run.Route("nobody")
				assert.Equal(t, flagruntime.RouteUnknown, route)
			}
		})
	}

	for round := 2; round <= 60; round++ {
		res := harness.feed(generation(round))
		require.Equal(t, flagruntime.OutcomeApplied, res.Outcome, res.Detail)

		run := harness.holder.Load()

		_, route := run.Route(fmt.Sprintf("key-%d", round+1))
		assert.Equal(t, flagruntime.RouteFlagSet, route, "an added key works with its generation")

		_, route = run.Route(fmt.Sprintf("key-%d", round-1))
		assert.Equal(t, flagruntime.RouteUnknown, route, "a removed key stops with its generation")
	}

	close(stop)
	wg.Wait()
}

// An admin key read through fromEnvB64 is in the key index like any other: it routes as an admin key, and a key that
// differs from it by one byte is unknown.
func TestRoute_AdminKeyFromEnvB64(t *testing.T) {
	t.Parallel()

	uuidKey := testsecret.Decode("OWIyZjZjNTItN2QwZS00ZjBlLThhNTEtMGYzYzJmOGQ2YTEx")

	env := map[string]string{"KEY_B64": base64.StdEncoding.EncodeToString([]byte(uuidKey))}
	opts := bootstrap.LoadOptions{
		LookupEnv: func(name string) (string, bool) {
			value, ok := env[name]

			return value, ok
		},
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}

	harness := newRigLogger(t, slog.New(slog.DiscardHandler), flagruntime.Hooks{}, flagruntime.WithSecretOptions(opts))
	harness.start()

	res := harness.feed(content(1, objs{
		flagsName: flagsObj(1, "f"),
		setsName:  setsObj(t, fset("one", src(flagsName), tenantKeyText)),
	}))
	require.Equal(t, flagruntime.OutcomeApplied, res.Outcome, res.Detail)

	cfg, err := bootstrap.Parse([]byte("version: 2\nauth:\n  adminKeys: [{fromEnvB64: KEY_B64}]\n"), nil, opts)
	require.NoError(t, err)

	harness.eng.Reload(cfg)
	harness.nextRound()

	run := harness.holder.Load()

	tests := []struct {
		name      string
		key       string
		wantRoute flagruntime.Route
	}{
		{name: "the decoded admin key", key: uuidKey, wantRoute: flagruntime.RouteAdmin},
		{name: "last byte changed", key: uuidKey[:35] + "2", wantRoute: flagruntime.RouteUnknown},
		{name: "the encoded form is not a key", key: env["KEY_B64"], wantRoute: flagruntime.RouteUnknown},
		{name: "a flag set key still routes", key: tenantKeyText, wantRoute: flagruntime.RouteFlagSet},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, route := run.Route(tt.key)
			assert.Equal(t, tt.wantRoute, route)
		})
	}
}

func secretCanary() string {
	return testsecret.Decode("Y2FuYXJ5LTdmM2E5YzFlLXNlY3JldC1rZXk=")
}
