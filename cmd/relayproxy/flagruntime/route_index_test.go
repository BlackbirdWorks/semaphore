package flagruntime_test

import (
	"encoding/base64"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/controlplane"
)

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
	out := []string{key, key + "x", key + " ", " " + key, key + "\x00", strings.ToUpper(key), strings.ToLower(key),
		key + key, ""}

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

	const uuidKey = "0b3c1a52-9f1e-4d5a-8f0e-2a6d7c1b9e44"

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

			var sets []controlplane.FlagSet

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
		out.WriteString("    - " + item + "\n")
	}

	return out.String()
}

// Generations swap while requests are routed: every request sees one whole generation (the key it asks for routes as
// that generation's maps say), a key that a generation removes stops working with it and a key it adds works with it.
func TestRoute_IndexAcrossGenerations(t *testing.T) {
	t.Parallel()

	generation := func(round int) *flagruntime.Content {
		return content(uint64(round), objs{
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

	const uuidKey = "9b2f6c52-7d0e-4f0e-8a51-0f3c2f8d6a11"

	env := map[string]string{"KEY_B64": base64.StdEncoding.EncodeToString([]byte(uuidKey))}
	opts := bootstrap.LoadOptions{LookupEnv: func(name string) (string, bool) {
		value, ok := env[name]

		return value, ok
	}}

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
