package flagruntime_test

import (
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
)

// Plain string keys route whatever their shape: the lookup refuses a key longer than the longest configured key
// without hashing it, and a key that is a prefix, an extension or a one-byte change of a configured key is unknown.
func TestRoute_KeyShapes(t *testing.T) {
	t.Parallel()

	const (
		uuidKey  = "0b3c1a52-9f1e-4d5a-8f0e-2a6d7c1b9e44"
		plainKey = tenantKeyText
		oneByte  = "k"
		spaced   = "a key with spaces, and: punctuation/é"
		adminUID = "7d1c2e44-0a5b-4f63-9c1d-3b8e6a2f5d70"
	)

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

	const uuidKey = "0b3c1a52-9f1e-4d5a-8f0e-2a6d7c1b9e44"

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
