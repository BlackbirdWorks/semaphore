//go:build docker

package ofrepconformance_test

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

// askedTypes are the clients of a GO Feature Flag provider whose answers to every flag asked as every type are pinned.
func (c providerClient) askedTypes() bool {
	return c.kind == kindGoff || c.inProcess() || c.kind == kindContrib
}

// typesFixtures holds the answers of each client that typesFeature asks, by client.
func typesFixtures() map[string]string {
	return map[string]string{
		"dotnet/goff-contrib":   "driver_types_dotnet_goff-contrib.json",
		"dotnet/goff-inprocess": "driver_types_dotnet_goff-inprocess.json",
		"dotnet/goff":           "driver_types_dotnet_goff.json",
		"go/goff-inprocess":     "driver_types_go_goff-inprocess.json",
		"go/goff":               "driver_types_go_goff.json",
		"java/goff-inprocess":   "driver_types_java_goff-inprocess.json",
		"java/goff":             "driver_types_java_goff.json",
		"js/goff-inprocess":     "driver_types_js_goff-inprocess.json",
		"js/goff":               "driver_types_js_goff.json",
	}
}

// typesFeature asks every flag as every type. Each client has a fixture of what it answers: how the remote and the in
// process mode of an image differ is the difference of their two fixtures.
func typesFeature(ctx context.Context, t *testing.T, r *driverRow) {
	t.Helper()

	sdk := r.start(ctx, t)
	got := map[string]string{}
	flags := []string{
		"bool_flag", "string_flag", "integer_flag", "float_flag", "object_flag", "disabled_flag", "enriched_flag",
		"no_such_flag",
	}

	for _, flag := range flags {
		for _, typ := range []string{typeBoolean, typeString, typeInteger, typeFloat, typeObject} {
			fallback, _ := defaultOf(typ)
			answer := sdk.evaluate(ctx, t, &evaluationRequest{
				FlagKey: flag, Type: typ, Default: fallback, Context: defaultContext(),
			})

			value, err := json.Marshal(answer.Value, jsonkit.Wire(), json.Deterministic(true))
			require.NoError(t, err)

			got[flag+" as "+typ] = fmt.Sprintf("value=%s variant=%s reason=%s error=%s",
				value, answer.Variant, answer.Reason, answer.ErrorCode)
		}
	}

	out, err := json.Marshal(got, jsonkit.Wire(), json.Deterministic(true))
	require.NoError(t, err)

	name, listed := typesFixtures()[r.client.String()]
	require.True(t, listed, "typesFixtures has no entry for %s", r.client)
	fixture.Assert(t, driverFixtures, name, indented(t, out))
}

// indented is the JSON of a fixture, one entry on each line.
func indented(t require.TestingT, raw []byte) string {
	value := jsontext.Value(raw)
	require.NoError(t, value.Indent())

	return string(value) + "\n"
}
