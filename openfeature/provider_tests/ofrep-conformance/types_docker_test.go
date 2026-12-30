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

	name := "driver_types_" + r.client.image + "_" + r.client.kind + ".json"
	fixture.Assert(t, driverFixtures, name, indented(t, out))
}

// indented is the JSON of a fixture, one entry on each line.
func indented(t require.TestingT, raw []byte) string {
	value := jsontext.Value(raw)
	require.NoError(t, value.Indent())

	return string(value) + "\n"
}
