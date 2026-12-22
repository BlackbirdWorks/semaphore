package integrationtests_test

import (
	"math"
	"testing"

	gofeatureflag "github.com/open-feature/go-sdk-contrib/providers/go-feature-flag/pkg"
	"github.com/open-feature/go-sdk/openfeature"
	"github.com/stretchr/testify/require"
)

// The tests of this file run the same flags through a provider that evaluates in its own process (the flags come from
// POST /v1/flag/configuration) and through a provider that asks the relay (remote evaluation): a flag works in process
// when both answer the same. The flags are in ../extras/flags-compat.yaml (flag set "go-compat" of the extras relay).
// What a 32-bit evaluator answers is pinned by TestCompat/Client32Bit (inprocess_compat_32bit_test.go): it runs
// TestCompat32BitChild (inprocess_compat_386_test.go) built for GOARCH=386 against the same relay.
const (
	compatSet      = "go-compat"
	compatFlags    = "flags-compat.yaml"
	compatSegments = "segments-compat.yaml"

	kindBool   = "bool"
	kindInt    = "int"
	kindFloat  = "float"
	kindString = "string"
	kindObject = "object"

	attrNumber  = "n"
	compatBig31 = int64(math.MaxInt32)
	// refusedReason is what the application sees for a flag the configuration route serves disabled.
	refusedReason = openfeature.DisabledReason

	tierVIP     = "vip"
	valueOff    = "off"
	codeDefault = "code-default"
	memberKey   = "alice"
)

// compatAnswer is what one provider answers for one flag: the value, its reason, and the error code of the evaluation.
type compatAnswer struct {
	Value  any
	Reason openfeature.Reason
	Err    openfeature.ErrorCode
}

// compatPair is the in-process provider and the remote provider on the compatibility flag set.
type compatPair struct {
	inProcess, remote *openfeature.Client
}

// compatRow is one flag evaluated by both providers, with what each must answer.
type compatRow struct {
	name, kind, flag, key string
	attrs                 map[string]any
	wantRemote, wantProc  compatAnswer
}

// publishCompat publishes the compatibility flag set once for all the rows that read it: a second publish would
// reload the relay while another row evaluates.
func publishCompat(t *testing.T) extrasEnv {
	t.Helper()

	env := extras(t, compatSet)
	env.publish(t, compatFlags, "compat-ready", compatSegments)

	return env
}

// newCompatPair starts both providers on the flag set that publishCompat published.
func newCompatPair(t *testing.T, env extrasEnv) compatPair {
	t.Helper()

	start := func(evalType gofeatureflag.EvaluationType) *openfeature.Client {
		provider := newExtrasProvider(t, env, evalType)
		domain := t.Name() + string(evalType)
		require.NoError(t, openfeature.SetNamedProviderAndWait(domain, provider))

		t.Cleanup(func() { shutdownProvider(t, provider) })

		return openfeature.NewClient(domain)
	}

	return compatPair{
		inProcess: start(gofeatureflag.EvaluationTypeInProcess),
		remote:    start(gofeatureflag.EvaluationTypeRemote),
	}
}

// answer evaluates the flag of that kind with the code default and returns the answer.
func answer(
	t *testing.T, client *openfeature.Client, kind, flag string, ctx openfeature.EvaluationContext,
) compatAnswer {
	t.Helper()

	switch kind {
	case kindBool:
		//nolint:errcheck // conformance test asserts details struct fields directly
		got, _ := client.BooleanValueDetails(t.Context(), flag, false, ctx)

		return compatAnswer{Value: got.Value, Reason: got.Reason, Err: got.ErrorCode}
	case kindInt:
		//nolint:errcheck // conformance test asserts details struct fields directly
		got, _ := client.IntValueDetails(t.Context(), flag, -7, ctx)

		return compatAnswer{Value: got.Value, Reason: got.Reason, Err: got.ErrorCode}
	case kindFloat:
		//nolint:errcheck // conformance test asserts details struct fields directly
		got, _ := client.FloatValueDetails(t.Context(), flag, -7.5, ctx)

		return compatAnswer{Value: got.Value, Reason: got.Reason, Err: got.ErrorCode}
	case kindString:
		//nolint:errcheck // conformance test asserts details struct fields directly
		got, _ := client.StringValueDetails(t.Context(), flag, codeDefault, ctx)

		return compatAnswer{Value: got.Value, Reason: got.Reason, Err: got.ErrorCode}
	case kindObject:
		//nolint:errcheck // conformance test asserts details struct fields directly
		got, _ := client.ObjectValueDetails(t.Context(), flag, codeDefault, ctx)

		return compatAnswer{Value: got.Value, Reason: got.Reason, Err: got.ErrorCode}
	default:
		require.FailNow(t, "unknown kind "+kind)

		return compatAnswer{}
	}
}

// numberRows is the four values of the check of the 32-bit module on each value type of a flag.
func numberRows() []struct {
	tag   string
	value int64
} {
	return []struct {
		tag   string
		value int64
	}{
		{tag: "max31m1", value: 1<<31 - 1},
		{tag: "p31", value: 1 << 31},
		{tag: "p32p1", value: 1<<32 + 1},
		{tag: "p53", value: 1 << 53},
	}
}

// refusedAnswer is what an in-process provider answers for a flag the route refuses: the code default of the kind (see
// answer) with the reason DISABLED.
func refusedAnswer(kind string) compatAnswer {
	switch kind {
	case kindInt:
		return compatAnswer{Value: int64(-7), Reason: refusedReason}
	case kindFloat:
		return compatAnswer{Value: -7.5, Reason: refusedReason}
	default:
		return compatAnswer{Value: codeDefault, Reason: refusedReason}
	}
}

// nestedWant is the value of the variation of compat_object_nested as a client decodes it: numbers inside an object or
// an array are floats, whatever their size.
func nestedWant() map[string]any {
	return map[string]any{"n": float64(3000000000), "list": []any{float64(3000000000), 1.5}}
}
