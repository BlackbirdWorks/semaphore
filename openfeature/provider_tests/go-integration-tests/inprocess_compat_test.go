package integrationtests_test

import (
	"fmt"
	"math"
	"testing"

	gofeatureflag "github.com/open-feature/go-sdk-contrib/providers/go-feature-flag/pkg"
	"github.com/open-feature/go-sdk/openfeature"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests of this file run the same flags through a provider that evaluates in its own process (the flags come from
// POST /v1/flag/configuration) and through a provider that asks the relay (remote evaluation): a flag works in process
// when both answer the same. The flags are in ../extras/flags-compat.yaml (flag set "go-compat" of the extras relay).
// Run the test binary built for a 32-bit target (GOARCH=386) against the same relay to see what a 32-bit evaluator
// answers.
const (
	compatSet      = "go-compat"
	compatFlags    = "flags-compat.yaml"
	compatSegments = "segments-compat.yaml"

	kindBool   = "bool"
	kindInt    = "int"
	kindFloat  = "float"
	kindString = "string"

	attrNumber  = "n"
	compatBig31 = int64(math.MaxInt32)
	// refusedReason is what the application sees for a flag the configuration route serves disabled.
	refusedReason = openfeature.DisabledReason

	tierVIP     = "vip"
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

func newCompatPair(t *testing.T) compatPair {
	t.Helper()

	env := extras(t, compatSet)
	env.publish(t, compatFlags, "compat-ready", compatSegments)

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
		got, _ := client.BooleanValueDetails(t.Context(), flag, false, ctx)

		return compatAnswer{Value: got.Value, Reason: got.Reason, Err: got.ErrorCode}
	case kindInt:
		got, _ := client.IntValueDetails(t.Context(), flag, -7, ctx)

		return compatAnswer{Value: got.Value, Reason: got.Reason, Err: got.ErrorCode}
	case kindFloat:
		got, _ := client.FloatValueDetails(t.Context(), flag, -7.5, ctx)

		return compatAnswer{Value: got.Value, Reason: got.Reason, Err: got.ErrorCode}
	case kindString:
		got, _ := client.StringValueDetails(t.Context(), flag, codeDefault, ctx)

		return compatAnswer{Value: got.Value, Reason: got.Reason, Err: got.ErrorCode}
	default:
		require.FailNow(t, "unknown kind "+kind)

		return compatAnswer{}
	}
}

// compatRow is one flag evaluated by both providers, with what each must answer.
type compatRow struct {
	name, kind, flag, key string
	attrs                 map[string]any
	wantRemote, wantProc  compatAnswer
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

// Each feature of the flag configuration answers the same in process as on the remote path, or the flag is refused
// per flag (disabled, the code default, the reason DISABLED) and the remote path answers it.
func TestCompat_InProcessAgreesWithRemote(t *testing.T) {
	t.Parallel()

	pair := newCompatPair(t)

	// same is a row that both providers answer alike
	same := func(kind, flag string, attrs map[string]any, want compatAnswer) compatRow {
		return compatRow{name: flag, kind: kind, flag: flag, attrs: attrs, wantRemote: want, wantProc: want}
	}

	tests := make([]compatRow, 0, 40)
	tests = append(tests,
		same(kindString, "extras_string", nil, compatAnswer{Value: "compat-ready", Reason: openfeature.StaticReason}))

	for _, row := range numberRows() {
		attr := map[string]any{attrNumber: row.value}
		// the next number that a float64 holds: above 2^53 the number after it is not representable
		next := map[string]any{attrNumber: row.value + 1 + row.value>>53}

		tests = append(
			tests,
			same(
				kindInt,
				"compat_int_"+row.tag,
				attr,
				compatAnswer{Value: row.value, Reason: openfeature.StaticReason},
			),
			same(kindFloat, "compat_float_"+row.tag, attr,
				compatAnswer{Value: float64(row.value) + 0.5, Reason: openfeature.StaticReason}),
			same(kindString, "compat_eq_"+row.tag, attr,
				compatAnswer{Value: "hit", Reason: openfeature.TargetingMatchReason}),
			same(kindString, "compat_gt_"+row.tag, next,
				compatAnswer{Value: "hit", Reason: openfeature.TargetingMatchReason}),
			// the same value; the reason of a default rule that follows targeting rules is the one the remote path
			// documents (TARGETING_MATCH, OFREP) in one and the one of the evaluator (DEFAULT) in the other
			compatRow{
				name: "compat_gt_" + row.tag + " no match", kind: kindString, flag: "compat_gt_" + row.tag, attrs: attr,
				wantRemote: compatAnswer{Value: "miss", Reason: openfeature.TargetingMatchReason},
				wantProc:   compatAnswer{Value: "miss", Reason: openfeature.DefaultReason},
			},
		)
	}

	vip := map[string]any{attrTier: tierVIP}
	tests = append(tests,
		same(kindString, "compat_experiment_running", vip,
			compatAnswer{Value: "on", Reason: openfeature.TargetingMatchReason}),
		same(kindString, "compat_experiment_ended", vip,
			compatAnswer{Value: codeDefault, Reason: openfeature.DisabledReason}),
		same(kindString, "compat_experiment_pending", vip,
			compatAnswer{Value: codeDefault, Reason: openfeature.DisabledReason}),
	)

	// a flag that names a segment: the remote path answers a member, an in-process provider answers the code default
	// with the reason DISABLED, whoever asks
	refused := compatAnswer{Value: codeDefault, Reason: refusedReason}

	remoteOn := compatAnswer{Value: "on", Reason: openfeature.TargetingMatchReason}
	remoteOff := compatAnswer{Value: "off", Reason: openfeature.TargetingMatchReason}

	tests = append(tests,
		compatRow{
			name: "static member", kind: kindString, flag: "compat_segment_static", key: memberKey,
			wantRemote: remoteOn, wantProc: refused,
		},
		compatRow{
			name: "static non-member", kind: kindString, flag: "compat_segment_static", key: "bob",
			wantRemote: remoteOff, wantProc: refused,
		},
		compatRow{
			name: "unresolved", kind: kindString, flag: "compat_segment_unresolved", key: memberKey,
			wantRemote: remoteOff, wantProc: refused,
		},
	)

	for _, tt := range tests {
		t.Run(fmt.Sprintf("%s %v", tt.name, tt.attrs), func(t *testing.T) {
			t.Parallel()

			key := tt.key
			if key == "" {
				key = memberKey
			}

			ctx := openfeature.NewEvaluationContext(key, tt.attrs)

			assert.Equal(t, tt.wantRemote, answer(t, pair.remote, tt.kind, tt.flag, ctx), "remote")
			assert.Equal(t, tt.wantProc, answer(t, pair.inProcess, tt.kind, tt.flag, ctx), "in process")
		})
	}
}

// A percentage rollout puts every key in the same bucket in process as on the remote path.
func TestCompat_PercentageBuckets(t *testing.T) {
	t.Parallel()

	const keys = 300

	pair := newCompatPair(t)
	counts := map[any]int{}

	for i := range keys {
		ctx := openfeature.NewEvaluationContext(fmt.Sprintf("user-%d", i), nil)
		remote := answer(t, pair.remote, kindString, "compat_percentage", ctx)
		proc := answer(t, pair.inProcess, kindString, "compat_percentage", ctx)

		assert.Equal(t, remote, proc, "key user-%d", i)

		counts[remote.Value]++
	}

	assert.Len(t, counts, 2, "both variations are served: %v", counts)
	assert.Equal(t, keys, counts["on"]+counts["off"])
}
