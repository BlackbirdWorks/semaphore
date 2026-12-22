//go:build !386

package integrationtests_test

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/open-feature/go-sdk/openfeature"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	// child32Test is the test of inprocess_compat_386_test.go that the 32-bit build runs.
	child32Test    = "TestCompat32BitChild"
	valueHit       = "hit" // the variation of a rule that matches in the compatibility flags
	child32Timeout = 8 * time.Minute
)

// TestCompat publishes the compatibility flag set once; the rows are subtests that read it and run in parallel.
func TestCompat(t *testing.T) {
	t.Parallel()

	env := publishCompat(t)

	t.Run("InProcessAgreesWithRemote", func(t *testing.T) {
		t.Parallel()
		testCompatAgreesWithRemote(t, env)
	})
	t.Run("PercentageBuckets", func(t *testing.T) {
		t.Parallel()
		testCompatPercentageBuckets(t, env)
	})
	t.Run("Client32Bit", func(t *testing.T) {
		t.Parallel()
		testCompatClient32Bit(t)
	})
}

// testCompatClient32Bit builds the test binary of this package for a 32-bit target (GOARCH=386, no cgo, no race
// detector) and runs TestCompat32BitChild with it against the relay of this run: the numbers a 32-bit in-process
// client sees are pinned there. The build must work: a toolchain that cannot build for 386 fails the test, it does not
// skip it. The binary is run directly (not through `go test`), so the deadline kills the test itself, not only the go
// tool that would leave the test running.
func testCompatClient32Bit(t *testing.T) {
	t.Helper()

	goTool, err := exec.LookPath("go")
	require.NoError(t, err, "the go tool is needed to build the 32-bit client")

	ctx, cancel := context.WithTimeout(t.Context(), child32Timeout)
	defer cancel()

	// the environment of this run (the relay addresses, the module and build cache), with the target of the child; the
	// race detector does not exist for 386, so no flag of the parent is handed down
	env := append(os.Environ(), "GOARCH=386", "CGO_ENABLED=0", "GOFLAGS=")
	binary := filepath.Join(t.TempDir(), "compat32.test")

	var out bytes.Buffer

	build := exec.CommandContext(ctx, goTool, "test", "-c", "-o", binary, ".")
	build.Env = env
	build.Stdout = &out
	build.Stderr = &out

	require.NoError(t, build.Run(), "the 32-bit client (GOARCH=386) did not build:\n%s", out.String())

	out.Reset()

	run := exec.CommandContext(ctx, binary, "-test.count=1", "-test.v", "-test.run", "^"+child32Test+"$")
	run.Env = env
	run.Stdout = &out
	run.Stderr = &out

	runErr := run.Run()
	require.NoError(t, runErr, "the 32-bit client (GOARCH=386) did not pass:\n%s", out.String())
	require.NoError(t, ctx.Err())
	assert.Contains(t, out.String(), "--- PASS: "+child32Test, "the 32-bit test ran")
	assert.NotContains(t, out.String(), "--- SKIP", "the 32-bit test is not skipped")
	assert.NotContains(t, out.String(), "no tests to run")
}

// Each feature of the flag configuration answers the same in process as on the remote path, or the flag is refused
// per flag (disabled, the code default, the reason DISABLED) and the remote path answers it.
func testCompatAgreesWithRemote(t *testing.T, env extrasEnv) {
	t.Helper()

	pair := newCompatPair(t, env)

	// same is a row that both providers answer alike
	same := func(kind, flag string, attrs map[string]any, want compatAnswer) compatRow {
		return compatRow{name: flag, kind: kind, flag: flag, attrs: attrs, wantRemote: want, wantProc: want}
	}

	tests := make([]compatRow, 0, 40)
	tests = append(
		tests,
		same(kindString, "extras_string", nil, compatAnswer{Value: "compat-ready", Reason: openfeature.StaticReason}),
		// a number inside an object or an array is a float on every path, so the flag is served as it is
		same(
			kindObject, "compat_object_nested", nil,
			compatAnswer{Value: nestedWant(), Reason: openfeature.StaticReason},
		),
	)

	for _, row := range numberRows() {
		attr := map[string]any{attrNumber: row.value}
		// the next number that a float64 holds: above 2^53 the number after it is not representable
		next := map[string]any{attrNumber: row.value + 1 + row.value>>53}

		// a flag with an integer outside the 32-bit range (a variation, or a literal of a query) is refused per flag:
		// the in-process provider answers the code default with the reason DISABLED (#784 item 10); the float
		// 2^53 + 0.5 has no fraction left in a float64, so that row is refused too
		wide := row.value >= 1<<31
		wideFloat := row.value >= 1<<53

		both := func(kind, flag string, attrs map[string]any, want compatAnswer, refuses bool) compatRow {
			if !refuses {
				return same(kind, flag, attrs, want)
			}

			return compatRow{
				name: flag, kind: kind, flag: flag, attrs: attrs, wantRemote: want, wantProc: refusedAnswer(kind),
			}
		}

		tests = append(
			tests,
			both(kindInt, "compat_int_"+row.tag, attr,
				compatAnswer{Value: row.value, Reason: openfeature.StaticReason}, wide),
			both(kindFloat, "compat_float_"+row.tag, attr,
				compatAnswer{Value: float64(row.value) + 0.5, Reason: openfeature.StaticReason}, wideFloat),
			both(kindString, "compat_eq_"+row.tag, attr,
				compatAnswer{Value: valueHit, Reason: openfeature.TargetingMatchReason}, wide),
			both(kindString, "compat_gt_"+row.tag, next,
				compatAnswer{Value: valueHit, Reason: openfeature.TargetingMatchReason}, wide),
		)

		// the same value; the reason of a default rule that follows targeting rules is the one the remote path
		// documents (TARGETING_MATCH, OFREP) in one and the one of the evaluator (DEFAULT) in the other
		noMatch := compatRow{
			name: "compat_gt_" + row.tag + " no match", kind: kindString, flag: "compat_gt_" + row.tag, attrs: attr,
			wantRemote: compatAnswer{Value: "miss", Reason: openfeature.TargetingMatchReason},
			wantProc:   compatAnswer{Value: "miss", Reason: openfeature.DefaultReason},
		}
		if wide {
			noMatch.wantProc = refusedAnswer(kindString)
		}

		tests = append(tests, noMatch)
	}

	// JSON Logic arithmetic on narrow literals whose result is wide, compared with a wide attribute: both sides do
	// the arithmetic on float64, so the flag is served and the answers are the same
	tests = append(tests,
		same(kindString, "compat_logic_mult", map[string]any{attrNumber: int64(10_000_000_000)},
			compatAnswer{Value: valueHit, Reason: openfeature.TargetingMatchReason}),
		same(kindString, "compat_logic_sum", map[string]any{attrNumber: int64(4_000_000_000)},
			compatAnswer{Value: valueHit, Reason: openfeature.TargetingMatchReason}),
	)

	vip := map[string]any{attrTier: tierVIP}
	tests = append(tests,
		same(kindString, "compat_experiment_running", vip,
			compatAnswer{Value: "on", Reason: openfeature.TargetingMatchReason}),
		same(kindString, "compat_experiment_ended", vip,
			compatAnswer{Value: codeDefault, Reason: openfeature.DisabledReason}),
		same(kindString, "compat_experiment_pending", vip,
			compatAnswer{Value: codeDefault, Reason: openfeature.DisabledReason}),
	)

	// A flag that names a static segment: the relay writes the members into the rules it serves, so an in-process
	// provider answers the same value as the remote path does (a member: the rule; a non-member: the default rule, which a
	// provider reports as DEFAULT where the relay says TARGETING_MATCH). A flag that names a segment that no source
	// defines is still refused: the application gets the code default with the reason DISABLED, whoever asks.
	refused := compatAnswer{Value: codeDefault, Reason: refusedReason}

	remoteOn := compatAnswer{Value: "on", Reason: openfeature.TargetingMatchReason}
	remoteOff := compatAnswer{Value: valueOff, Reason: openfeature.TargetingMatchReason}

	tests = append(tests,
		compatRow{
			name: "static member", kind: kindString, flag: "compat_segment_static", key: memberKey,
			wantRemote: remoteOn, wantProc: remoteOn,
		},
		compatRow{
			name: "static non-member", kind: kindString, flag: "compat_segment_static", key: "bob",
			wantRemote: remoteOff, wantProc: compatAnswer{Value: valueOff, Reason: openfeature.DefaultReason},
		},
		compatRow{
			name: "unresolved", kind: kindString, flag: "compat_segment_unresolved", key: memberKey,
			wantRemote: remoteOff, wantProc: refused,
		},
	)

	// A flag that names a dynamic segment (a snapshot or a lookup segment: its members live in a store). The relay of
	// this suite has no store behind the connection (nothing listens at its address), so the store is unreachable and
	// the remote path follows the onError of the segment: every key is a non-member. These rows do NOT show a member
	// answer of a snapshot or a lookup segment; they pin that the remote path answers a store failure by the onError
	// default, next to the in-process provider, which refuses the flag whatever the store holds (DISABLED, for every
	// key). A member and a non-member answered by a real store, and the reason text of each kind, are pinned at route
	// level (TestE2E_FlagConfigurationRefusesWhatARealStoreAnswers and
	// TestE2E_FlagConfigurationInProcessCompatibility in internal/relay/corehttp).
	for _, flag := range []string{"compat_segment_snapshot", "compat_segment_lookup"} {
		for _, key := range []string{memberKey, "bob"} {
			tests = append(tests, compatRow{
				name: "store unreachable, " + flag + " " + key, kind: kindString, flag: flag, key: key,
				wantRemote: remoteOff, wantProc: refused,
			})
		}
	}

	for i := range tests {
		tt := &tests[i]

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
func testCompatPercentageBuckets(t *testing.T, env extrasEnv) {
	t.Helper()

	const keys = 300

	pair := newCompatPair(t, env)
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
