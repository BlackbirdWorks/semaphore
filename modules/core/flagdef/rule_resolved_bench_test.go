package flagdef_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// BenchmarkInternalFlagValue_MultiRuleValidated is BenchmarkInternalFlagValue_MultiRule on a flag that was validated,
// as every flag the engine serves: its rules carry their evaluator.
func BenchmarkInternalFlagValue_MultiRuleValidated(b *testing.B) {
	svc := flagdef.NewService()

	flg := newFlagWithQueries(
		`group eq "group-a" and plan eq "pro"`, `group eq "group-b" and plan eq "pro"`,
		`group eq "group-c" and plan eq "pro"`, `group eq "group-d" and plan eq "pro"`,
		`group eq "group-e" and plan eq "pro"`,
	)
	require.NoError(b, flg.IsValid(svc))

	ctx := ffcontext.NewEvaluationContextBuilder("user1").AddCustom("group", "group-e").AddCustom("plan", "pro").Build()
	flagCtx := flagdef.Context{DefaultSdkValue: false, Service: svc}

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		_, _ = flg.Value("multi-rule-validated", ctx, flagCtx)
	}
}
