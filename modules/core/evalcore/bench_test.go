package evalcore_test

import (
	"fmt"
	"testing"

	"github.com/blackbirdworks/semaphore/internal/testsecret"

	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

func BenchmarkBuildHash(b *testing.B) {
	tests := []struct {
		name string
		key  string
	}{
		{name: "short key", key: "user-1"},
		{name: "uuid key", key: testsecret.Decode("M2YxYzFhNTItOGE1ZS00YzFlLTlkMGEtMmI3ZjZjMmU5YTEw")},
	}
	for _, tt := range tests {
		b.Run(tt.name, func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				_ = evalcore.BuildHash(fixtures.FlagKeyMy, tt.key, 100000)
			}
		})
	}
}

func BenchmarkIsJSONObject(b *testing.B) {
	tests := []struct {
		name  string
		input string
	}{
		{
			name:  "nikunjy query",
			input: `language eq "ar" and isNewUser eq true and clubsTimeSpent gt 600`,
		},
		{
			name:  "jsonlogic query",
			input: `{"and":[{"==":[{"var":"language"},"ar"]},{">":[{"var":"clubsTimeSpent"},600]}]}`,
		},
		{name: fixtures.NullLiteral, input: fixtures.NullLiteral},
		{
			name:  "whitespace-prefixed object",
			input: "  \n\t{\"==\":[{\"var\":\"language\"},\"ar\"]}",
		},
	}
	for _, tt := range tests {
		b.Run(tt.name, func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				_ = evalcore.IsJSONObject(tt.input)
			}
		})
	}
}

func BenchmarkContextToMap(b *testing.B) {
	for _, count := range []int{0, 5, 15} {
		builder := ffcontext.NewEvaluationContextBuilder("3f1c1a52-8a5e-4c1e-9d0a-2b7f6c2e9a10")
		for i := range count {
			builder.AddCustom(fmt.Sprintf("attr%d", i), i)
		}

		ctx := builder.Build()

		b.Run(fmt.Sprintf("%d custom attributes", count), func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				_ = evalcore.ContextToMap(ctx)
			}
		})
	}
}

// BenchmarkConvertEvaluationCtxFromRequest is the conversion of the context of a request (the map the handler
// decoded) to an evaluation context.
func BenchmarkConvertEvaluationCtxFromRequest(b *testing.B) {
	for _, count := range []int{5, 21} {
		custom := make(map[string]any, count)
		for i := range count {
			custom[fmt.Sprintf("attr%d", i)] = float64(i)
		}

		b.Run(fmt.Sprintf("%d custom attributes", count), func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				_ = evalcore.ConvertEvaluationCtxFromRequest("user-1", custom)
			}
		})
	}
}

func BenchmarkStrTrim(b *testing.B) {
	tests := []struct {
		name  string
		input string
	}{
		{name: "single line", input: `language eq "ar" and isNewUser eq true`},
		{
			name:  "multiline",
			input: "language eq \"ar\"\n   and isNewUser eq true\n   and clubsTimeSpent gt 600",
		},
	}
	for _, tt := range tests {
		b.Run(tt.name, func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				_ = evalcore.StrTrim(tt.input)
			}
		})
	}
}
