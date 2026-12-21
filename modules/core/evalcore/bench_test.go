package evalcore_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

func BenchmarkBuildHash(b *testing.B) {
	tests := []struct {
		name   string
		member string
	}{
		{name: "short key", member: "user-1"},
		{name: "uuid key", member: "3f1c1a52-8a5e-4c1e-9d0a-2b7f6c2e9a10"},
	}
	for _, tt := range tests {
		b.Run(tt.name, func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				_ = evalcore.BuildHash(fixtures.FlagKeyMy, tt.member, 100000)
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

// BenchmarkConvertEvaluationCtxFromRequest_Nested is the conversion of a context with a map and a list inside it, as a
// request decoded it: every iteration gets fresh floats.
func BenchmarkConvertEvaluationCtxFromRequest_Nested(b *testing.B) {
	b.ReportAllocs()

	for b.Loop() {
		custom := map[string]any{
			userKey: map[string]any{tierKey: 300.0, "label": "a"},
			"teams": []any{map[string]any{"id": 700.0}, 1.5},
		}
		_ = evalcore.ConvertEvaluationCtxFromRequest("user-1", custom)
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

func BenchmarkHash(b *testing.B) {
	doc := strings.Repeat(`{"variations":{"on":true,"off":false},"defaultRule":{"variation":"on"}}`, 64)

	b.ReportAllocs()

	for b.Loop() {
		_ = evalcore.Hash(doc)
	}
}

func BenchmarkGetNestedFieldValue(b *testing.B) {
	ctxMap := map[string]any{
		"id":   "user-1",
		"user": map[string]any{"org": map[string]any{"id": "o-1"}},
	}

	for _, key := range []string{"id", "user.org.id"} {
		b.Run(key, func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				_, err := evalcore.GetNestedFieldValue(ctxMap, key)
				require.NoError(b, err)
			}
		})
	}
}
