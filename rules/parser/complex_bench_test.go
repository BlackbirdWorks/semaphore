package parser_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/rules/parser"
)

// BenchmarkComplexProcess measures one Process call of a complex query, as a staged rollout writes it, for a context
// that matches and one that does not.
func BenchmarkComplexProcess(b *testing.B) {
	eval, err := parser.NewEvaluator(complexQuery())
	require.NoError(b, err)

	for _, tt := range []struct {
		items map[string]any
		name  string
	}{{name: benchProbeHit, items: complexMatch()}, {name: benchProbeMiss, items: complexMiss()}} {
		b.Run(tt.name, func(b *testing.B) {
			b.ReportAllocs()

			for range b.N {
				_, _ = eval.Process(tt.items)
			}
		})
	}
}

// BenchmarkComplexCompile measures NewEvaluator for the same query.
func BenchmarkComplexCompile(b *testing.B) {
	query := complexQuery()

	b.ReportAllocs()

	for range b.N {
		_, err := parser.NewEvaluator(query)
		require.NoError(b, err)
	}
}

const (
	attrAppVersion = "appVersion"
	attrAddress    = "address"
	attrCountry    = "country"
	attrBeta       = "beta"
	versionOneZero = "1.0.0"
)

// complexQuery is a rule as a customer-tier staged rollout writes it: nested groups of 3 to 4 terms, a list of 20
// countries, a version, a nested attribute and a negation.
func complexQuery() string {
	countries := `["us","gb","de","fr","es","it","nl","be","se","no","dk","fi","pl","cz","at","ch","ie","pt","gr","hu"]`

	return `(country in ` + countries + ` and plan eq "enterprise" and appVersion ge 2.3.0) or ` +
		`(email ew "@example.com" and not (beta eq true)) or ` +
		`(age gt 18 and age lt 65 and signupDate gt "2024-01-01") and ` +
		`not (plan eq "banned" or country in ["kp","ir","sy"]) and ` +
		`(user.address.country eq "FR" or user.profile.tier in ["gold","platinum","vip"])`
}

func complexMatch() map[string]any {
	return map[string]any{
		attrCountry: "fr", attrPlan: "enterprise", attrAppVersion: "2.4.1", "email": "bob@example.com",
		attrBeta: false, attrAge: 30, "signupDate": "2025-03-01",
		attrUser: map[string]any{attrAddress: map[string]any{attrCountry: "FR"}},
	}
}

func complexMiss() map[string]any {
	return map[string]any{
		attrCountry: "jp", attrPlan: "banned", attrAppVersion: versionOneZero, "email": "bob@other.org",
		attrBeta: true, attrAge: 10, "signupDate": "2020-01-01",
		attrUser: map[string]any{attrAddress: map[string]any{attrCountry: "JP"}},
	}
}
