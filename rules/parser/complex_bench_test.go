package parser_test

import (
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/rules/parser"
)

// complexStrList is a list of n strings, prefix followed by the number.
func complexStrList(prefix string, n int) string {
	p := make([]string, n)
	for i := range p {
		p[i] = `"` + prefix + strconv.Itoa(i) + `"`
	}
	return "[" + strings.Join(p, ", ") + "]"
}

func complexCountries() string {
	return `["us","gb","de","fr","es","it","nl","be","se","no","dk","fi","pl","cz","at","ch","ie","pt","gr","hu"]`
}

// groups builds n groups of 5 mixed terms joined by join.
func complexGroups(n int, join string) string {
	g := make([]string, n)
	for i := range g {
		g[i] = fmt.Sprintf(`(a%[1]d eq "x" and b%[1]d gt 10 and c%[1]d sw "pre" or d%[1]d in ["p","q","r"] and not (e%[1]d eq true))`, i)
	}
	return strings.Join(g, join)
}

// nested builds a query nested depth levels with mixed and/or/not.
func complexNested(depth int) string {
	q := `leaf eq "ok"`
	for i := 0; i < depth; i++ {
		switch i % 3 {
		case 0:
			q = fmt.Sprintf(`(k%d eq "yes" and %s)`, i, q)
		case 1:
			q = fmt.Sprintf(`(k%d lt 0 or %s)`, i, q)
		default:
			q = fmt.Sprintf(`not (k%d eq false or %s)`, i, q)
		}
	}
	return q
}

func complexCtxN(n int, base map[string]any) map[string]any {
	m := map[string]any{}
	for k, v := range base {
		m[k] = v
	}
	for i := 0; len(m) < n; i++ {
		m["attr"+strconv.Itoa(i)] = "value" + strconv.Itoa(i)
	}
	return m
}

type complexCase struct {
	name        string
	rule        string
	match, miss map[string]any
}

func complexGroupCtx(n int, hit bool) map[string]any {
	m := map[string]any{}
	for i := 0; i < n; i++ {
		s := strconv.Itoa(i)
		m["a"+s], m["b"+s], m["c"+s], m["d"+s], m["e"+s] = "y", 1, "zzz", "z", false
	}
	if hit {
		s := strconv.Itoa(n - 1)
		m["a"+s], m["b"+s], m["c"+s] = "x", 11, "prefix"
	}
	return m
}

func complexNestCtx(depth int, leaf string) map[string]any {
	m := map[string]any{"leaf": leaf}
	for i := 0; i < depth; i++ {
		switch i % 3 {
		case 0:
			m["k"+strconv.Itoa(i)] = "yes"
		case 1:
			m["k"+strconv.Itoa(i)] = 1
		default:
			m["k"+strconv.Itoa(i)] = true
		}
	}
	return m
}

func complexCases() []complexCase {
	user := map[string]any{"country": "fr", "plan": "enterprise", "appVersion": "2.4.1", "email": "bob@example.com",
		"beta": false, "age": 30, "signupDate": "2025-03-01", "key": "user-1", "tags": strings.Repeat("alpha,beta,gamma,", 8) + "vip"}
	miss := map[string]any{"country": "jp", "plan": "free", "appVersion": "1.0.0", "email": "bob@other.org",
		"beta": true, "age": 10, "signupDate": "2020-01-01", "key": "user-2", "tags": strings.Repeat("alpha,beta,gamma,", 8)}
	q1 := `(country in ` + complexCountries() + ` and plan eq "enterprise" and appVersion ge 2.3.0) or (email ew "@example.com" and not (beta eq true)) or (age gt 18 and age lt 65 and signupDate gt "2024-01-01")`
	q1m := q1 // match via first group: country fr, enterprise, 2.4.1
	// q1 non-match: all three groups false
	q4 := `(country in ` + complexStrList("c", 100) + ` or country in ` + complexStrList("d", 100) + ` or country in ` + complexStrList("e", 100) + `) and appVersion ge 2.3.0 and appVersion lt 3.0.0 and ` +
		`(email ew "@example.com" or email ew "@example.org") and (key sw "user-" or key sw "svc-") and tags co "vip" and country ne "xx" and country ne "yy" and country ne "zz" and country pr and country eq "fr"`
	q4match := complexCtxN(10, user)
	q4match["country"] = "fr"
	q4m := q4
	_ = q4m
	// q4: make the country lists contain fr for the matching context
	q4 = strings.Replace(q4, `"e99"`, `"fr"`, 1)
	qExp := `(appVersion ge 2.3.0 and tags co "vip" and country in ` + complexStrList("c", 60) + `)`
	cheapFalse := `(plan eq "nope")`
	worst := `((country in ` + complexCountries() + ` and plan eq "enterprise" and appVersion ge 2.3.0 and (age gt 18 and age lt 65)) or ` +
		`(email ew "@example.com" and not (beta eq true) and (key in ` + complexStrList("user-", 80) + ` or key sw "svc-")) or ` +
		`(signupDate gt "2024-01-01" and signupDate lt "2030-01-01" and tags co "vip" and tags co "beta")) and ` +
		`not (plan eq "banned" or country in ["kp","ir","sy"] or email co "+spam") and ` +
		`(user.address.country eq "FR" or user.address.city sw "Par" or user.profile.tier in ["gold","platinum","vip"]) and ` +
		`(deviceOS in ["ios","android"] and deviceVersion ge 14.0.0 or deviceOS eq "web") and (age pr) and (plan pr) and (country pr)`
	u2 := map[string]any{}
	for k, v := range user {
		u2[k] = v
	}
	u2["user"] = map[string]any{"address": map[string]any{"country": "FR", "city": "Paris"}, "profile": map[string]any{"tier": "gold"}}
	u2["deviceOS"] = "ios"
	u2["deviceVersion"] = "16.2.0"
	m2 := map[string]any{}
	for k, v := range miss {
		m2[k] = v
	}
	m2["user"] = map[string]any{"address": map[string]any{"country": "JP", "city": "Tokyo"}, "profile": map[string]any{"tier": "free"}}
	m2["deviceOS"] = "web"
	m2["deviceVersion"] = "1.0.0"
	cs := []complexCase{
		{"mixed-q1", q1m, user, miss},
		{"nest-3", complexNested(3), complexNestCtx(3, "ok"), complexNestCtx(3, "bad")},
		{"nest-6", complexNested(6), complexNestCtx(6, "ok"), complexNestCtx(6, "bad")},
		{"nest-12", complexNested(12), complexNestCtx(12, "ok"), complexNestCtx(12, "bad")},
		{"groups-10x5", complexGroups(10, " or "), complexGroupCtx(10, true), complexGroupCtx(10, false)},
		{"groups-50x5", complexGroups(50, " or "), complexGroupCtx(50, true), complexGroupCtx(50, false)},
		{"heavy-q4", q4, q4match, miss},
		{"order-cheap-first", cheapFalse + ` and ` + qExp, user, user},
		{"order-cheap-last", qExp + ` and ` + cheapFalse, user, user},
		{"order-or-cheap-true-first", `(plan eq "enterprise") or ` + qExp, user, user},
		{"order-or-cheap-true-last", qExp + ` or (plan eq "enterprise")`, user, user},
	}
	for _, n := range []int{10, 50, 200} {
		cs = append(cs, complexCase{fmt.Sprintf("worst-ctx%d", n), worst, complexCtxN(n, u2), complexCtxN(n, m2)})
	}
	return cs
}

func BenchmarkComplexProcess(b *testing.B) {
	for _, c := range complexCases() {
		ev, err := parser.NewEvaluator(c.rule)
		require.NoError(b, err, c.name)
		r1, _ := ev.Process(c.match)
		r2, _ := ev.Process(c.miss)
		b.Logf("%s: bytes=%d match=%v miss=%v", c.name, len(c.rule), r1, r2)
		for _, v := range []struct {
			n string
			m map[string]any
		}{{"match", c.match}, {"miss", c.miss}} {
			b.Run(c.name+"/"+v.n, func(b *testing.B) {
				b.ReportAllocs()
				for range b.N {
					_, _ = ev.Process(v.m)
				}
			})
		}
	}
}

func BenchmarkComplexCompile(b *testing.B) {
	for _, c := range complexCases() {
		if strings.HasPrefix(c.name, "order-") || c.name == "worst-ctx50" || c.name == "worst-ctx200" {
			continue
		}
		b.Run(c.name, func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				_, err := parser.NewEvaluator(c.rule)
				require.NoError(b, err)
			}
		})
	}
}
