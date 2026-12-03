//go:build bench

package corehttp_test

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// contextFlagsYAML is n flags: a third static, a third with two query rules over the attributes of the context (the
// second one matches the context below), a third with a percentage rollout.
func contextFlagsYAML(n int) string {
	var builder strings.Builder

	for i := range n {
		fmt.Fprintf(&builder, "flag-%d:\n  variations:\n    A: true\n    B: false\n", i)

		switch i % 3 {
		case 0:
			builder.WriteString("  defaultRule:\n    variation: A\n")
		case 1:
			fmt.Fprintf(&builder,
				"  targeting:\n    - query: tier eq \"gold\" and country in [\"FR\",\"DE\",\"ES\"] and age gt 30\n"+
					"      variation: A\n    - name: team-%d\n      query: plan eq \"team\" or email co \"@example.org\"\n"+
					"      variation: A\n  defaultRule:\n    variation: B\n  metadata:\n    owner: perf\n    ticket: \"%d\"\n",
				i, i)
		default:
			builder.WriteString("  defaultRule:\n    percentage:\n      A: 50\n      B: 50\n")
		}
	}

	return builder.String()
}

// contextAttributes is the attributes of a context of count attributes (5 or 21 with the targeting key).
func contextAttributes(count int) string {
	all := []string{
		`"tier":"vip"`, `"country":"FR"`, `"age":41`, `"plan":"team"`, `"email":"a@example.com"`,
		`"a1":"v1"`, `"a2":"v2"`, `"a3":3`, `"a4":true`, `"a5":"v5"`, `"a6":"v6"`, `"a7":7`, `"a8":false`,
		`"a9":"v9"`, `"a10":"v10"`, `"a11":11`, `"a12":"v12"`, `"a13":"v13"`, `"a14":1.5`, `"a15":"v15"`,
	}

	return strings.Join(all[:count-1], ",")
}

// BenchmarkContextPerRequest is a request with a context of 5 or 21 attributes through the whole handler chain:
// the single evaluation of a static flag and of a flag whose second rule matches, the bulk evaluation of OFREP and
// the all flags of version 1 over 100 and 1,000 flags.
func BenchmarkContextPerRequest(b *testing.B) {
	for _, attrs := range []int{5, 21} {
		ofrepContext := `"context":{"targetingKey":"user-1",` + contextAttributes(attrs) + `}`
		v1Context := `"evaluationContext":{"key":"user-1","custom":{` + contextAttributes(attrs) + `}}`

		for _, flags := range []int{100, 1000} {
			rig := newV2With(b, &v2Options{flags: contextFlagsYAML(flags)})
			routes := []struct{ name, path, body string }{
				{"ofrep-single-static", "/ofrep/v1/evaluate/flags/flag-0", "{" + ofrepContext + "}"},
				{"ofrep-single-rule-hit", "/ofrep/v1/evaluate/flags/flag-1", "{" + ofrepContext + "}"},
				{"ofrep-bulk", "/ofrep/v1/evaluate/flags", "{" + ofrepContext + "}"},
				{nameAllFlags, "/v1/allflags", "{" + v1Context + "}"},
			}

			for _, route := range routes {
				single := strings.HasPrefix(route.name, "ofrep-single")
				if single && flags != 100 {
					continue
				}

				first := newLeanRequest(b, http.MethodPost, route.path, route.body, "")
				require.Equal(b, http.StatusOK, first.serve(rig.handler), route.name)

				b.Run(route.name+"/attrs="+strconv.Itoa(attrs)+"/flags="+strconv.Itoa(flags), func(b *testing.B) {
					lean := newLeanRequest(b, http.MethodPost, route.path, route.body, "")

					b.ReportAllocs()

					var status int

					for b.Loop() {
						status = lean.serve(rig.handler)
					}

					require.Equal(b, http.StatusOK, status)
				})
			}
		}
	}
}
