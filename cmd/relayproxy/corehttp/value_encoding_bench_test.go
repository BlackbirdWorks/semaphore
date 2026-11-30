package corehttp_test

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/corehttp"
	ofrephandler "github.com/blackbirdworks/semaphore/cmd/relayproxy/handler/ofrep"
	controller "github.com/blackbirdworks/semaphore/cmd/relayproxy/handler/semaphore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
)

// valueKinds are the kinds of variation value of the encoding benchmarks: the YAML of one variation value each.
func valueKinds() map[string]string {
	var large strings.Builder

	large.WriteString("{")

	for i := range 40 {
		if i > 0 {
			large.WriteString(", ")
		}

		fmt.Fprintf(&large, "key-%02d: \"value %02d of the large object, long enough to take space\"", i, i)
	}

	large.WriteString("}")

	return map[string]string{
		"boolean":      "true",
		"string":       `"a string value"`,
		"integer":      "42",
		"float":        "3.14159",
		"object-small": `{name: on, enabled: true, count: 3}`,
		"object-2KiB":  large.String(),
		"array":        `[1, 2, "three", {four: 4}, [5]]`,
	}
}

// valueFlagsYAML is a flag set of n flags that each serve one variation whose value is the YAML given.
func valueFlagsYAML(n int, value string) string {
	var builder strings.Builder

	for i := range n {
		fmt.Fprintf(
			&builder,
			"flag-%d:\n  trackEvents: false\n  variations:\n    A: %s\n    B: %s\n  defaultRule:\n    variation: A\n",
			i,
			value,
			value,
		)
	}

	return builder.String()
}

// valueRoutes are the handlers of the evaluation endpoints on the core of the relay.
type valueRoutes struct {
	eval   *controller.FlagEval
	all    *controller.AllFlags
	ofrep  ofrephandler.EvaluateCtrl
	status int
}

func newValueRoutes(tb testing.TB, flags int, value string) *valueRoutes {
	tb.Helper()

	rig := newV2With(tb, &v2Options{flags: valueFlagsYAML(flags, value)})
	adapter := corehttp.NewAdapter(rig.source)

	return &valueRoutes{
		ofrep: ofrephandler.NewOFREPEvaluate(adapter, &metric.Metrics{}, ofrephandler.EventStream{}),
		eval:  controller.NewFlagEval(adapter, &metric.Metrics{}),
		all:   controller.NewAllFlags(adapter, &metric.Metrics{}),
	}
}

// BenchmarkValueEncoding measures what a variation value costs on the evaluation endpoints, by kind of value: OFREP
// single and bulk (10, 100 and 1000 flags), and the version 1 single and all flags answers, through the handlers.
func BenchmarkValueEncoding(b *testing.B) {
	const flagBody = `{"context":{"targetingKey":"user-1","tier":"vip"}}`

	const evalBody = `{"evaluationContext":{"key":"user-1","custom":{"tier":"vip"}},"defaultValue":false}`

	kinds := valueKinds()

	for _, kind := range []string{"boolean", "string", "integer", "float", "object-small", "object-2KiB", "array"} {
		b.Run("ofrep-single/"+kind, func(b *testing.B) {
			single := newValueRoutes(b, 10, kinds[kind])
			lean := newLeanRequest(b, http.MethodPost, "/ofrep/v1/evaluate/flags/flag-0", flagBody, "")
			lean.req.SetPathValue("flagKey", "flag-0")

			b.ReportAllocs()

			for b.Loop() {
				var err error

				single.status, err = lean.call(single.ofrep.Evaluate)
				if err != nil {
					require.NoError(b, err)
				}
			}

			require.Equal(b, http.StatusOK, single.status)
		})

		b.Run("v1-single/"+kind, func(b *testing.B) {
			single := newValueRoutes(b, 10, kinds[kind])
			lean := newLeanRequest(b, http.MethodPost, "/v1/feature/flag-0/eval", evalBody, "")
			lean.req.SetPathValue("flagKey", "flag-0")

			b.ReportAllocs()

			for b.Loop() {
				var err error

				single.status, err = lean.call(single.eval.Handler)
				if err != nil {
					require.NoError(b, err)
				}
			}

			require.Equal(b, http.StatusOK, single.status)
		})

		for _, flags := range []int{10, 100, 1000} {
			benchValueBulk(b, kind, kinds[kind], flags)
		}
	}
}

// benchValueBulk measures the bulk answers (OFREP bulk serial and parallel, version 1 all flags) for a flag set of the
// given size whose flags have one kind of value.
func benchValueBulk(b *testing.B, kind, value string, flags int) {
	b.Helper()

	const (
		flagBody = `{"context":{"targetingKey":"user-1","tier":"vip"}}`
		allBody  = `{"evaluationContext":{"key":"user-1","custom":{"tier":"vip"}}}`
	)

	name := kind + "/flags=" + strconv.Itoa(flags)

	b.Run("ofrep-bulk/"+name, func(b *testing.B) {
		bulk := newValueRoutes(b, flags, value)
		lean := newLeanRequest(b, http.MethodPost, "/ofrep/v1/evaluate/flags", flagBody, "")

		b.ReportAllocs()

		for b.Loop() {
			var err error

			bulk.status, err = lean.call(bulk.ofrep.BulkEvaluate)
			if err != nil {
				require.NoError(b, err)
			}
		}

		require.Equal(b, http.StatusOK, bulk.status)
	})

	b.Run("ofrep-bulk-parallel/"+name, func(b *testing.B) {
		bulk := newValueRoutes(b, flags, value)

		source := requestSource(func() *leanRequest {
			return newLeanRequest(b, http.MethodPost, "/ofrep/v1/evaluate/flags", flagBody, "")
		})

		var failures atomic.Int64

		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			lean := source()

			for pb.Next() {
				err := bulk.ofrep.BulkEvaluate(lean.prepare())
				if err != nil || lean.sink.status != http.StatusOK {
					failures.Add(1)
				}
			}
		})
		require.Zero(b, failures.Load(), "the failed bulk evaluations")
	})

	b.Run("v1-allflags/"+name, func(b *testing.B) {
		bulk := newValueRoutes(b, flags, value)
		lean := newLeanRequest(b, http.MethodPost, "/v1/allflags", allBody, "")

		b.ReportAllocs()

		for b.Loop() {
			var err error

			bulk.status, err = lean.call(bulk.all.Handler)
			if err != nil {
				require.NoError(b, err)
			}
		}

		require.Equal(b, http.StatusOK, bulk.status)
	})
}
