//go:build bench

package corehttp_test

import (
	"log/slog"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
)

// singleRowsFlagsYAML has the three kinds of flag that the single evaluation row guards: a static one, one with
// targeting rules (string, semver and in operators; the last rule matches), and one whose rule names a segment.
const singleRowsFlagsYAML = `
row-static:
  variations: {hit: hit, miss: miss}
  defaultRule: {name: default, variation: hit}
row-rules:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: gold, query: 'tier eq "gold"', variation: miss}
    - {name: old, query: 'version lt 1.2.0', variation: miss}
    - {name: region, query: 'country in ["us", "ca", "de"]', variation: miss}
    - {name: beta, query: 'version gt 3.0.0-rc.1', variation: miss}
    - {name: vip, query: 'tier eq "vip" and version gt 2.0.0 and country in ["fr", "es"]', variation: hit}
  defaultRule: {name: default, variation: miss}
row-segment:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: beta, query: 'targetingKey in segment("beta")', variation: hit}
  defaultRule: {name: default, variation: miss}
`

const singleRowsBody = `{"context":{"targetingKey":"vip","tier":"vip","version":"2.3.1","country":"fr"}}`

// BenchmarkSingleEvaluationRows is the single OFREP evaluation through the whole handler chain of the relay (router,
// middleware, API key, decode, engine, usage hand-off, encode), for a static flag, a flag with targeting rules and a
// flag whose rule names a segment answered from memory. It reports; there is no assertion on the numbers.
func BenchmarkSingleEvaluationRows(b *testing.B) {
	// the events are taken and dropped: the recorder of the tests would fill after 256 and block
	discard := func(string, exporter.Config, *slog.Logger) events.EventManager { return discardEvents{} }
	rig := buildV2(b, &v2Options{flags: singleRowsFlagsYAML}, discard)
	rig.segments = map[string][]byte{paritySegments: []byte(parityBetaSegments)}
	rig.sets = []flagspec.FlagSet{{
		Name: setName, Sources: []string{flagsObject}, SegmentSources: []string{paritySegments},
		APIKeys: []string{tenantKey},
	}}

	rig.publish(b)
	rig.poll(b)

	for _, flag := range []string{"row-static", "row-rules", "row-segment"} {
		b.Run(flag, func(b *testing.B) {
			lean := newLeanRequest(b, http.MethodPost, "/ofrep/v1/evaluate/flags/"+flag, singleRowsBody, "")
			require.Equal(b, http.StatusOK, lean.serve(rig.handler), flag)

			b.ReportAllocs()

			var status int

			for b.Loop() {
				status = lean.serve(rig.handler)
			}

			require.Equal(b, http.StatusOK, status)
		})
	}
}

// singleRowsRealisticBody is a context as an SDK sends it: a targeting key, seven flat attributes, one nested object
// and one list.
const singleRowsRealisticBody = `{"context":{"targetingKey":"user-1234","tier":"vip","version":"2.3.1",` +
	`"country":"fr","plan":"enterprise","beta":true,"age":42,"score":0.75,` +
	`"device":{"os":"ios","model":"iphone"},"groups":["staff","early","qa"]}}`

// BenchmarkSingleEvaluationRealistic is [BenchmarkSingleEvaluationRows] for the flag with five rules and a context of
// ten attributes with a nested object and a list: the nested values send the request through the standard decoder.
func BenchmarkSingleEvaluationRealistic(b *testing.B) {
	discard := func(string, exporter.Config, *slog.Logger) events.EventManager { return discardEvents{} }
	rig := buildV2(b, &v2Options{flags: singleRowsFlagsYAML}, discard)
	rig.sets = []flagspec.FlagSet{{
		Name: setName, Sources: []string{flagsObject}, APIKeys: []string{tenantKey},
	}}

	rig.publish(b)
	rig.poll(b)

	bodies := map[string]string{"nested": singleRowsRealisticBody, "flat": singleRowsBody}

	for _, name := range []string{"nested", "flat"} {
		b.Run(name, func(b *testing.B) {
			lean := newLeanRequest(b, http.MethodPost, "/ofrep/v1/evaluate/flags/row-rules", bodies[name], "")
			require.Equal(b, http.StatusOK, lean.serve(rig.handler))

			b.ReportAllocs()

			var status int

			for b.Loop() {
				status = lean.serve(rig.handler)
			}

			require.Equal(b, http.StatusOK, status)
		})
	}
}
