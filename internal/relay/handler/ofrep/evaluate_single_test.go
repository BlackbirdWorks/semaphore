package ofrep_test

import (
	"context"
	jsonv2 "encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testdata/mock"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	coremodel "github.com/blackbirdworks/semaphore/modules/core/model"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

// Every request that is answered counts its flag once for usage, whatever the shape of its body: a flat body, a body
// of unknown length, and a body that the fast decoder hands to the general one.
func TestEvaluate_SingleAnswersCountUsageOnce(t *testing.T) {
	t.Parallel()

	for _, in := range goldenRequests() {
		t.Run(in.name, func(t *testing.T) {
			t.Parallel()

			usage := &usageRecorder{}
			set := &usageMetadataFlagSet{
				metadataFlagSet: &metadataFlagSet{result: coremodel.RawVarResult{
					VariationType: "on", Reason: flagdef.ReasonStatic, Value: true, Cacheable: true,
				}},
				usage: usage,
			}
			resolver := &mock.Resolver{Keyed: map[string]mock.KeyedAnswer{"": {Set: set}, goldenKey: {Set: set}}}
			ctrl := ofrep.NewOFREPEvaluate(resolver, &metric.Metrics{}, ofrep.EventStream{})

			out := goldenSend(t, &ctrl, &in)

			assert.Contains(t, out, "status: 200\n")
			assert.Equal(t, []string{goldenFlagKey}, usage.all())
		})
	}
}

// swapFlagSet answers with the result that its holder points to now.
type swapFlagSet struct {
	service.FlagSet

	current atomic.Pointer[coremodel.RawVarResult]
}

func (s *swapFlagSet) RawVariation(
	_ context.Context, _ string, _ ffcontext.Context, _ any,
) (coremodel.RawVarResult, error) {
	return *s.current.Load(), nil
}

func (*swapFlagSet) Capabilities() service.FlagSetCapabilities { return service.FlagSetCapabilities{} }

// A reload swaps the result of a flag as one value: an answer carries the value and the metadata of one generation,
// never the value of one and the metadata of the next. The answers are read while a writer swaps without a pause.
func TestEvaluate_SingleAnswerIsOneGenerationWhileReloading(t *testing.T) {
	t.Parallel()

	const (
		readers  = 4
		requests = 300
		keyTeam  = "team"
	)

	tests := []struct {
		build    func(gen string) coremodel.RawVarResult
		name     string
		metaPath string
	}{
		{
			name:     "metadata of the flag",
			metaPath: keyTeam,
			build: func(gen string) coremodel.RawVarResult {
				return coremodel.RawVarResult{
					Reason: flagdef.ReasonStatic, Value: gen, Cacheable: true, Metadata: map[string]any{keyTeam: gen},
				}
			},
		},
		{
			name:     "typed metadata of the relay",
			metaPath: keyRuleName,
			build: func(gen string) coremodel.RawVarResult {
				return coremodel.RawVarResult{
					Reason: flagdef.ReasonStatic, Value: gen, Cacheable: true,
					Metadata: map[string]any{keyRuleName: gen},
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set := &swapFlagSet{}
			first := tt.build("gen-0")
			set.current.Store(&first)

			resolver := &mock.Resolver{Set: set, Default: true}
			ctrl := ofrep.NewOFREPEvaluate(resolver, &metric.Metrics{}, ofrep.EventStream{})

			var (
				done  atomic.Bool
				swaps atomic.Int64
				wg    sync.WaitGroup
				group sync.WaitGroup
			)

			wg.Go(func() {
				for gen := 1; ; gen++ {
					next := tt.build("gen-" + strconv.Itoa(gen))
					set.current.Store(&next)
					swaps.Add(1)

					if done.Load() {
						return
					}
				}
			})

			for range readers {
				group.Go(func() {
					for range requests {
						req := httptest.NewRequestWithContext(t.Context(), http.MethodPost,
							"/ofrep/v1/evaluate/flags/f", strings.NewReader(goldenBody))
						req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
						req.SetPathValue("flagKey", "f")

						rec := httptest.NewRecorder()
						if !assert.NoError(t, ctrl.Evaluate(rec, req)) {
							return
						}

						var body struct {
							Metadata map[string]any `json:"metadata"`
							Value    string         `json:"value"`
						}

						if !assert.NoError(t, jsonv2.Unmarshal(rec.Body.Bytes(), &body)) {
							return
						}

						assert.Equal(t, body.Value, body.Metadata[tt.metaPath], "the value and the metadata of one generation")
					}
				})
			}

			group.Wait()
			done.Store(true)
			wg.Wait()

			require.Positive(t, swaps.Load(), "the writer swapped at least once")
		})
	}
}
