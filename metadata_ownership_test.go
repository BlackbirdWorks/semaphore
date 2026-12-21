package semaphore_test

import (
	"context"
	"maps"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
)

const (
	ruleFlag = "rule-flag"
	changed  = "changed"
	vipKey   = "vip"

	ownershipFlagsA = `
static-flag:
  variations: {on: true, off: false}
  defaultRule: {name: default, variation: on}
  metadata: {team: core, nested: {list: [1, 2]}}
rule-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: vip, query: 'targetingKey eq "vip"', variation: on}
  defaultRule: {name: default, variation: off}
  metadata: {team: core}
rule-no-meta:
  variations: {on: true, off: false}
  targeting:
    - {name: vip, query: 'targetingKey eq "vip"', variation: on}
  defaultRule: {name: default, variation: off}
`
	ownershipFlagsB = `
static-flag:
  variations: {on: true, off: false}
  defaultRule: {name: default, variation: off}
  metadata: {team: other}
rule-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: gold, query: 'targetingKey eq "vip"', variation: off}
  defaultRule: {name: second, variation: on}
  metadata: {team: other, extra: 1}
rule-no-meta:
  variations: {on: true, off: false}
  targeting:
    - {name: gold, query: 'targetingKey eq "vip"', variation: off}
  defaultRule: {name: second, variation: on}
`
)

// swapRetriever serves the flag file that the test last stored.
type swapRetriever struct{ content atomic.Pointer[string] }

func (r *swapRetriever) Retrieve(context.Context) ([]byte, error) {
	return []byte(*r.content.Load()), nil
}

func newSwapClient(t *testing.T, content string) (*semaphore.Client, *swapRetriever) {
	t.Helper()

	source := &swapRetriever{}
	source.content.Store(&content)

	client, err := semaphore.New(
		&semaphore.Config{
			Retriever:                       source,
			FileFormat:                      "yaml",
			LeveledLogger:                   nil,
			Name:                            nil,
			EvaluationContextEnrichment:     nil,
			Segments:                        nil,
			SegmentProvider:                 nil,
			PersistentFlagConfigurationFile: "",
			Environment:                     "",
			Notifiers:                       nil,
			DataExporters:                   nil,
			Retrievers:                      nil,
			DataExporter: semaphore.DataExporter{
				Exporter:          nil,
				ExporterEventType: "",
				FlushInterval:     0,
				MaxEventInMemory:  0,
				MaxQueuedEvents:   0,
			},
			PollingInterval:            0,
			EventQueueSize:             0,
			ExporterCleanQueueInterval: 0,
			StartWithRetrieverError:    false,
			Offline:                    false,
			DisableNotifierOnInit:      false,
			EnablePollingJitter:        false,
		},
	)
	require.NoError(t, err)

	t.Cleanup(client.Close)

	return client, source
}

// scribble changes a map in every way a caller can: overwrites its values, adds a key and deletes one.
func scribble(metadata map[string]any, worker, round int) {
	if metadata == nil {
		return
	}

	for name := range maps.Clone(metadata) {
		metadata[name] = worker
	}

	metadata["added"] = round
	delete(metadata, "team")
}

func deepCopy(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(typed))
		for k, v := range typed {
			out[k] = deepCopy(v)
		}

		return out
	case []any:
		out := make([]any, len(typed))
		for i, v := range typed {
			out[i] = deepCopy(v)
		}

		return out
	default:
		return typed
	}
}

// The metadata that a caller gets from the library is the caller's own: whatever it does to the map (add a key,
// delete one, overwrite one; nested values are shared, the clone is shallow) the next answer for the same flag is the
// same as the first.
func TestClient_MetadataIsTheCallers(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		flag string
		key  string
	}{
		{name: "static flag", flag: "static-flag", key: "u1"},
		{name: "rule flag, rule matches", flag: ruleFlag, key: vipKey},
		{name: "rule flag, default rule", flag: ruleFlag, key: "u1"},
		{name: "rule flag without own metadata", flag: "rule-no-meta", key: vipKey},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client, _ := newSwapClient(t, ownershipFlagsA)
			user := ffcontext.NewEvaluationContext(tt.key)

			first, err := client.BoolVariationDetails(tt.flag, user, false)
			require.NoError(t, err)

			want, _ := deepCopy(first.Metadata).(map[string]any)

			// the caller changes what it was given in every way
			for name := range maps.Clone(first.Metadata) {
				delete(first.Metadata, name)
			}

			if first.Metadata == nil {
				first.Metadata = map[string]any{}
			}

			first.Metadata["added"] = true
			first.Metadata["team"] = changed
			first.Metadata["evaluatedRuleName"] = changed

			second, err := client.BoolVariationDetails(tt.flag, user, false)
			require.NoError(t, err)
			assert.Equal(t, want, second.Metadata)
		})
	}
}

// Answers whose metadata the callers change, while a reload replaces the flag set, are race free and each answer is the
// metadata of one of the two flag sets.
func TestClient_MetadataWhileReload(t *testing.T) {
	t.Parallel()

	client, source := newSwapClient(t, ownershipFlagsA)

	const (
		workers = 16
		rounds  = 50
	)

	wantTeams := []any{"core", "other"}
	flags := []string{"static-flag", ruleFlag, "rule-no-meta"}

	var group sync.WaitGroup

	for worker := range workers {
		group.Go(func() {
			user := ffcontext.NewEvaluationContext([]string{vipKey, "u1"}[worker%2])

			for round := range rounds {
				flag := flags[(worker+round)%len(flags)]

				res, err := client.BoolVariationDetails(flag, user, false)
				if err != nil {
					assert.NoError(t, err)

					return
				}

				if team, ok := res.Metadata["team"]; ok {
					assert.Contains(t, wantTeams, team)
				}

				scribble(res.Metadata, worker, round)
			}
		})
	}

	group.Go(func() {
		for round := range rounds {
			content := []string{ownershipFlagsB, ownershipFlagsA}[round%2]
			source.content.Store(&content)
			client.ForceRefresh()
		}
	})

	group.Wait()
}
