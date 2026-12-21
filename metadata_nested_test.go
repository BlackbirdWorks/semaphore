package semaphore_test

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
)

const nestedFlags = `
nested-static:
  variations: {on: true, off: false}
  defaultRule: {name: default, variation: on}
  metadata: {team: core, obj: {x: 1, inner: {y: 2}}, list: [1, 2, {z: 3}]}
nested-rule:
  variations: {on: true, off: false}
  targeting:
    - {name: vip, query: 'targetingKey eq "vip"', variation: on}
  defaultRule: {name: default, variation: off}
  metadata: {team: core, obj: {x: 1, inner: {y: 2}}, list: [1, 2, {z: 3}]}
flat-static:
  variations: {on: true, off: false}
  defaultRule: {name: default, variation: on}
  metadata: {team: core, count: 3}
flat-rule:
  variations: {on: true, off: false}
  targeting:
    - {name: vip, query: 'targetingKey eq "vip"', variation: on}
  defaultRule: {name: default, variation: off}
  metadata: {team: core, count: 3}
`

type metadataReader func(client *semaphore.Client, flag, key string) map[string]any

// corrupt writes into everything a caller was handed, the objects and lists inside the metadata too.
func corrupt(metadata map[string]any) {
	if obj, isObj := metadata["obj"].(map[string]any); isObj {
		obj["x"] = changed

		if inner, isInner := obj["inner"].(map[string]any); isInner {
			inner["y"] = changed
		}
	}

	if list, isList := metadata["list"].([]any); isList {
		list[0] = changed

		if item, isItem := list[2].(map[string]any); isItem {
			item["z"] = changed
		}
	}

	metadata["team"] = changed
	metadata["added"] = changed
	delete(metadata, "count")
}

func readers() map[string]metadataReader {
	return map[string]metadataReader{
		"BoolVariationDetails": func(c *semaphore.Client, flag, key string) map[string]any {
			//nolint:errcheck // test checks fallback value, details, or emitted events
			res, _ := c.BoolVariationDetails(flag, ffcontext.NewEvaluationContext(key), false)

			return res.Metadata
		},
		"RawVariation": func(c *semaphore.Client, flag, key string) map[string]any {
			//nolint:errcheck // test checks fallback value, details, or emitted events
			res, _ := c.RawVariation(flag, ffcontext.NewEvaluationContext(key), false)

			return res.Metadata
		},
		"AllFlagsState": func(c *semaphore.Client, flag, key string) map[string]any {
			all := c.AllFlagsState(ffcontext.NewEvaluationContext(key))

			return all.GetFlags()[flag].Metadata
		},
		"FlagStates": func(c *semaphore.Client, flag, key string) map[string]any {
			all := c.FlagStates(ffcontext.NewEvaluationContext(key), []string{flag})

			return all.GetFlags()[flag].Metadata
		},
	}
}

// Everything a library caller is handed, on every route, belongs to the caller: the containers inside the metadata of a
// flag (objects and lists) and the top-level map of a flag with flat metadata too. Changing what the first answer holds
// changes no later answer, on this route or on another.
func TestClient_MetadataOfEveryRouteIsTheCallers(t *testing.T) {
	t.Parallel()

	for _, flag := range []string{"nested-static", "nested-rule", "flat-static", "flat-rule"} {
		for name, read := range readers() {
			t.Run(flag+"/"+name, func(t *testing.T) {
				t.Parallel()

				client, _ := newSwapClient(t, nestedFlags)

				const key = vipKey

				want := deepCopy(read(client, flag, key))

				corrupt(read(client, flag, key))

				for otherName, other := range readers() {
					assert.Equal(t, want, deepCopy(other(client, flag, key)), "read again through %s", otherName)
				}
			})
		}
	}
}

// Callers that change the metadata they were handed, while others evaluate the same flags, do not race.
func TestClient_MetadataOfEveryRouteIsRaceFree(t *testing.T) {
	t.Parallel()

	client, _ := newSwapClient(t, nestedFlags)

	const (
		workers = 8
		rounds  = 40
	)

	var group sync.WaitGroup

	for worker := range workers {
		group.Go(func() {
			flags := []string{"nested-static", "nested-rule", "flat-static", "flat-rule"}

			for round := range rounds {
				for _, read := range readers() {
					meta := read(client, flags[(worker+round)%len(flags)], vipKey)
					if meta != nil {
						corrupt(meta)
					}
				}
			}
		})
	}

	group.Wait()
	require.NotNil(t, client)
}
