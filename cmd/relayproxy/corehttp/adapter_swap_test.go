package corehttp_test

import (
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"weak"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/corehttp"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service"
	"github.com/blackbirdworks/semaphore/controlplane"
)

// currentRuntime is the runtime the core serves, held weakly: a test that wants to know whether something keeps a
// runtime alive must not keep it alive itself.
func currentRuntime(rig *v2) weak.Pointer[flagruntime.Runtime] {
	return weak.Make(rig.core.Holder().Load())
}

// released reports whether the garbage collector has reclaimed the runtime: nothing holds it any more. A runtime that
// is held stays held through every collection, so a few of them settle the question without waiting.
func released(runtimePtr weak.Pointer[flagruntime.Runtime]) bool {
	const collections = 5

	for range collections {
		runtime.GC()

		if runtimePtr.Value() == nil {
			return true
		}
	}

	return false
}

// The adapter holds the views of the runtime that is served and nothing of the one before it: right after a swap, with
// no request in between, the previous runtime (its flag sets, flags and tables, about 10 MB at the size of a large
// fleet) is garbage. A flag set that the swap did not change keeps its view, and one that it changed gets a new view.
func TestNewAdapter_ReleasesThePreviousRuntimeAtTheSwap(t *testing.T) {
	t.Parallel()

	tests := []struct {
		reload       func(rig *v2)
		name         string
		served       bool
		wantSameView bool
	}{
		{
			name: "a request was served before the swap, another flag set changed", served: true, wantSameView: true,
			reload: func(rig *v2) {
				rig.flags[otherSetName] = []byte(addedFlagYAML)
				rig.sets = append(rig.sets, controlplane.FlagSet{
					Name: otherSetName, Sources: []string{otherSetName}, APIKeys: []string{otherKey},
				})
			},
		},
		{
			name: "a request was served before the swap, the flag set changed", served: true,
			reload: func(rig *v2) {
				rig.flags[flagsObject] = []byte(strings.Replace(flagsYAML, "a: alpha", stringFlagEdited, 1))
			},
		},
		{
			name: "no request was served before the swap, the flag set changed",
			reload: func(rig *v2) {
				rig.flags[flagsObject] = []byte(strings.Replace(flagsYAML, "a: alpha", stringFlagEdited, 1))
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newV2(t)
			adapter := corehttp.NewAdapter(rig.core)
			previous := currentRuntime(rig)

			var before service.FlagSet

			if tt.served {
				served, err := adapter.FlagSet(tenantKey)
				require.NoError(t, err)

				before = served
			}

			tt.reload(rig)
			rig.publish(t)
			rig.poll(t)

			// no request since the swap: the table of the adapter was made when the runtime was stored
			assert.True(t, released(previous), "the previous runtime is garbage right after the swap")

			if !tt.served {
				return
			}

			after, err := adapter.FlagSet(tenantKey)
			require.NoError(t, err)

			if tt.wantSameView {
				assert.Same(t, before, after, "a flag set the swap did not change keeps its view")
			} else {
				assert.NotSame(t, before, after, "a flag set the swap changed has a new view")
			}
		})
	}
}

// The table of an adapter is made from the runtime that is current when the adapter is created, whatever stored
// runtimes came before, and a store that races the creation is never missed: once the swap has ended, the runtime
// before it is garbage although no request was served and no later swap came.
func TestNewAdapter_TableOfTheRuntimeCurrentAtCreation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// swapsBefore are the swaps made before the adapter is created.
		swapsBefore int
		// racing is the number of adapters created while a swap is made, each in its own goroutine.
		racing int
		// wantReleased is whether the runtime that was current before the last swap is garbage after it.
		wantReleased bool
	}{
		{name: "no swap before the adapter was created", wantReleased: true},
		{name: "a store happened before the adapter was created", swapsBefore: 1, wantReleased: true},
		{name: "several stores happened before the adapter was created", swapsBefore: 3, wantReleased: true},
		{name: "a store races the registration", racing: 4, wantReleased: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newV2(t)
			generation := 0

			swap := func() {
				generation++
				edited := strings.Replace(flagsYAML, "a: alpha", "a: gen"+strconv.Itoa(generation), 1)
				rig.flags[flagsObject] = []byte(edited)
				rig.publish(t)
				rig.poll(t)
			}

			for range tt.swapsBefore {
				swap()
			}

			adapters := make([]*corehttp.Adapter, 1+tt.racing)
			previous := currentRuntime(rig)

			var group sync.WaitGroup

			if tt.racing == 0 {
				adapters[0] = corehttp.NewAdapter(rig.core)
			}

			for i := range tt.racing {
				group.Go(func() { adapters[i] = corehttp.NewAdapter(rig.core) })
			}

			swap()
			group.Wait()

			assert.Equal(t, tt.wantReleased, released(previous), "the runtime before the swap is garbage")

			for _, adapter := range adapters {
				if adapter == nil {
					continue
				}

				got, err := adapter.FlagSet(tenantKey)
				require.NoError(t, err)
				assert.NotNil(t, got)
			}
		})
	}
}
