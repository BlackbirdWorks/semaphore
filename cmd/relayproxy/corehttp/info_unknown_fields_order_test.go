package corehttp_test

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/corehttp"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/model"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/relaycore"
	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/internal/cachestate"
)

// unknownFlagFile is a flag file with one flag that carries count unknown fields, named by prefix.
func unknownFlagFile(flag, prefix string, count int) []byte {
	var doc strings.Builder

	doc.WriteString(
		flag + ":\n  variations: {enabled: true, disabled: false}\n  defaultRule: {name: default, variation: enabled}\n",
	)

	for i := range count {
		fmt.Fprintf(&doc, "  %s%02d: 1\n", prefix, i)
	}

	return []byte(doc.String())
}

func configInfoOf(t *testing.T, base string) *model.InfoResponse {
	t.Helper()

	code, _, body := do(t, http.MethodGet, base+"/info", "", nil)
	require.Equal(t, http.StatusOK, code)

	var info model.InfoResponse
	require.NoError(t, json.Unmarshal(body, &info))
	require.NotNil(t, info.Config)

	return &info
}

// The fields of /info are sorted as strings, prefix included, and the limit of ten applies to that order. The objects
// are named by the relay (the name of a flag file is made of the hash of its place and of its content), so the test
// reads the names from /info and sorts the paths itself. The order of names that are prefixes of each other ("a-b"
// before "a") is pinned by the test of the allocations below, with names that the test chooses.
func TestInfo_UnknownFieldsAreSortedAfterThePrefix(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		countA    int
		countAB   int
		wantCount int
		wantLen   int
	}{
		{name: "one field each", countA: 1, countAB: 1, wantCount: 2, wantLen: 2},
		{name: "the limit cuts the sorted list", countA: 8, countAB: 8, wantCount: 16, wantLen: 10},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newV2With(t, &v2Options{cold: true})
			rig.flags = map[string][]byte{
				"a":   unknownFlagFile("flag-a", "f", tt.countA),
				"a-b": unknownFlagFile("flag-ab", "f", tt.countAB),
			}
			rig.sets = []controlplane.FlagSet{
				{Name: setName, Sources: []string{"a", "a-b"}, APIKeys: []string{tenantKey}},
			}
			rig.publish(t)
			rig.poll(t)

			info := configInfoOf(t, rig.opsURL)

			names := map[string]string{}
			for _, obj := range info.Config.FlagSources.Objects {
				names[obj.Key] = obj.Name
			}

			require.Contains(t, names, "flags/a.yaml")
			require.Contains(t, names, "flags/a-b.yaml")

			var want []string

			for i := range tt.countA {
				want = append(want, fmt.Sprintf("%s/flag-a.f%02d", names["flags/a.yaml"], i))
			}

			for i := range tt.countAB {
				want = append(want, fmt.Sprintf("%s/flag-ab.f%02d", names["flags/a-b.yaml"], i))
			}

			slices.Sort(want)

			assert.Equal(t, []model.UnknownFieldsInfo{
				{Kind: controlplane.KindFlags, Fields: want[:tt.wantLen], Count: tt.wantCount},
			}, info.Config.UnknownFields)
		})
	}
}

// objectsWithUnknownFields builds the status of count flag objects, each with unknown fields, with names that sort
// in both orders (digits, dashes and letters).
func objectsWithUnknownFields(count int) map[string]*flagruntime.ObjectStatus {
	objects := make(map[string]*flagruntime.ObjectStatus, count)

	for i := range count {
		name := fmt.Sprintf("o%04d", i)
		if i%3 == 0 {
			name = fmt.Sprintf("o%04d-x", i/2)
		}

		objects[name] = &flagruntime.ObjectStatus{
			Name: name, Kind: controlplane.KindFlags, UnknownFields: 2,
			UnknownFieldPaths: []string{fmt.Sprintf("flag-%d.b", i%7), fmt.Sprintf("flag-%d.a", i%5)},
		}
	}

	return objects
}

func statusOf(objects map[string]*flagruntime.ObjectStatus) *relaycore.Status {
	return &relaycore.Status{Source: relaycore.SourceStatus{Runtime: &flagruntime.Status{Objects: objects}}}
}

// The ten paths are the ten smallest of all of them, in order: the same as a sort of every path, with an
// allocation count that does not grow with the number of objects.
//
// The test is serial: AllocsPerRun counts the allocations of the whole process, so no parallel test may run during it.
// t.Chdir makes the test serial for the runner and for paralleltest alike.
func TestUnknownFieldsInfoKeepsTheTenSmallestPaths_AllocationsBudget(t *testing.T) {
	t.Chdir(t.TempDir())

	reference := func(objects map[string]*flagruntime.ObjectStatus) ([]string, int) {
		var all []string

		count := 0

		for _, obj := range objects {
			count += obj.UnknownFields

			for _, field := range obj.UnknownFieldPaths {
				all = append(all, obj.Name+"/"+field)
			}
		}

		slices.Sort(all)

		return all[:min(10, len(all))], count
	}

	tests := []struct {
		name    string
		objects int
	}{
		{name: "few", objects: 4},
		{name: "five thousand", objects: 5000},
	}

	allocs := make([]float64, len(tests))

	for i, tt := range tests {
		objects := objectsWithUnknownFields(tt.objects)
		status := statusOf(objects)
		wantFields, wantCount := reference(objects)

		got := corehttp.UnknownFieldsInfo(status)
		require.Len(t, got, 1, tt.name)
		assert.Equal(t, wantFields, got[0].Fields, tt.name)
		assert.Equal(t, wantCount, got[0].Count, tt.name)

		// AllocsPerRun counts the mallocs of the whole process, so a goroutine of another test that runs at that moment
		// adds to one measurement; the fewest of several single runs is the cost of the call itself
		allocs[i] = math.MaxFloat64

		for range 20 {
			allocs[i] = min(allocs[i], testing.AllocsPerRun(1, func() { _ = corehttp.UnknownFieldsInfo(status) }))
		}
	}

	assert.InDelta(t, allocs[0], allocs[1], 8, "allocations do not grow with the number of objects: %v", allocs)
}

// After a restart from the cache directory the relay serves the restored documents, and /info describes them: the
// unknown fields of the flag files are there before any pass over the store.
func TestInfo_UnknownFieldsSurviveARestartFromTheCacheDirectory(t *testing.T) {
	t.Parallel()

	cacheDir := filepath.Join(t.TempDir(), "state")
	first := newV2With(t, &v2Options{cacheDir: cacheDir, cold: true})

	first.flags[flagsObject] = unknownFlagFile("bool-flag", "future", 1)
	first.publish(t)
	first.tick(t)
	first.awaitGeneration(t, 2) // generation 1 is the empty first pass of the cold start

	want := configInfoOf(t, first.opsURL).Config.UnknownFields
	require.Len(t, want, 1)
	assert.Equal(t, controlplane.KindFlags, want[0].Kind)
	assert.Contains(t, want[0].Fields[0], "/bool-flag.future00")

	ctx, cancel := context.WithTimeout(t.Context(), waitBound)
	defer cancel()

	require.NoError(t, first.core.Shutdown(ctx))

	if os.Geteuid() == 0 {
		t.Skip("a store directory that can not be read needs a user without the right to read it")
	}

	// the store is down for the second start: only the cache directory has the documents
	second := newV2With(t, &v2Options{
		cacheDir: cacheDir, cold: true, down: true, dir: filepath.Join(t.TempDir(), "down"),
	})
	second.awaitGeneration(t, 2)

	require.Equal(t, cachestate.RestoreRestored, second.core.Status().Source.State.Restore)
	assert.Equal(t, want, configInfoOf(t, second.opsURL).Config.UnknownFields)
}
