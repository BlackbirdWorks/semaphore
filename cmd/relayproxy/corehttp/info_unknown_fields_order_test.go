package corehttp_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/model"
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
