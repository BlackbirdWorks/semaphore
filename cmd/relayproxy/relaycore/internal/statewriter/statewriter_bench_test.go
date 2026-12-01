//go:build bench

package statewriter_test

import (
	"fmt"
	"testing"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/relaycore/internal/statewriter"
	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/internal/cachestate"
)

// bigSnapshot is a manifest of n flags objects with distinct checksums, and the status of a runtime that holds them.
func bigSnapshot(n int) (cachestate.Persist, map[string]*flagruntime.ObjectStatus) {
	objects := make(map[string]cachestate.ObjectState, n)
	status := make(map[string]*flagruntime.ObjectStatus, n)

	for i := range n {
		name, sum := fmt.Sprintf("obj-%d", i), fmt.Sprintf("sum-%d", i)
		objects[name] = *objectOf(controlplane.KindFlags, sum)
		status[name] = &flagruntime.ObjectStatus{
			Name:     name,
			Kind:     controlplane.KindFlags,
			State:    flagruntime.ObjectOK,
			Checksum: sum,
		}
	}

	return cachestate.Persist{
		Manifest: []byte("manifest"), Snapshot: &cachestate.Snapshot{Revision: 1, Generation: 1, Objects: objects},
	}, status
}

// BenchmarkWriter_Decided is the cost of what is handed to the state store for a manifest of 20,000 objects.
func BenchmarkWriter_Decided(b *testing.B) {
	persist, status := bigSnapshot(20000)

	b.ReportAllocs()

	for b.Loop() {
		writer := statewriter.New(func(cachestate.Persist) {}, never)
		writer.Offer(persist)
		writer.Decided(round(1, flagruntime.OutcomeApplied, true), status)
	}
}
