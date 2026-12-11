//go:build docker

package dynamostore_test

import (
	"fmt"
	"testing"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

func TestDbg(t *testing.T) {
	backend, _ := newBackend(t)
	w, err := segments.New(backend, []segments.Definition{{Name: "dbgseg", Mode: segments.ModeSnapshot, Layout: store.LayoutSet, VersionKey: "lock:dbgseg:version"}})
	if err != nil {
		panic(err)
	}
	_, err = w.Add(t.Context(), "dbgseg", []string{"a"})
	fmt.Println("ADD", err)
	_, err = w.Remove(t.Context(), "dbgseg", []string{"a"})
	fmt.Println("REMOVE", err)
}
