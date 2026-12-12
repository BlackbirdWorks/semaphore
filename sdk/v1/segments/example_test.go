package segments_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// The examples use the in-memory store of package segmentstest, which needs no server. Over a real store the only
// change is the first argument of segments.New: valkeystore.New(client), redisstore.New(client) or
// dynamostore.New(client, table), with a client of your own (for example at "valkey.example.internal:6379").

const (
	ada   = "ada"
	grace = "grace"
	linus = "linus"
)

func exampleWriter() *segments.Writer {
	writer, err := segments.New(segmentstest.NewMemory(), []segments.Definition{
		{Name: "beta-testers", Mode: segments.ModeLookup},
		{Name: "vip", Mode: segments.ModeSnapshot, VersionKey: "semaphore:segment:vip:version"},
	}, segments.WithWait(func(context.Context, time.Duration) error { return nil }))
	if err != nil {
		panic(err)
	}

	return writer
}

func ExampleWriter_Set() {
	ctx := context.Background()
	writer := exampleWriter()

	report, err := writer.Set(ctx, "vip", []string{ada, grace, linus})
	_, _ = fmt.Println(report.Added, report.Removed, err)

	// the entire list again: the difference only
	report, err = writer.Set(ctx, "vip", []string{ada, grace, "margaret"})
	_, _ = fmt.Println(report.Added, report.Removed, report.Unchanged, err)

	// Output:
	// 3 0 <nil>
	// 1 1 2 <nil>
}

func ExampleWriter_Add() {
	ctx := context.Background()
	writer := exampleWriter()

	_, err := writer.Set(ctx, "beta-testers", []string{ada})
	if err != nil {
		_, _ = fmt.Println(err)

		return
	}

	// a change: no scan of the segment
	report, err := writer.Add(ctx, "beta-testers", []string{grace, ada})
	_, _ = fmt.Println(report.Added, report.Unchanged, err)

	// Output:
	// 1 1 <nil>
}

func ExampleWriter_Remove() {
	ctx := context.Background()
	writer := exampleWriter()

	_, err := writer.Set(ctx, "beta-testers", []string{ada, grace})
	if err != nil {
		_, _ = fmt.Println(err)

		return
	}

	report, err := writer.Remove(ctx, "beta-testers", []string{grace})
	_, _ = fmt.Println(report.Removed, err)

	// what is left is exactly ada
	diff, err := writer.Diff(ctx, "beta-testers", []string{ada})
	_, _ = fmt.Println(diff.Empty(), err)

	// Output:
	// 1 <nil>
	// true <nil>
}

func ExampleWriter_Diff() {
	ctx := context.Background()
	writer := exampleWriter()

	_, err := writer.Set(ctx, "vip", []string{ada, grace})
	if err != nil {
		_, _ = fmt.Println(err)

		return
	}

	// look first: nothing is written
	diff, err := writer.Diff(ctx, "vip", []string{grace, linus})
	if err != nil {
		_, _ = fmt.Println(err)

		return
	}

	_, _ = fmt.Println(
		"add",
		slices.Collect(diff.Adds()),
		"remove",
		slices.Collect(diff.Removes()),
		"empty",
		diff.Empty(),
	)

	// then do it
	report, err := diff.Apply(ctx)
	_, _ = fmt.Println(report.Added, report.Removed, report.Unchanged, err)

	// Output:
	// add [linus] remove [ada] empty false
	// 1 1 1 <nil>
}

func ExampleDiff_Apply() {
	ctx := context.Background()
	writer := exampleWriter()

	diff, err := writer.Diff(ctx, "vip", []string{ada})
	if err != nil {
		_, _ = fmt.Println(err)

		return
	}

	// another writer changes the segment after the diff was computed
	_, err = writer.Add(ctx, "vip", []string{grace})
	if err != nil {
		_, _ = fmt.Println(err)

		return
	}

	_, err = diff.Apply(ctx)
	if errors.Is(err, segments.ErrStale) {
		_, _ = fmt.Println("the segment changed: compute the diff again")

		diff, err = writer.Diff(ctx, "vip", []string{ada})
		if err != nil {
			_, _ = fmt.Println(err)

			return
		}

		_, _ = fmt.Println("remove", slices.Collect(diff.Removes()))
	}

	// Output:
	// the segment changed: compute the diff again
	// remove [grace]
}

// readOnlyReplica is a store whose endpoint refuses writes, as a read-only replica does.
type readOnlyReplica struct{ store.Store }

func (readOnlyReplica) Lock(context.Context, *store.Ref, string, time.Duration) (bool, error) {
	return false, fmt.Errorf("lock: %w", segments.ErrReadOnly)
}

func ExampleErrReadOnly() {
	ctx := context.Background()

	// a diff only reads, so it works on a replica; applying it does not
	writer, err := segments.New(readOnlyReplica{Store: segmentstest.NewMemory()},
		[]segments.Definition{{Name: "vip", Mode: segments.ModeSnapshot}})
	if err != nil {
		_, _ = fmt.Println(err)

		return
	}

	diff, err := writer.Diff(ctx, "vip", []string{ada})
	if err != nil {
		_, _ = fmt.Println(err)

		return
	}

	_, err = diff.Apply(ctx)
	if errors.Is(err, segments.ErrReadOnly) {
		_, _ = fmt.Println("point the writer at the primary endpoint")
	}

	// Output:
	// point the writer at the primary endpoint
}
