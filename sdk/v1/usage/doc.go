// Package usage reads the flag usage counts that the relay's `valkey` usage exporter writes. A control plane imports
// it and asks questions about flags; it never sees a key or a command:
//
//	backend, err := valkeystore.New(valkeyClient)
//	uc := usage.New(backend)
//	totals, err := uc.FlagsFrom(ctx, since, usage.Flag{FlagSet: "default", Key: "checkout"})
//	series, err := uc.FlagsHourly(ctx, usage.FlagSet{Name: "default"}) // every flag of the set that has usage
//
// # Parts
//
//   - [Reader] is the interface a caller depends on; [Client] implements it. All query logic (bucket choice, summing,
//     grouping, ordering, paging, never-used) is in [Client], once.
//   - [Store] is the port an adapter implements: fetch only. [New] takes any store, built by its own
//     package from the caller's client (adapters/valkeystore, redisstore, and the others). The data types of the port live in package store and are
//     aliased here, so one import is enough.
//   - Package usagetest has an in-memory store, a contract suite every adapter must pass, and so tests of a caller
//     need no Valkey.
//   - Package layout is the one definition of the keys, shared by the exporter (writer) and the adapter (reader).
//
// # Selectors
//
// A call names flags with selectors: a [Flag] is one flag, a [FlagSet] is every flag of a set that has usage data. A
// call with no selector returns an empty result and asks the store nothing. Results follow the order of the selectors,
// one entry per selected flag (zero count for a [Flag] without data); the same flag named twice appears twice.
// Selectors of several flag sets in one call cost one store call per flag set (per bucket run, see
// [Reader.FlagsFrom]).
//
// # Time
//
// All instants are UTC; a time in another zone is converted. A period is [from, to): from included, to excluded. A
// period that is not aligned is rounded outward to whole hours (whole days when only daily buckets can answer) and the
// result names the effective period.
//
// # What a zero means
//
// A bucket that expired and a bucket with no use look the same in the store: a missing key. Told the writer's
// retention ([WithHourlyRetention], [WithDailyRetention]), the client sets Partial when a period reaches back to a
// bucket that may be gone; without it the client reads whatever the store holds, bounded only by [MaxBuckets], and a
// zero near or beyond the writer's retention may be missing data. Use [Reader.LastUsed] to decide that a flag is
// unused.
package usage
