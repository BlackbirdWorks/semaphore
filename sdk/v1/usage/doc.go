// Package usage reads the flag usage counts that the relay's usage exporters write: how often each flag was evaluated,
// when it was last used, and which flags nobody uses any more. A control plane or a script imports it and asks
// questions about flags; it never sees a key or a command.
//
// # What is counted
//
// The relay counts every evaluation of a flag and the exporter writes the count into buckets of one hour and of one
// day. All buckets are UTC: an hour starts at minute zero in UTC and a day at 00:00 UTC, whatever the zone of the
// machine. The exporter keeps hourly buckets for a time ([DefaultHourlyRetention] unless the relay says otherwise),
// daily buckets for longer and the last use of each flag for a year.
//
// # Build a client
//
// Every store is built the same way: make the adapter of the store from your own client with its own package's New,
// then pass it to [New]. The adapter never closes your client. A nil client or a bad key prefix is an error of the
// adapter's New (ErrNilClient, ErrInvalidKeyPrefix in the adapter's package), not of the first call.
//
//	valkeyClient, err := valkey.NewClient(valkey.ClientOption{InitAddress: []string{"valkey.example.internal:6379"}})
//	backend, err := valkeystore.New(valkeyClient, valkeystore.WithKeyPrefix("semaphore")) // the prefix of the exporter
//	uc := usage.New(backend)
//
// The adapters are valkeystore, redisstore, dynamodbstore, mongostore and postgresstore under adapters/. Tell the
// client the retention of the writer with [WithHourlyRetention], [WithDailyRetention] and [WithLastUsedRetention], so
// that it can tell an expired bucket from an unused flag (see "What a zero means").
//
// # The calls
//
// One flag since an instant, and every flag of a set:
//
//	total, err := uc.Total(ctx, since, usage.Flag{FlagSet: "default", Key: "checkout"})
//	totals, err := uc.FlagsFrom(ctx, since, usage.FlagSet{Name: "default"})
//
// A series of buckets, zero-filled, for a period at an hour or a day:
//
//	series, err := uc.SeriesBetween(ctx, from, to, usage.Hour, usage.Flag{FlagSet: "default", Key: "checkout"})
//
// A period with its effective bounds and a note that some buckets may have expired:
//
//	window, err := uc.FlagsBetween(ctx, from, to, usage.FlagSet{Name: "default"})
//
// Flags nobody used, one page at a time, and the flags of a list that were never used:
//
//	page, err := uc.UnusedSince(ctx, usage.FlagSet{Name: "default"}, cutoff, usage.Page{Limit: 100})
//	never, err := uc.NeverUsed(ctx, usage.Flag{FlagSet: "default", Key: "new-flag"})
//
// [Client.FlagsHourly], [Client.FlagsDaily], [Client.LastUsed] and [Client.Horizon] complete the list.
//
// # Selectors
//
// A call names flags with selectors: a [Flag] is one flag, a [FlagSet] is every flag of a set that has usage data. A
// call with no selector returns an empty result and asks the store nothing. Results follow the order of the selectors,
// one entry per selected flag (zero count for a [Flag] without data); the same flag named twice appears twice.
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
// retention, the client sets Partial when a period reaches back to a bucket that may be gone; without it the client
// reads whatever the store holds, bounded only by [MaxBuckets], and a zero near or beyond the writer's retention may
// be missing data. Use [Client.LastUsed] to decide that a flag is unused.
//
// # Errors
//
// Test errors with [errors.Is].
//
//   - [ErrEmptyFlagSet], [ErrEmptyKey], [ErrInvalidPage], [ErrInvalidPeriod], [ErrInvalidGranularity],
//     [ErrResolutionUnavailable] and [ErrPeriodTooLarge] are mistakes of the call: fix the arguments, a retry does not
//     help.
//   - [ErrNilStore] is a client built on a nil store: fix the construction.
//   - [ErrStore] wraps a failure of the store (the cause is wrapped too): [ErrUnavailable] for a connection that
//     failed, [ErrReplied] for an answer of the server (read its code with [ReplyCode]), [ErrUnexpectedReply] for an
//     answer of an unknown shape, [ErrScanMoved] when writes moved a list under every attempt to page it. Retry
//     [ErrUnavailable] and [ErrScanMoved]; [ErrReplied] usually needs a change of rights or of configuration.
//
// # Read from a replica
//
// A client only reads, so a read-only replica works. With an ElastiCache Global Datastore, point the reader at the
// cluster of its own region: the secondary clusters are read-only and answer the same keys.
//
// # Tests
//
// Package usagetest has an in-memory store and a contract suite that every adapter passes. A test of a caller seeds
// the store and builds a client on it: usage.New(usagetest.NewStore()). Define the small interface that your code
// needs at its own call site instead of writing a fake of [Client].
package usage
