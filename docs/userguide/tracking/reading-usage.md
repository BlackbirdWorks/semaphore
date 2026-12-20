# Reading usage

A usage exporter writes the evaluations of each flag to a store. The admin routes of the relay and a Go package read
them back: "how often was this flag used this week?", "which flags does nobody use any more?".

## Turn it on

The bootstrap file needs a connection and an exporter of a usage kind with `eventType: usage`. The kinds:

| Kind | Store | Connection type | Page |
|---|---|---|---|
| `valkey` | Valkey or Redis | `valkey` | [Valkey exporter](../integrations/exporters/valkey.md) |
| `redis` | Redis | `redis` | [Redis exporter](../integrations/exporters/redis.md) |
| `postgresql` | PostgreSQL | `postgresql` | [PostgreSQL exporter](../integrations/exporters/postgresql.md) |
| `mongodb` | MongoDB | `mongodb` | [MongoDB exporter](../integrations/exporters/mongodb.md) |
| `dynamodb` | DynamoDB | `dynamodb` | [DynamoDB exporter](../integrations/exporters/dynamodb.md) |

For example, with `valkey`:

```yaml
version: 2
connections:
  usagestore: {type: valkey, addresses: ["127.0.0.1:6379"], forceSingleClient: true}
exporters:
  counts: {kind: valkey, connection: usagestore, eventType: usage, flushInterval: 10s}
```

## Admin routes

The routes are on the ops port (a listener with `role: ops`, see [endpoints](../relay-proxy/endpoints.md)) and need an
admin key (`auth.adminKeys`) in `X-API-Key`. `{flagSet}` is the flag set name. Every route takes `exporter` (the entry
to read, default the first by name). Without a usage exporter they answer `404`.

| Route | Query parameters | Answers |
|---|---|---|
| `GET /admin/v1/usage/{flagSet}/flags` | `from` (required), `to`, `granularity`, `keys` | counts of many flags |
| `GET /admin/v1/usage/{flagSet}/flags/{flagKey}` | `from` (required), `to`, `granularity` | counts of one flag, answered like `/flags` |
| `GET /admin/v1/usage/{flagSet}/last-used` | `keys` | when each flag was last used (`lastUsed`: flag to time) |
| `GET /admin/v1/usage/{flagSet}/unused` | `since` (required), `cursor`, `limit` | flags not used since an instant |

- `from`, `to` and `since` are RFC 3339 times in UTC; `to` defaults to now. A period is widened to whole hours.
  `granularity` is `hour` or `day` and adds a series of counts per hour or day.
- `keys` is repeated, once for each flag (`keys=a&keys=b`, never a comma list); without it every flag with usage.
- `limit` is 100 by default and 1000 at most; pass the `next` of the reply as `cursor` for the next page.
- A bad or missing parameter gives `400`; a missing key `401`; a store that does not answer `503`.

Counts since the start of the day, for every flag:

```shell
curl -s -H 'X-API-Key: <your-admin-key>' \
  'http://127.0.0.1:1032/admin/v1/usage/shop/flags?from=2026-12-06T00:00:00Z&to=2026-12-07T00:00:00Z'
```

```json
{"period":{"from":"2026-12-06T00:00:00Z","to":"2026-12-06T05:00:00Z"},"counts":{"banner-text":1,"new-checkout":3},"flagSet":"shop","exporter":"counts","resolution":"hour","partial":false}
```

The period ends at the end of the current hour. `partial: true` means part of it is older than the store keeps, so a
count can be too low. With `granularity=hour` the reply has a zero-filled `series` of counts per hour for each flag.

Flags not used since an instant, oldest first. `neverUsed` (first page only) lists flags of the flag set with no use in
the store; `horizon` is the oldest time the store can tell about:

```shell
curl -s -H 'X-API-Key: <your-admin-key>' 'http://127.0.0.1:1032/admin/v1/usage/shop/unused?since=2026-12-06T05:00:00Z&limit=10'
```

```json
{"since":"2026-12-06T05:00:00Z","horizon":"2025-12-06T04:51:27.31481674Z","flagSet":"shop","exporter":"counts","neverUsed":["old-promo"],"flags":[{"lastUsed":"2026-12-06T04:51:17Z","flag":"banner-text"},{"lastUsed":"2026-12-06T04:51:17Z","flag":"new-checkout"}]}
```

## From Go

The package `github.com/blackbirdworks/semaphore/sdk/v1/usage` reads the same store without the relay. The example
reads a `valkey` store and never closes the Valkey client you give it.

```go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/valkeystore"
	"github.com/valkey-io/valkey-go"
)

func main() {
	ctx := context.Background()
	client, err := valkey.NewClient(valkey.ClientOption{InitAddress: []string{"127.0.0.1:6379"}, ForceSingleClient: true})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()
	// Add valkeystore.WithKeyPrefix("...") when the exporter entry sets keyPrefix.
	backend, err := valkeystore.New(client)
	if err != nil {
		log.Fatal(err)
	}
	reader := usage.New(backend)
	// Uses of one flag since the start of the day (UTC): one number.
	day := time.Now().UTC().Truncate(24 * time.Hour)
	total, err := reader.Total(ctx, day, usage.Flag{FlagSet: "shop", Key: "new-checkout"})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(total.Count, total.From, total.To)
	// The first 100 flags of the set not used for a week; pass unused.Next as Cursor for the next page.
	cutoff := time.Now().UTC().Add(-7 * 24 * time.Hour)
	unused, err := reader.UnusedSince(ctx, usage.FlagSet{Name: "shop"}, cutoff, usage.Page{Limit: 100})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(unused.Flags)
}
```

For a `redis`, `postgresql`, `mongodb` or `dynamodb` exporter, make the store with its adapter (`redisstore`,
`postgresstore`, `mongostore`, `dynamodbstore` under `github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/`) and
pass it to `usage.New`; the calls are the same, and the adapters never close what you give them. Redis (6.2 or later):
see its [page](../integrations/exporters/redis.md#reading-it-back). The adapters only read (the PostgreSQL one only runs `SELECT`), and
the name of the exporter's entry is an option (`postgresstore.WithTablePrefix`, `mongostore.WithKeyPrefix`, `dynamodbstore.WithTable`, `redisstore.WithKeyPrefix`, `valkeystore.WithKeyPrefix`) and its default is `semaphore_usage` (`semaphore:usage` for Redis and Valkey). PostgreSQL: `pool` is a `*pgxpool.Pool`.
MongoDB: `db` is a `*mongo.Database` of the v2 driver. DynamoDB: `client` is a `*dynamodb.Client` of the AWS SDK for Go
v2 (see [the permissions](../integrations/exporters/dynamodb.md#credentials-and-permissions)):

```go
store, err := postgresstore.New(pool.Query)
// store, err := mongostore.New(mongostore.DatabaseFind(db))
// store, err := dynamodbstore.New(client)
if err != nil {
	log.Fatal(err)
}
reader := usage.New(store)
```

The roll-up that folds closed DynamoDB buckets is a writer with its own package, `dynamodbrollup` (see [DynamoDB on a global table](#dynamodb-on-a-global-table)); `dynamodbstore` only reads.

## One number for a flag

`Total(ctx, from, flag)` is the count of one flag from `from` to the end of the current hour. A flag with no usage is a zero count, not an
error. `from` must be before now (`usage.ErrInvalidPeriod` otherwise). The count covers whole buckets: `from` is rounded
down to the start of its hour (to the start of its day when only daily buckets can answer), and `total.From` and
`total.To` say which period the number is for.

`FlagsFrom(ctx, from, selectors...)` is the same for many flags: pass `usage.FlagSet{Name: "shop"}` for every flag of the
set that has usage. Both answer with the sum that the store holds, whatever the number of relays that wrote it.

## Other calls

`FlagsHourly`, `FlagsDaily` and `SeriesBetween` give a zero-filled series per flag, `FlagsBetween` a period with its
bounds and `Partial`, `LastUsed` the last use, `UnusedSince` and `NeverUsed` the flags nobody uses. Pass
`usage.FlagSet{Name: ...}` for every flag of a set, or `usage.Flag{...}` for one. A call with no selector returns an
empty result and asks the store nothing.

`Horizon(ctx)` returns the oldest time the last-use data can tell about.

- The zero time means unknown, not "nothing is older". It comes back when the writer never prunes, when the client was
  told no `lastUsedRetention`, or when the retention source could not be read (no error then).
  - Why: a zero does not show that older last-use data exists.
- With `WithRetentionSource(backend)` the first call may read the retention key of the store before it returns. That
  call can wait for the source, or for the end of your context. Without a source it asks the store nothing.

Every adapter takes `WithReadTimeout(d)`: the longest one call of the store takes, all its round trips together, with
zero or less for no bound.

- With the Redis adapter, build the `go-redis` client with `ContextTimeoutEnabled: true`.
  - Why: without it the timeout does not end a read that waits on a stalled socket. That read lasts until the client's
    own `ReadTimeout` (3 seconds by default), or for ever with `ReadTimeout: -1`.

`usage.New` takes `usage.WithClock(now)`, a clock for tests.

Build the client with the retention that the exporter has, so that it can tell an expired count from a flag nobody uses
(the exporter's `hourlyRetention`, `dailyRetention` and `lastUsedRetention`):

```go
reader := usage.New(backend,
	usage.WithHourlyRetention(7*24*time.Hour),
	usage.WithDailyRetention(30*24*time.Hour),
	usage.WithLastUsedRetention(365*24*time.Hour),
)
```

With the Valkey exporter you can leave this to the store. The exporter writes its retentions to the key
`<keyPrefix>:v1:retention` when it connects, and the Valkey adapter reads them:

```go
reader := usage.New(backend, usage.WithRetentionSource(backend)) // backend is a *valkeystore.Store
```

The client reads the note at its first call that selects a flag, and waits for it up to the end of that call's context.
A read that fails or finds no note leaves the client as it was, without an error, and the next call reads again. The
first read that works is the last. A retention that you pass with `WithHourlyRetention`, `WithDailyRetention`
or `WithLastUsedRetention` wins over the note. Without a note, or with one that cannot be read, the client behaves as if
it was told nothing and returns no error. The exporter writes the note once when it starts, so after you change a
retention of the exporter, restart the relay and create a new client. This is tested against the fake Valkey server of
this repository, not against a real one.

## Errors

Test errors with `errors.Is`. `usage.ErrNilStore` is a client built on a nil store. `usage.ErrEmptyFlagSet`,
`ErrEmptyKey`, `ErrInvalidPage`, `ErrInvalidPeriod`, `ErrInvalidGranularity`, `ErrResolutionUnavailable` and
`ErrPeriodTooLarge` are mistakes of the call: a retry does not help. `usage.ErrStore` wraps a failure of the store; it
is also `usage.ErrUnavailable` (could not reach it, retry) or `usage.ErrReplied` (the server answered with an error, read
the code with `usage.ReplyCode(err)`). A key prefix with a brace is refused by the adapter's `New` with
`ErrInvalidKeyPrefix`; an empty prefix means `DefaultKeyPrefix` of that adapter.

## DynamoDB on a global table

The caller sees one number for each flag, whichever relay in whichever region counted it. Underneath, every relay
instance writes its own items (one for each hour or day, flag set and shard of flags), so two regions never write the
same item, and the reader adds the items of all the writers. On a global table
this means:

- A reader sees what its own replica has received. A count can be a little low while a write is on its way between
  regions, and it is never too high from that cause. Point the reader at the table of its own region.
- The roll-up folds a closed hour or day into one aggregate item for each shard. It only adds items, and each flag takes
  the greater of what the writers' items sum to and what is already stored, so a number never goes down.
  The relay's `dynamodb` exporter does this by default (`rollUp: true`); the table layout is on the
  [DynamoDB exporter](../integrations/exporters/dynamodb.md#global-tables) page.
- The last use of a flag is one shared item: the later write wins, so across regions it can be off by 10 minutes plus a
  flush interval plus the replication lag. Use it for "unused for days".

Run the roll-up yourself, for example when the relays have `rollUp: false`, with the `dynamodbrollup` package (its options type is `store.RollUpOptions` of `sdk/v1/usage/store`). It needs
`dynamodb:Query`, `dynamodb:BatchGetItem`, `dynamodb:BatchWriteItem` and `dynamodb:UpdateItem` on the table, and
the flag sets are named by you:

```go
roller, err := dynamodbrollup.New(client, dynamodbrollup.WithTable("semaphore_usage"))
if err != nil {
	log.Fatal(err)
}
report, err := roller.RollUp(ctx, &store.RollUpOptions{
	From:     time.Now().UTC().Add(-48 * time.Hour),
	FlagSets: []string{"shop"},
})
if err != nil {
	log.Fatal(err)
}
fmt.Println(report.BucketsFolded, report.BucketsDone)
```

`From` is required, and `Until` defaults to now. Several rollers, in several regions, may fold the same bucket.

## Test code that reads usage

`usagetest.NewStore()` is an in-memory store with the same answers as the adapters. Seed it with `Add(flag, time,
count)`, build a client on it, and make it fail with `FailWith(err)` (`FailWith(nil)` makes it answer again). The package
imports `testing`: use it in tests only.

```go
fake := usagetest.NewStore()
fake.Add(usage.Flag{FlagSet: "shop", Key: "new-checkout"}, time.Now().UTC().Add(-time.Hour), 3)
reader := usage.New(fake)
total, err := reader.Total(ctx, time.Now().UTC().Add(-24*time.Hour), usage.Flag{FlagSet: "shop", Key: "new-checkout"})
// total.Count is 3

fake.FailWith(errors.New("store is down"))
_, err = reader.Total(ctx, time.Now().UTC().Add(-24*time.Hour), usage.Flag{FlagSet: "shop", Key: "new-checkout"})
// errors.Is(err, usage.ErrStore) is true
```

## Write an adapter for another store

An adapter implements `usage.Store`: `Counts`, `LastUsed` and `Scan`, all read-only.
The port and its data types are defined in `github.com/blackbirdworks/semaphore/sdk/v1/usage/store`; package `usage` re-exports every name as an alias, so your adapter imports only `usage`.
Make it pass the contract suite that every adapter passes, in a test of your package:

```go
func TestStore_Contract(t *testing.T) {
	usagetest.RunStoreContract(t, func(t *testing.T) (usage.Store, usagetest.Seeder) {
		return newMyStore(t), newMySeeder(t) // a fresh, empty store, and a writer for it
	})
}
```

The seeder adds a count to the hourly and the daily bucket of the instant and moves the last use forward, the way the
exporter writes.

## What was tested on what

The contract suite runs on the in-memory store and on every adapter. The runs that need Docker (`-tags docker`) use
real servers for Valkey and Redis (`valkeystore`, `redisstore`), PostgreSQL (`postgresexporter`) and MongoDB
(`mongoexporter`), with records written by the real exporter. DynamoDB runs on the gopherstack emulator and on a model
of a global table, never on AWS. The roll-up is tested on the
emulator and its fakes too.

## Limits

- A call reads at most `usage.MaxBuckets` (10000) buckets per flag; a longer period is cut and `partial` says so.
- Counts are kept for `hourlyRetention` (7 days by default) and `dailyRetention` (30 days); a zero older than that can
  mean "expired". Last-use times have whole-second precision, pruned after `lastUsedRetention`. These are settings of
  the usage [exporter](../integrations/exporters/README.md); the ops routes know them.
- The Go client is not told them: it reads what the store holds, `Partial` is set only when a call is cut to
  `usage.MaxBuckets`, `Horizon` is zero (unknown); counts can be too high after a retry (delivery is at least once).

Next: [exporters](../integrations/exporters/README.md).
