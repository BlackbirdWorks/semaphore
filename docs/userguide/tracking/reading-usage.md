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
	// Uses of one flag since the start of the day (UTC).
	day := time.Now().UTC().Truncate(24 * time.Hour)
	totals, err := reader.FlagsFrom(ctx, day, usage.Flag{FlagSet: "shop", Key: "new-checkout"})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(totals)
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

The roll-up that folds closed DynamoDB buckets into aggregates is a writer, and has its own package, `github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbrollup` (`dynamodbrollup.New(client, dynamodbrollup.WithTable(...))`); `dynamodbstore` only reads.

Other calls: `FlagsHourly`, `FlagsDaily` (a series per flag), `LastUsed`, `NeverUsed`; pass `usage.FlagSet{Name: ...}` for every flag.

## Limits

- A call reads at most `usage.MaxBuckets` (10000) buckets per flag; a longer period is cut and `partial` says so.
- Counts are kept for `hourlyRetention` (7 days by default) and `dailyRetention` (30 days); a zero older than that can
  mean "expired". Last-use times have whole-second precision, pruned after `lastUsedRetention`. These are settings of
  the usage [exporter](../integrations/exporters/README.md); the ops routes know them.
- The Go client is not told them: it reads what the store holds, `Partial` is set only when a call is cut to
  `usage.MaxBuckets`, `Horizon` is zero (unknown); counts can be too high after a retry (delivery is at least once).

Next: [exporters](../integrations/exporters/README.md).
