// Package redisexporter implements the exporter that writes the usage records of the flags (see
// [exporter.UsageEvent]) to Redis through a go-redis client, as counters in time buckets.
//
// It writes the keys, the values and the expiry that the Valkey exporter writes (package valkeyexporter), through the
// shared key layout of the usage reader and the shared fold of the records, so a reader of either kind reads what
// either exporter wrote on one server. Per flag set and flush it sends, in one pipeline (all times UTC):
//
//	HINCRBY  <prefix>:v1:{<flagSet>}:h:<YYYY-MM-DDTHH>  <flagKey> <count>   hourly bucket (when hourly retention is on)
//	HINCRBY  <prefix>:v1:{<flagSet>}:d:<YYYY-MM-DD>     <flagKey> <count>   daily bucket (when daily retention is on)
//	EXPIREAT <each bucket key of the flush>             <bucket end + retention>
//	ZADD     <prefix>:v1:{<flagSet>}:last GT <unix seconds> <flagKey>       last use, only moves forward
//	ZREMRANGEBYSCORE <prefix>:v1:{<flagSet>}:last -inf (<now - last use retention>
//	EXPIREAT <prefix>:v1:{<flagSet>}:last <now + last use retention>
//
// With a last use retention of zero the last two lines become PERSIST of the "last" key, so that an expiry that a
// replica of another setting put back goes with the next flush.
//
// The exporter keeps no state. The hash tag {flagSet} puts every key of a flag set in one cluster slot. Redis 6.2 or
// later is needed (ZADD GT).
//
// Failure behaviour: the pipeline fails as a whole when any command fails; the exporter never retries a command, the
// retry policy of the exporter framework applies. Counts are AT LEAST ONCE: HINCRBY is not idempotent, so a batch
// that the server applied in part and that then fails is sent again and counts twice.
package redisexporter
