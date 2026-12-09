// Package redisexporter implements the exporter that writes the usage records of the flags (see
// [exporter.UsageEvent]) to Redis through a go-redis client, as counters in time buckets.
//
// It writes the keys, the values and the expiry that the Valkey exporter writes (package valkeyexporter), through the
// shared key layout of the usage reader, the shared fold of the records and the shared transactional flush engine
// (package kvusage). Per flag set and flush it sends, in one MULTI/EXEC transaction (all times UTC):
//
//	MULTI
//	HINCRBY  <prefix>:v1:{<flagSet>}:h:<YYYY-MM-DDTHH>  <flagKey> <count>   hourly bucket (when hourly retention is on)
//	HINCRBY  <prefix>:v1:{<flagSet>}:d:<YYYY-MM-DD>     <flagKey> <count>   daily bucket (when daily retention is on)
//	EXPIREAT <each bucket key of the flush>             <bucket end + retention>
//	ZADD     <prefix>:v1:{<flagSet>}:last GT <unix seconds> <flagKey>       last use, only moves forward
//	ZREMRANGEBYSCORE <prefix>:v1:{<flagSet>}:last -inf (<now - last use retention>
//	EXPIREAT <prefix>:v1:{<flagSet>}:last <now + last use retention>
//	SET      <prefix>:v1:{<flagSet>}:m:<instance> <id> EX 7200              delivery marker
//	EXEC
//
// With a last use retention of zero ZREMRANGEBYSCORE and EXPIREAT on last become PERSIST. The hash tag {flagSet} puts
// every key of a flag set (including its delivery marker) in one cluster slot. Redis 6.2 or later is needed (ZADD GT).
//
// Failure behaviour: each flag set runs in its own MULTI/EXEC transaction, so a partial batch failure retries only the
// flag sets that did not commit (already-written sets are remembered and skipped on resend). Permanent per-command
// refusals (NOPERM, WRONGTYPE, ERR) are dropped and counted in [Exporter.Dropped] rather than poisoning future flushes.
// An ambiguous lost EXEC answer is settled by reading the delivery marker on the next attempt; if the server refuses
// marker GET (for example with NOPERM), resolution clears the pending attempt and permits replay, so counts can be
// counted twice until markers succeed again.
package redisexporter
