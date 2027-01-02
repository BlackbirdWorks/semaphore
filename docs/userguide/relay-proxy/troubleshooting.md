# Troubleshooting

Start with `/readyz` and `/info` (on the `ops` listener). The logs hold the text of a failure. `/info` shows codes only. The log reports a flag set file that is not usable once, after a complete read, never while the first pull is still open. It reports the file again when the kind of problem changes (for example the object was missing and now holds content that does not parse), when a file that still does not parse is uploaded again (a changed modification time alone does not count; a source that gives no content marker is judged by file and kind alone), or when the problem went away and came back. A new wording of the same kind of problem is not reported again. When many files are not usable at once, the log names the first 20 and counts the rest in one line, written again only when that count changes. The files that are not named are named as the named ones are fixed. A start with more than 20 flag sets reports them as ready in one line with the count; up to 20 are reported one line each. `/info` shows its first 20 problems at every moment, with codes.

| Symptom | Cause | Fix |
|---|---|---|
| The relay exits at start with `version 2 required` | The file lacks `version: 2` or is in an old format | Add `version: 2` and write the file as in [bootstrap file](bootstrap-config.md) |
| The relay exits and names a key and a line, or a variable | An unknown or invalid key, or a `fromEnv` or `fromFile` secret that is not set | Fix the key, set the variable or create the file. Run `semaphore-cli config validate bootstrap.yaml` |
| The relay exits with `address already in use` | Another process uses the port of a listener | Stop it, or set another address with `--listen` or `--ops-listen` |
| A source reports `AccessDenied` or `403` in the log | The credentials of the S3 connection (or its bucket policy) do not allow the read | Check the `credentials` of the connection and allow `s3:ListBucket` and `s3:GetObject` |
| Every request gets `401` | Wrong key, or the flag set is not loaded yet | Check the `X-API-Key` header. Check `flagSets` in `/info` |
| A request without a key gets `401` | No flag set is public | Add a flag set with `public: true`, see [public flag sets](public-flag-sets.md) |
| An ops path answers `404` | The relay has no `ops` listener | Add a listener with `role: ops` |
| First requests after a deploy get the default segment answers | The store was not routeable yet when the relay became ready | Set `startup: wait` on the Valkey or Redis connection, see [probes](probes-and-metrics.md) |
| `/readyz`, `/livez` and `/startupz` answer 503 `waiting-for-connections`, then the relay exits with status 1 | A connection with `startup: wait` did not answer inside `startTimeout`. The `ERROR` line names the connection, its kind, its address and the cause | Fix the address, the route or the credentials as the `error` class says (table below), or raise `startTimeout`. TLS turned on against a plain-text server shows as `timeout`, so it fails at `startTimeout`, not at once. In Kubernetes the `startupProbe` on `/startupz` must cover `startTimeout` plus a margin, see [probes](probes-and-metrics.md) |
| The file is refused with `startup: fail is gone` | `fail` was removed | Write `startup: wait`: it does the same |
| `/readyz` stays at `waiting-for-flag-sets` | A source does not answer | Check the connection and its network. A listing that does not answer holds `/readyz` until `startTimeout`; then the relay exits with status 1 and the log names the source. A file that does not answer holds the flag set until `startTimeout`, and it shows as `timeout` in `/info` |
| The log says `flag source: waiting, as its store asked` | The store answered with `Retry-After` | The next request to it is no earlier than the `until` time (UTC); a longer backoff of the relay still applies. When that is after `startTimeout` and the source was never read or restored from the cache directory, the start fails: raise `startTimeout` or wait out the limit of the store. After a throttling answer (429, 503, an S3 throttle code, a rate limit answer such as a GitHub 403) every source of an `http`, `github`, `gitlab`, `bitbucket` or `s3` connection waits; only the time or a restart ends it. A throttled GitHub App token renewal that asks for a wait (`Retry-After`) or names a reset time does the same, also while the token is still valid: GitHub says to send nothing until the wait is over, as going on can extend the limit |
| `/readyz` stays at `flag-source-unread` | A flag source failed its first read, usually access denied (IAM) or a wrong bucket | Read the `ERROR` log line `a flag source cannot be read and has never been read`: it names the source and the cause. Fix the policy, the credentials or the bucket name. The pod becomes ready as soon as the source is read once; after `startTimeout` the relay exits with status 1 and Kubernetes restarts it. A very large first load that needs longer than `startTimeout` exits the same way: raise `startTimeout` |
| A file shows `timeout` in `/info` | The store takes longer to read the file than the relay waits for it (at least 5 s, at most 30 s, the same for every file; only the first pass at the start has no such bound: it uses the start deadline instead). The read goes on and the file is applied when it ends, up to the `timeouts.request` of the connection | Check the store and the size of the file. `flagSources.slowReads` in the `/info` answer of the ops port counts the reads that still run (absent when none) |
| `/readyz` says `degraded` | A source that was read before, or a file, has a problem now | Read `config.flagSources` and `config.flagSets[].problems` in `/info` |
| A flag is missing or a change is not served | The file does not exist, the `key` or `prefix` is wrong, or the file is invalid and the last good version stays | Check the path. Find an invalid file under `invalid` in `/info`, fix it, and wait one `pollInterval` |
| A bootstrap change has no effect after `SIGHUP` | The setting needs a restart, or the reload was rejected (for example a `fromEnv` variable that is not set). A rejected reload can still apply changed sources | Look at `pendingRestart` and `lastRejected` in `/info` and at the log, then restart if needed |
| `/info` says `admin-key-collision` | An admin key is also a flag set key | Give the admin key a different value |

## The connection check at start

Right after the start the relay checks each S3, Valkey and Redis connection of the bootstrap file that something uses, each exporter, and each Valkey or Redis connection with `startup: wait` even when nothing uses it yet, and writes one line for it:

- The line comes once, with `attempts` (the number of tries). It says `passed` when a try worked and `failed` when the bound ended. The state lines of the same connection wait for it.
- A connection that nothing uses is skipped, unless it has `startup: wait`: that one is dialled and checked anyway.
  - `startup: skip` is the same as no `startup` key: it never makes the relay dial a connection that nothing uses.
  - A skipped line is at `DEBUG` and counts in the summary.
- Every exporter has a line with `use=exporter` and its name (a `readConnection` has one of its own), see [exporters](#how-do-i-know-my-exporter-works).
  - A connection that segments and an exporter both use has one line for each use.
- With `startup: skip` (the default) the check runs in the background. The relay does not wait for it, and a failed check never stops it and never changes `/readyz`.
- With `skip` only a refused connection, a DNS failure and a timeout are tried again quietly until the bound of the check ends. Any other failure (a reset, `LOADING`) ends the check after one try.
- With `startup: wait` (Valkey and Redis) every failure that waiting can cure is tried again until `startTimeout`: anything but `auth`, `tls` and `permission` (a command that the ACL of the user forbids, `NOPERM`), so a reset and `LOADING` too. Those three end the start at once.
- With `wait` the check holds the start until it passes and fails the start when it does not. See [probes](probes-and-metrics.md).
- The line is not repeated: a store that comes back is picked up by the normal reads.

```text
level=INFO msg="connection check passed" connection=control kind=s3 endpoint="s3://acme-flags (eu-west-1)" attempts=1 duration=2ms
level=WARN msg="connection check failed" connection=audiences kind=valkey endpoint=valkey.internal:6379 attempts=12 duration=3.004s error=timeout cause="no answer within the bound: check the route to the address, the firewall and the connect timeout"
level=INFO msg="connections checked" passed=1 failed=1 skipped=0
```

The check is one authenticated read-only call through the client the relay reads with: `PING` for Valkey and Redis, `HeadBucket` for an S3 flag source (it needs `s3:ListBucket`, which the flag source needs anyway). The line never holds a password, key or URL. The same result is on `/metrics` as `semaphore_connection_check{connection,kind,use,exporter,result}`. Other flag source kinds are checked on their first read.

| `error` | What to check |
|---|---|
| `refused` | Nothing listens at the address: host, port, firewall |
| `timeout` | No answer within the connect timeout: route, firewall, black-holed address |
| `dns` | The host name does not resolve from the relay |
| `tls` | `tls.enable`, the CA bundle, the server name |
| `auth` | The user, the password or the access key |
| `permission` | The ACL or the policy forbids the call |
| `not_found` | The bucket does not exist, or the region is wrong |
| `waiting` | An `s3` flag source was throttled and asked for a wait: the `cause` names the time (UTC). See the `waiting, as its store asked` row above |
| `other` | Read the log lines of the source that follow |

## How do I know my exporter works

Every exporter is checked at the start, with its own connection and settings, and the line names the exporter.

- A check needs no more rights than the exporter. A call that the permissions of the identity refuse (`AccessDenied`) still passes: the store answered and took the login.
  - Only such a refusal by the store itself passes. A role or token that cannot be obtained, any other refusal code (a wrong clock, a disabled API or account) and a PostgreSQL user with no right to connect are failures.
  - Three checks do not accept a refusal and fail: the Valkey exporter (`MULTI` or `DISCARD` refused), the Redis exporter (`PING` refused) and PostgreSQL. A `readConnection` of a Valkey or Redis exporter accepts a refused `PING`.
- The call is: a one-key listing (S3), a describe or get of the stream, queue, table, topic, bucket, dataset or container, a statement listing (Redshift), a ping (PostgreSQL, MongoDB), the broker metadata (Kafka).
- A kind with nothing to call logs `connection not checked` with a `reason`: `file`, `log`, `opentelemetry`, `webhook`.
  - That line is at `INFO` and counts as `skipped` in `connections checked`.
- A failed check never stops the relay, except on a connection with `startup: wait` (Valkey, Redis). An exporter without a `connection` of the file is named `connection=exporters.<name>`.

```text
level=INFO msg="connection check passed" exporter=usage-out exporterKind=valkey checked=connect,transactions connection=store kind=valkey endpoint=valkey.internal:6379 duration=2ms
level=WARN msg="connection check failed" exporter=usage-out exporterKind=valkey checked=connect,transactions connection=store kind=valkey endpoint=valkey.internal:6379 duration=1ms error=permission cause="the identity may not run the check: check the ACL or the policy"
```

- `checked=connect,transactions` (Valkey): the relay connected, logged in and ran `MULTI` and `DISCARD`, which the documented exporter ACL grants. No key is written.
- `checked=connect` (Redis): the relay connected, logged in and ran `PING`. Every other kind that is checked says `checked=connect` too.
- A `readConnection` that differs from `connection` has its own line with `checked=connect`: the relay connected, logged in and sent `PING`. A user whose ACL refuses `PING` passes.
- The write commands (`HINCRBY`, `ZADD` and the others) are proven by the first flush, not by the check.

After the start the exporter tells its state changes, never one line per flush:

```text
level=INFO msg="the exporter delivered its first batch" events=1 duration=0s
level=WARN msg="a batch is kept for the next flush: the export failed through every attempt" events=1 attempts=1 class=other
level=INFO msg="the exporter exports again: the failure that was logged has ended" failedFlushes=1000 failedFor=4m0s
```

- The first line comes once, after the first batch the store took. No such line after a while means nothing was delivered: read the check line and the failure line.
- A failing exporter logs one warning (a new class is logged at once; a changed message in the same class at most once a minute; and a reminder every 15 minutes). 1,000 failing flushes are one line.
- The events are kept and sent again while the exporter has the retry policy `keep` (the default). With `onExhausted: drop` the line says `dropped` and they are lost.
- A failure with a known class (`auth`, `permission`, `refused`, `dns`, `tls`, `timeout`) also has `connectionError` and a fixed `cause`.

## How do I know my segment store works

A Valkey or Redis connection that a segment uses is checked once at start, with what the relay does anyway: the
connect, the login and the permission probes of the store (no extra command). One line says the result:

```text
level=INFO msg="connection check passed" connection=audiences kind=valkey endpoint=valkey:6379 checked=connect,login,commands segments=audience segmentsBound=1
level=WARN msg="connection check failed" connection=audiences kind=valkey endpoint=valkey:6379 segments=audience segmentsBound=1 error=refused cause="..."
```

The `error` is `refused`, `dns`, `tls`, `auth`, `permission` or `timeout`. A connection that no segment uses is not
reported. After the start the log tells state changes only, never one line for each lookup: the first answer of the
store (INFO), the store starting to fail (one WARN, however many lookups fail; its segments answer `STORE_ERROR` and
each flag follows the `onError` of its segment), and the store back (one INFO with the number of failed calls and how
long it lasted).

In a trace, the span of the evaluation shows whether the store was asked: `semaphore.segment.cache_hits`,
`semaphore.segment.store_lookups`, `semaphore.segment.coalesced` and `semaphore.segment.store_calls` (zero: this evaluation
started no store call, so there is no client span of the store below it; `cache_hits` and `coalesced` tell a cache
answer from a joined call), and `semaphore.segment.error_class`
when the call failed.

## Reading the flag file log

A relay that serves flags writes a few lines about its flag files. The examples are the output of the relay with
`--log-format text`, without the `ts` and `caller` fields. The default format is JSON with the same fields.

```text
level=info msg="runtime reload" component=engine outcome=applied code=applied generation=1 snapshot=1 flagsets.created=2 flagsets.updated=0 flagsets.deleted=0 flags.created=2 flags.updated=0 flags.deleted=0 objects.ok=2 objects.stale=0 objects.missing=0 objects.pending=0 objects.invalid=0 rejected=0 duration=0.000175128
level=info msg="flag data: a flag set is ready" flagSet=default
level=warn msg="flag data: a flag set file is not usable" file="the flags section of the bootstrap file" reason="flags files/flags/a.yaml: the object is not a valid document: decode error at line 1" keptPrevious=true serving="the flag set keeps serving its last good version" flagSet=default
level=info msg="flag data: a flag set file that was reported is valid again" file="the flags section of the bootstrap file"
```

- `runtime reload` is one line for each pass that changed something, with the number of flag sets and flags created,
  updated and deleted, and the state of the files (`objects.ok`, `stale`, `missing`, `pending`, `invalid`). A poll that
  changed nothing writes no line. `outcome=applied` is the normal case. A rejected pass is a `warn` line with a `code`
  and a `detail`, and the relay keeps the previous version.
- `a flag set file is not usable` is a problem of one file. `reason` says why, `keptPrevious=true` says that the last
  good content is still served, and `serving` says what the relay does meanwhile. The line comes once, after the next
  complete pass that sees the same problem (a file that is only half written is not reported), not at every poll.
- `a flag set file that was reported is valid again` comes once when a reported file loads again. Nothing is logged for
  a file that was never reported.
- `a file of a flag set is not failing any more` is the same for one file of a flag set that names several files.
- `a flag set file lost a name, API key or public flag key to another file` is an `error`: two files claim the same
  flag set name, API key or public flag key. The source listed first keeps it and the other file is not served (see [flag sources](flag-sources.md)). Change one of them.
- `bootstrap settings changed that need a restart` (`warn`, with the names of the settings, never the values) comes once
  when you change such a setting and send `SIGHUP`. See [run, reload and stop](run-reload-stop.md).

## A panic inside the relay

A bug can make a request handler or a background task panic. The relay keeps serving.

- A request that panics before it sent anything is answered with `500` and the error body of the relay. The `500` carries the headers of the relay (the CORS headers, on the main listener only, the version headers, `X-Content-Type-Options`) and `Cache-Control: no-store`, and none that the failing handler had set (a cookie, an `ETag`, a length), so a browser client can read it and a cache never stores it. The body never shows the panic: the value is only in the log record.
- A request that panics after its answer had started (a stream, a bulk evaluation that was being sent) cannot get a `500`: the relay logs the panic and then closes the connection, so the client sees an error (an unexpected end of the body, or a reset stream) and never a cut answer that reads as complete. The access log has one record for the request, and the request is counted in `semaphore_requests_total`, both with the status that was sent (`200` for a stream that had started). A websocket request is the exception: the websocket library writes its `101` answer straight onto the connection, so the relay never sees it. After an upgrade the access record and `semaphore_requests_total` show `200` when the connection closes normally, and when the handler panics after the upgrade the connection is closed (the client sees an abnormal closure, and no `500` is written to it), the panic is logged and counted in `semaphore_http_panics_recovered_total`, the access record has status `0` at the error level, and the request is not counted in `semaphore_requests_total`.
- A request whose connection is aborted before anything was sent has an access record with status `0` at the error level, and is not counted in `semaphore_requests_total` (no status was sent to count).
- The log has a record `panic recovered` at the error level, with the request ID (a request ID that the client sent is cut to 256 bytes), the panic value and a stack (this record comes from the HTTP library, which logs the value; the background records below log the type only).
- `semaphore_http_panics_recovered_total{listener}` counts the recovered panics, also a panic after the answer had started (it is logged and counted, and the connection is closed). `listener` is `api` or `ops`. Both series exist at 0 from the start. Alert on any increase.
- A panic in the layers around the handlers (CORS, metrics, access log, request logger) is recovered by `net/http` for that one connection: the connection is closed (the client gets no `500` body), the relay logs the panic at the error level through the server error log, and the next request on a new connection is served. This case is not counted by the counter above.
- A background task (a poll of a source, an event delivery, a stream send) logs `panic recovered in background work` at the error level, with a `work` name, the `panicType` and a stack. A task that someone waits for (a close of an exporter, a token exchange, a dial, a check of the flag sources, a read of an input) turns the panic into an error for that caller, so nothing waits for ever.
- Events that a dispatcher worker lost to a panic are counted in `semaphore_events_dropped_total` with `reason` `panic`.
- That pass or batch is lost. A loop that panics counts the pass as failed, waits longer before the next one, and goes on.
- Two panics leave a state behind until the next change. A panic while the relay queues the change of a rebuilt flag set for the streams: the new flags are already served, but the streams are not told until that flag set changes again. A panic while the relay applies one event of a flag file: the file stays on its previous version until that file changes again. A panic while a stream sends a change disconnects the clients of that flag set, so they reconnect and fetch the current state.
- A panic does not change `/readyz`. Search the log for these two messages and report them with the stack.

## Request log lines that end in `[cut: N bytes]`

The request log cuts a long path, query, host or user agent at 2,048 bytes and writes the full length as
`N`. A client that sends such values is the cause. A request ID over 256 bytes is cut before the log sees it, with no
marker. A `404` for a path that no route serves is logged at `debug`, as is a CORS preflight (`403`) that the main port refuses.

## Shutdown with undelivered events

If an exporter does not finish within its drain window, the relay stops waiting for it, logs one `warn` record `shutdown finished with undelivered events` with `exportersCut` and `notConfirmedDelivered` (the number of events not confirmed delivered), and exits with `0`. No such record means every event was delivered.

## Check a flag file before you ship it

```shell
semaphore-cli lint flags.yaml --format=yaml
```

`--format` is the format of the file: `yaml`, `json` or `toml`.

The relay can check a file too: `POST /admin/v1/flags/validate` on the `ops` listener, see [endpoints](endpoints.md).

Still stuck? Open an issue at <https://github.com/BlackbirdWorks/semaphore/issues> with the relay log and the output of `semaphore-cli config validate`.
