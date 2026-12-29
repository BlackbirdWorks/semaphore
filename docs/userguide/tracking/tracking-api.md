# Tracking API

Your application can send its own events to the relay, for example "the user bought something", and the relay hands
them to an exporter with `eventType: tracking`. Joined with the `feature` records of [flag usage
tracking](flag-usage-tracking.md), they show which variation led to which outcome. An OpenFeature provider that
implements the OpenFeature Tracking API sends them for you (`client.track(...)`). Plain OFREP providers do not: use
a direct HTTP call, as below.

## Send events

One route takes evaluation events and tracking events: `POST /v1/data/collector` on the client API port,
served with `server.inProcessEvaluation: true`. It needs the
API key of a flag set (`X-API-Key`), or no key when a [public flag set](../relay-proxy/public-flag-sets.md) exists.
The body is JSON with a list of `events`:

```shell
curl -s -X POST http://127.0.0.1:1031/v1/data/collector \
  -H 'X-API-Key: <your-api-key>' -H 'Content-Type: application/json' \
  -d '{"events":[{"kind":"tracking","contextKind":"user","userKey":"user-123","creationDate":1796532500,
       "key":"checkout","evaluationContext":{"targetingKey":"user-123"},"trackingEventDetails":{"value":12.5}}]}'
```

```json
{"ingestedContentCount":1}
```

`ingestedContentCount` is the number of events the relay accepted. An event the relay cannot read is not counted.

| Field | Meaning |
|---|---|
| `kind` | `tracking` for an action of your application; `feature` for a flag evaluation a client reports (any other value is stored as `feature`) |
| `contextKind` | `user`, or `anonymousUser` |
| `userKey` | the targeting key of the user |
| `creationDate` | Unix time in seconds (UTC) when the event happened |
| `key` | the name of the event, for example `checkout` |
| `evaluationContext` | the context used for flag evaluation, so the event can be joined with `feature` records |
| `trackingEventDetails` | optional: a numeric `value` and any other fields you want to keep |

With the `file` exporter of `eventType: tracking` in place, the event above is written as this line:

```json
{"kind":"tracking","contextKind":"user","userKey":"user-123","creationDate":1796532500,"key":"checkout","evaluationContext":{"targetingKey":"user-123"},"trackingEventDetails":{"value":12.5}}
```

The exporter is described in [flag usage tracking](flag-usage-tracking.md#turn-it-on). A `feature` event goes to the
exporters of type `feature` in the same way.

## Limits

Set in the [bootstrap file](../relay-proxy/bootstrap-config.md) under `server.collector`:

| Key | Default | Meaning |
|---|---|---|
| `maxBodySize` | `16MiB` | the largest request body; a larger one gets `413` and nothing is queued |
| `maxEvents` | `20000` | the most events in one request; more gets `413` and nothing is queued; `0` means the default |
| `maxInFlightSize` | `32MiB` | the most bytes of request bodies decoded and handled at one time (a body still being sent does not count); a request that does not fit gets `503` with `Retry-After` |

One event has its own limits. An event over them is not kept and is not counted in `ingestedContentCount`; the rest of
the request is:

- `metadata`, `evaluationContext`, `trackingEventDetails` and the `meta` of the request: 64 entries per object or list,
  strings and names of 1024 bytes, two levels of objects or lists below the field.
- `value`: 64KiB and 64 levels.
- A name written more than once in one object counts each time towards these bounds. See
  [repeated names](#repeated-names) for the value that is kept.
- A field of an event written again (`metadata`, `value` and the others) replaces the earlier one.
- A `meta` object written again is merged with the earlier one.
  - `"meta": null` clears the earlier `meta`. An event keeps its own `metadata`.
- A string over its bound is refused even when a later member of the same name replaces it inside one `meta` or event
  field.

A change to these keys applies after a restart. A request with a body that is not valid JSON gets `400`.

Without a public flag set, a request with no key or a wrong key gets `401`. Where a public flag set exists, anyone who
can reach the relay can write tracking events: keep the relay behind your own network rules if that matters.

### Repeated names

A name written twice in one object, for example `{"a":1,"a":2}`:

| Earlier | Later | Result |
|---|---|---|
| object | object | merged: `{"a":{"k1":1},"a":{"k2":2}}` keeps `k1` and `k2`; a name in both follows this table |
| list, string, number or boolean | the same type | the later value (lists are not joined) |
| any value, `null` included | `null` | `null` |
| `null` | any value | the later value |
| object, list, string, number or boolean | another of these types | `400` for the whole request, as a body that cannot be read |

Next: [reading usage](reading-usage.md).
