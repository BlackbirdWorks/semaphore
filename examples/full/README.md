# Full example

A relay with one flag set, four flags and a small Go client that calls it through the OpenFeature SDK. Copy the two `.example.yaml` files to start
your own setup. The relay reads `flags.example.yaml` from the directory of the bootstrap file, so nothing needs a
rename. Before you use the files for real, read "Change before real use" below.

| File | What it is |
|---|---|
| `bootstrap.example.yaml` | Bootstrap file of the relay: a `file` connection, one flag set, one API key, two listeners |
| `flags.example.yaml` | Four flags: a boolean, a string with a targeting rule, a JSON flag, a 50/50 percentage rollout |
| `client/` | Go module of its own: a program that evaluates the flags with the OpenFeature Go SDK and the OFREP provider (`client/main.go` is the program, `client/demo/demo.go` the evaluations) |

## 1. Run the relay

Start it from this directory, because the bootstrap file names the flag file by a relative path. The client API listens
on `127.0.0.1:1031`, the ops port on `127.0.0.1:1032`.

```shell
cd examples/full
semaphore --config bootstrap.example.yaml
```

From a clone of the repository, without an installed binary: `go run ../../cmd/relayproxy --config bootstrap.example.yaml`
(also from `examples/full`).

If you start the relay from another directory, for example the repository root with `--config examples/full/bootstrap.example.yaml`, it starts but serves no flags and logs `flag data: a flag set file is not usable` with `the object does not exist`. With a wrong config path it stops with `read bootstrap file bootstrap.example.yaml: open bootstrap.example.yaml: no such file or directory`.

## 2. Run the client

In a second shell. The client is a Go module of its own (`client/go.mod`) that imports the OpenFeature Go SDK and the
OFREP provider, nothing of this repository. Flags: `-url` (default `http://127.0.0.1:1031`) and `-key` (default
`example-api-key-change-me`). The program exits with a non-zero status when the relay is unreachable, refuses the key or
does not know a flag, and prints the SDK's message with one hint line.

```shell
cd examples/full/client
go run .
```

```text
banner-text for user-1 (country US): Welcome (variant standard)
banner-text for user-2 (country FR): Bienvenue (variant french)
new-checkout for user-1: true (variant enabled)
checkout-limits for user-1: map[maxItems:10 maxTotal:500] (variant small)
```

The two users get two answers for `banner-text`: the rule `country eq "FR"` matches only the second one. The flag
`new-search` (a 50/50 rollout by `targetingKey`) is in the flag file for you to try.

## The same calls with curl

```shell
curl -s -X POST http://127.0.0.1:1031/ofrep/v1/evaluate/flags/banner-text \
  -H 'X-API-Key: example-api-key-change-me' -H 'Content-Type: application/json' \
  -d '{"context":{"targetingKey":"user-2","country":"FR"}}'
```

```text
{"key":"banner-text","value":"Bienvenue","reason":"TARGETING_MATCH","variant":"french","metadata":{"evaluatedRuleName":"french visitors","gofeatureflag_cacheable":true,"semaphore_cacheable":true}}
```

All flags in one call:

```shell
curl -s -X POST http://127.0.0.1:1031/ofrep/v1/evaluate/flags \
  -H 'X-API-Key: example-api-key-change-me' -H 'Content-Type: application/json' \
  -d '{"context":{"targetingKey":"user-1","country":"US"}}'
```

```text
{"flags":[{"key":"banner-text","value":"Welcome","reason":"STATIC","variant":"standard"},{"key":"checkout-limits","value":{"maxItems":10,"maxTotal":500},"reason":"STATIC","variant":"small"},{"key":"new-checkout","value":true,"reason":"STATIC","variant":"enabled"},{"key":"new-search","value":false,"reason":"SPLIT","variant":"disabled"}]}
```

Edit `flags.example.yaml` while the relay runs: it serves the change within about 2 seconds.

## Use the client in your own project

Copy `client/main.go` (it registers the provider with the global OpenFeature API) and the calls of `client/demo/demo.go` that you need, and run `go get github.com/open-feature/go-sdk github.com/open-feature/go-sdk-contrib/providers/ofrep`
in your module. Any OpenFeature SDK with an OFREP provider works the same way: see
[OFREP](../../docs/userguide/openfeature/ofrep.md).

## Change before real use

- The API key `example-api-key-change-me` is a placeholder: set your own in `bootstrap.example.yaml` and in the client.
- Both listen addresses are `127.0.0.1`, which accepts local connections only. In Docker or on a server, set the
  address that your clients reach for the main listener. Keep the ops listener private: do not expose it to the internet.
