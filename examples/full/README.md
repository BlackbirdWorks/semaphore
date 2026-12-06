# Full example

A relay with one flag set, four flags and a small Go client that calls it. Copy the two `.example.yaml` files to start
your own setup. The relay reads `flags.example.yaml` from the directory of the bootstrap file, so nothing needs a
rename. Before you use the files for real, read "Change before real use" below.

| File | What it is |
|---|---|
| `bootstrap.example.yaml` | Bootstrap file of the relay: a `file` connection, one flag set, one API key, two listeners |
| `flags.example.yaml` | Four flags: a boolean, a string with a targeting rule, a JSON flag, a 50/50 percentage rollout |
| `client/main.go`, `client/ofrep/` | Go program that evaluates flags over OFREP with the standard library only: `main.go` starts it, `ofrep/` holds the code |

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

In a second shell, in `examples/full`. Flags: `-url` (default `http://127.0.0.1:1031`) and `-key` (default
`example-api-key-change-me`). The program exits with a non-zero status when a call fails.

```shell
cd examples/full
go run ./client
```

```text
banner-text for user-1 (country US): Welcome (variant standard)
banner-text for user-2 (country FR): Bienvenue (variant french)
all flags for user-1: 4
  banner-text = Welcome (STATIC)
  checkout-limits = map[maxItems:10 maxTotal:500] (STATIC)
  new-checkout = true (STATIC)
  new-search = false (SPLIT)
```

The two users get two answers for `banner-text`: the rule `country eq "FR"` matches only the second one. `new-search`
depends on the `targetingKey`, so another key may get `true`.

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

`client/ofrep` imports two helper packages of this repository (`pkgs/jsonkit`, `pkgs/boundedio`) and `encoding/json/v2`.
In your own module either run `go get github.com/blackbirdworks/semaphore` and keep the imports, or replace them with
the standard `encoding/json` and `io.LimitReader`. Any OpenFeature SDK with an OFREP provider can take the place of this
client: see [OFREP](../../docs/userguide/openfeature/ofrep.md).

## Change before real use

- The API key `example-api-key-change-me` is a placeholder: set your own in `bootstrap.example.yaml` and in the client.
- Both listen addresses are `127.0.0.1`, which accepts local connections only. In Docker or on a server, set the
  address that your clients reach for the main listener. Keep the ops listener private: do not expose it to the internet.
