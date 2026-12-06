# Full example

A relay with one flag set, four flags and a small Go client that calls it. Copy the two `.example.yaml` files to start
your own setup. The relay reads `flags.example.yaml` from the directory of the bootstrap file, so nothing needs a
rename. The API key `example-api-key-change-me` is a placeholder: change it before you use the files for real.

| File | What it is |
|---|---|
| `bootstrap.example.yaml` | Bootstrap file of the relay: a `file` connection, one flag set, one API key, two listeners |
| `flags.example.yaml` | Four flags: a boolean, a string with a targeting rule, a JSON flag, a 50/50 percentage rollout |
| `client/main.go` | Go program that evaluates flags over OFREP with the standard library only |

## 1. Run the relay

Run from this directory, because the bootstrap file names the flag file by a relative path. The client API listens on
`127.0.0.1:1031`, the ops port on `127.0.0.1:1032`.

```shell
semaphore --config bootstrap.example.yaml
```

From a clone of the repository, without an installed binary: `go run ../../cmd/relayproxy --config bootstrap.example.yaml`.

## 2. Run the client

In a second shell, in this directory. Flags: `-url` (default `http://127.0.0.1:1031`) and `-key` (default
`example-api-key-change-me`). The program exits with a non-zero status when a call fails.

```shell
go run ./client
```

```text
banner-text for user-1 (free plan): Welcome (variant standard)
banner-text for user-2 (pro plan): Welcome back, pro member (variant pro)
all flags for user-1: 4
  banner-text = Welcome (STATIC)
  checkout-limits = map[maxItems:10 maxTotal:500] (STATIC)
  new-checkout = true (STATIC)
  new-search = false (SPLIT)
```

The two users get two answers for `banner-text`: the rule `plan eq "pro"` matches only the second one. `new-search`
depends on the `targetingKey`, so another key may get `true`.

## The same calls with curl

```shell
curl -s -X POST http://127.0.0.1:1031/ofrep/v1/evaluate/flags/banner-text \
  -H 'X-API-Key: example-api-key-change-me' -H 'Content-Type: application/json' \
  -d '{"context":{"targetingKey":"user-2","plan":"pro"}}'
```

```text
{"key":"banner-text","value":"Welcome back, pro member","reason":"TARGETING_MATCH","variant":"pro","metadata":{"evaluatedRuleName":"pro users","gofeatureflag_cacheable":true,"semaphore_cacheable":true}}
```

All flags in one call:

```shell
curl -s -X POST http://127.0.0.1:1031/ofrep/v1/evaluate/flags \
  -H 'X-API-Key: example-api-key-change-me' -H 'Content-Type: application/json' \
  -d '{"context":{"targetingKey":"user-1","plan":"free"}}'
```

Edit `flags.example.yaml` while the relay runs: it serves the change within about 2 seconds.
