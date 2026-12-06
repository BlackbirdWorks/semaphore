# Full example

The full example is a bootstrap file, a flag file and a small Go client that calls the relay. You can copy the two
`.example.yaml` files and start your own setup from them. All files are in the repository, in
[examples/full](https://github.com/BlackbirdWorks/semaphore/tree/main/examples/full).

## The bootstrap file

`bootstrap.example.yaml` has one `file` connection (the directory of the file), one flag set with one API key, and two
listeners: the client API on port 1031 and the ops port on 1032. Before real use, change the API key and the two
listen addresses: `127.0.0.1` accepts local connections only, so in Docker or on a server set the address that your
clients reach for the main listener, and keep the ops port private.

<<< @/../../examples/full/bootstrap.example.yaml{yaml}

## The flags

`flags.example.yaml` has four flags: a boolean, a string with a targeting rule, a JSON flag and a percentage rollout.
See [create flags](../configure-flags/create-flags.md), [targeting](../configure-flags/target-with-flags.md) and
[rollouts](../configure-flags/rollouts.md).

<<< @/../../examples/full/flags.example.yaml{yaml}

## Run the relay

Start it from the directory of the files, because the bootstrap file names the flag file by a relative path. In a
clone of the repository:

```shell
cd examples/full
semaphore --config bootstrap.example.yaml
```

Or without an installed binary: `go run ../../cmd/relayproxy --config bootstrap.example.yaml` (also from `examples/full`). The relay serves the flags
when `http://127.0.0.1:1032/readyz` answers 200. It looks at the flag file again every 2 seconds, so an edit is live
within a few seconds.

Start it from the directory of the files. If you start the relay from another directory, for example the repository root with `--config examples/full/bootstrap.example.yaml`, it starts but serves no flags and logs `flag data: a flag set file is not usable` with `the object does not exist`. With a wrong config path it stops with `read bootstrap file bootstrap.example.yaml: open bootstrap.example.yaml: no such file or directory`.

## Run the client

The client uses only the standard library of Go plus two small packages of this repository (JSON options and a bounded
read). It evaluates `banner-text` for two users, one from the US and one from France, and then every flag in one call. It has two
settings: `-url` (default `http://127.0.0.1:1031`) and `-key` (default `example-api-key-change-me`). It exits with a
non-zero status when a call fails. In a second shell:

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

The two users get two answers because the rule `country eq "FR"` matches only the second one. `new-search` depends on the
`targetingKey`: another key may get `true`.

## The same calls with curl

```shell
curl -s -X POST http://127.0.0.1:1031/ofrep/v1/evaluate/flags/banner-text \
  -H 'X-API-Key: example-api-key-change-me' -H 'Content-Type: application/json' \
  -d '{"context":{"targetingKey":"user-2","country":"FR"}}'
```

```text
{"key":"banner-text","value":"Bienvenue","reason":"TARGETING_MATCH","variant":"french","metadata":{"evaluatedRuleName":"french visitors","gofeatureflag_cacheable":true,"semaphore_cacheable":true}}
```

To use the client in your own project: it imports two helper packages of this repository (`pkgs/jsonkit`,
`pkgs/boundedio`) and `encoding/json/v2`. Either run `go get github.com/blackbirdworks/semaphore` and keep the imports,
or replace them with the standard `encoding/json` and `io.LimitReader`. Any OpenFeature SDK with an OFREP provider can
take the place of this client: see [OFREP](../openfeature/ofrep.md).

The call is an [OFREP](../openfeature/ofrep.md) evaluation. To use the flags from an application, use an OpenFeature SDK
as shown there.
