# Full example

The full example is a bootstrap file, a flag file and a small Go client that uses the OpenFeature SDK to call the relay. You can copy the two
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

Start it from the directory of the files. From another directory the relay behaves in one of two ways:

- With a path to the files, for example `--config examples/full/bootstrap.example.yaml` from the repository root, it
  starts but serves no flags. It logs `flag data: a flag set file is not usable` with `the object does not exist`.
- With a wrong config path it stops with `read bootstrap file bootstrap.example.yaml: open bootstrap.example.yaml: no such file or directory`.

## Run the client

The client is a Go module of its own that imports the OpenFeature Go SDK and its OFREP provider, and nothing of this
repository. It evaluates `banner-text` for two users, one from the US and one from France, then `new-checkout` and
`checkout-limits`. Its settings are `-url` (default `http://127.0.0.1:1031`) and `-key` (default
`example-api-key-change-me`). It exits with a non-zero status when the relay is unreachable, refuses the key or does not
know a flag. In a second shell:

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

The two users get two answers because the rule `country eq "FR"` matches only the second one. This is the program,
`main.go`. It registers the provider with the global OpenFeature API, as an application does:

<<< @/../../examples/full/client/main.go{go}

The evaluations are in `demo/demo.go`. They take any OpenFeature client, so a test can pass its own:

<<< @/../../examples/full/client/demo/demo.go{go}

When a call fails, the client prints the SDK's message and one hint line. The SDK reports an unreachable relay and a
refused key alike (`GENERAL`), so they share one hint; an unknown flag, often a wrong port, gets its own.

## The same calls with curl

```shell
curl -s -X POST http://127.0.0.1:1031/ofrep/v1/evaluate/flags/banner-text \
  -H 'X-API-Key: example-api-key-change-me' -H 'Content-Type: application/json' \
  -d '{"context":{"targetingKey":"user-2","country":"FR"}}'
```

```text
{"key":"banner-text","value":"Bienvenue","reason":"TARGETING_MATCH","variant":"french","metadata":{"evaluatedRuleName":"french visitors","gofeatureflag_cacheable":true,"semaphore_cacheable":true}}
```

To use the flags in your own application, copy `main.go` and the evaluation calls you need. Any OpenFeature SDK with an OFREP provider works the same way:
see [OFREP](../openfeature/ofrep.md).
