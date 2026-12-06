# Full example

The full example is a bootstrap file, a flag file and a small Go client that calls the relay. You can copy the two
`.example.yaml` files and start your own setup from them. All files are in the repository, in
[examples/full](https://github.com/BlackbirdWorks/semaphore/tree/main/examples/full).

## The bootstrap file

`bootstrap.example.yaml` has one `file` connection (the directory of the file), one flag set with one API key, and two
listeners: the client API on port 1031 and the ops port on 1032. Change the API key before you use it for real.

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

Or without an installed binary: `go run ../../cmd/relayproxy --config bootstrap.example.yaml`. The relay serves the flags
when `http://127.0.0.1:1032/readyz` answers 200. It looks at the flag file again every 2 seconds, so an edit is live
within a few seconds.

## Run the client

The client uses only the standard library of Go plus two small packages of this repository (JSON options and a bounded
read). It evaluates `banner-text` for two users, a free one and a pro one, and then every flag in one call. It has two
settings: `-url` (default `http://127.0.0.1:1031`) and `-key` (default `example-api-key-change-me`). It exits with a
non-zero status when a call fails. In a second shell:

```shell
cd examples/full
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

The two users get two answers because the rule `plan eq "pro"` matches only the second one. `new-search` depends on the
`targetingKey`: another key may get `true`.

## The same calls with curl

```shell
curl -s -X POST http://127.0.0.1:1031/ofrep/v1/evaluate/flags/banner-text \
  -H 'X-API-Key: example-api-key-change-me' -H 'Content-Type: application/json' \
  -d '{"context":{"targetingKey":"user-2","plan":"pro"}}'
```

The call is an [OFREP](../openfeature/ofrep.md) evaluation. To use the flags from an application, use an OpenFeature SDK
as shown there.
