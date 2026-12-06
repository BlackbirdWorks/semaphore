# Getting started

This guide runs a relay on your machine. The relay reads flag files from a directory, so you need no Docker and no
cloud account. You write a [bootstrap file](bootstrap-config.md) and a flag, start the relay, evaluate the flag and
change it. Nothing restarts.

Run each block in the same shell and the same directory. To read from an S3 bucket instead, see
[getting started with S3](getting-started-s3.md).

You need the binaries `semaphore` (the relay) and `semaphore-cli` on your `PATH`. Build them with
`task build-relayproxy build-cli` (they land in `out/bin/`), or see [installation](install.md).

## 1. Write the bootstrap file

The file names one connection, `files`, of type `file`: the directory `./store`. The `flags` section says that every
flag file under `flags/` of that connection is part of the one flag set, `default`. It has no API key, so it is public,
as GO Feature Flag is without `flagsets`. The relay looks again every 2 seconds. The directory must exist.

<!-- docs-test: run -->
```shell
mkdir -p store/flagsets store/flags
cat > bootstrap.yaml <<'YAML'
version: 2
connections:
  files:
    type: file
    path: ./store
flags:
  sources:
    - {connection: files, prefix: flags/}
flagSets:
  pollInterval: 2s
YAML
```

Check it with the loader of the relay. It reports the path and the line of every error.

<!-- docs-test: run -->
```shell
semaphore-cli config validate bootstrap.yaml
```

<!-- docs-test: output -->
```text
bootstrap.yaml: valid
```

## 2. Write a flag

A flag file holds flags. There is no other file to write.

<!-- docs-test: run -->
```shell
cat > store/flags/checkout.yaml <<'YAML'
new-checkout:
  variations:
    enabled: true
    disabled: false
  defaultRule:
    variation: enabled
YAML
```

## 3. Start the relay

The relay runs in the background here, and writes its log to `relay.log`. It listens on port 1051. The probes are on both listeners (the `ops` one is port 1052): `/readyz` answers 200 when the relay is ready.

<!-- docs-test: run -->
```shell
semaphore --config bootstrap.yaml --listen 127.0.0.1:1051 --ops-listen 127.0.0.1:1052 > relay.log 2>&1 &
echo $! > relay.pid
until curl -sf http://127.0.0.1:1052/readyz > /dev/null; do sleep 1; done
```

## 4. Evaluate a flag

The flag set is public, so the call needs no key. The call is an OFREP evaluation, the protocol of the standard OpenFeature SDKs.

<!-- docs-test: run -->
```shell
curl -s http://127.0.0.1:1051/ofrep/v1/evaluate/flags/new-checkout -X POST \
  -H 'Content-Type: application/json' \
  -d '{"context": {"targetingKey": "user-123"}}' | grep -o '"value":[a-z]*'
```

<!-- docs-test: output -->
```text
"value":true
```

## 5. Change the flag

Make `disabled` the default and wait until the relay serves it. The relay looks again every 2 seconds, so the change is
live within a few seconds. Nothing restarts.

<!-- docs-test: run -->
```shell
sed 's/variation: enabled/variation: disabled/' store/flags/checkout.yaml > checkout.tmp && mv checkout.tmp store/flags/checkout.yaml
for i in $(seq 30); do
  curl -s http://127.0.0.1:1051/ofrep/v1/evaluate/flags/new-checkout -X POST \
    -H 'Content-Type: application/json' \
    -d '{"context": {"targetingKey": "user-123"}}' | grep -o '"value":[a-z]*' > value.txt
  grep -q false value.txt && break
  sleep 1
done
cat value.txt
```

<!-- docs-test: output -->
```text
"value":false
```

## 6. Clean up

<!-- docs-test: run -->
```shell
kill "$(cat relay.pid)"
```

## Next steps

- Put the files in an S3 bucket instead: [getting started with S3](getting-started-s3.md).
- Give each team its own flag set and API key: [security](security.md) and [public flag sets](public-flag-sets.md).
- Read the [bootstrap file page](bootstrap-config.md) and the [list of flag sources](flag-sources.md).
- Keep the files in git and copy them to the directory or the bucket from your CI: the relay only reads.
