# Getting started with a directory

This guide is [getting started](getting-started.md) without Docker and without an S3 emulator. The relay reads flag
files from a directory on your machine, the same way it reads them from an S3 bucket. You write a
[bootstrap file](bootstrap-config.md) and a flag, start the relay, evaluate a flag, and change the flag. Then you add
flag set files, for the case of several flag sets or an API key for each team. Nothing restarts.

Every command and file on this page is run by a test of the repository (`internal/docstest`), in the order shown. Run
each block in the same shell and the same directory.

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

The relay runs in the background here, and writes its log to `relay.log`. It listens on port 1041 so that it can run next to the [S3 variant](getting-started.md). The probes are on both listeners (the `ops` one is port 1042): `/readyz` answers 200 when the relay is ready.

<!-- docs-test: run -->
```shell
semaphore --config bootstrap.yaml --listen 127.0.0.1:1041 --ops-listen 127.0.0.1:1042 > relay.log 2>&1 &
echo $! > relay.pid
until curl -sf http://127.0.0.1:1042/readyz > /dev/null; do sleep 1; done
```

## 4. Evaluate a flag

The flag set is public, so the call needs no key. The call is an [OFREP](../openfeature/ofrep.md) evaluation.

<!-- docs-test: run -->
```shell
curl -s http://127.0.0.1:1041/ofrep/v1/evaluate/flags/new-checkout -X POST \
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
  curl -s http://127.0.0.1:1041/ofrep/v1/evaluate/flags/new-checkout -X POST \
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

## 6. Several flag sets or API keys per team: flag set files

When each team needs its own flag set and its own key, write a flag set file for each, under a prefix that is not
`flags/`. Add the source to the bootstrap file and tell the relay with `SIGHUP`: the sources apply live. The `flags`
section stays as it is.

<!-- docs-test: run -->
```shell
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
  sources:
    - {connection: files, prefix: flagsets/}
YAML
cat > store/flagsets/web.yaml <<'YAML'
apiKeys: [8d3b5f0e-6a4f-4c8e-9c3e-2f2f5d1a7b10]
flags:
  - key: flags/checkout.yaml
YAML
kill -HUP "$(cat relay.pid)"
for i in $(seq 30); do
  curl -s http://127.0.0.1:1041/ofrep/v1/evaluate/flags/new-checkout -X POST \
    -H 'Content-Type: application/json' -H 'X-API-Key: 8d3b5f0e-6a4f-4c8e-9c3e-2f2f5d1a7b10' \
    -d '{"context": {"targetingKey": "user-123"}}' | grep -o '"value":[a-z]*' > value.txt || true
  grep -q value value.txt && break
  sleep 1
done
cat value.txt
```

<!-- docs-test: output -->
```text
"value":false
```

The flag set `web` is named by its file. Both flag sets use the same flag file. A flag set file may not take the name
`default`, and may not claim an API key of the `flags` section.

## 7. Remove it

Delete the file. The flag set and its key are gone at the next look: the key answers `401`.

<!-- docs-test: run -->
```shell
rm store/flagsets/web.yaml
for i in $(seq 30); do
  code=$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:1041/ofrep/v1/evaluate/flags/new-checkout -X POST \
    -H 'Content-Type: application/json' -H 'X-API-Key: 8d3b5f0e-6a4f-4c8e-9c3e-2f2f5d1a7b10' \
    -d '{"context": {"targetingKey": "user-123"}}')
  [ "$code" = 401 ] && break
  sleep 1
done
echo "$code"
```

<!-- docs-test: output -->
```text
401
```

## 8. Clean up

<!-- docs-test: run -->
```shell
kill "$(cat relay.pid)"
```

## Next steps

- Put the files in an S3 bucket instead: [getting started](getting-started.md), then [flag sets from your
  buckets](flag-sources.md).
- Connect an application using a standard OpenFeature SDK with [OFREP](../openfeature/ofrep.md).
- Read the [bootstrap file reference](bootstrap-config.md).
- Keep the files in git and copy them to the directory or the bucket from your CI: the relay only reads.
