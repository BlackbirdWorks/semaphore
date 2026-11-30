# Getting started with a directory

This guide is [getting started](getting-started.md) without Docker and without an S3 emulator. The relay reads flag
files and flag set files from a directory on your machine, the same way it reads them from an S3 bucket. You write a
[bootstrap file](bootstrap-config.md), a flag, and a flag set file, start the relay, evaluate a flag, change the flag,
add a second flag set, and remove it. Nothing restarts and nothing is published.

Every command and file on this page is run by a test of the repository (`internal/docstest`), in the order shown. Run
each block in the same shell and the same directory.

You need the binaries `semaphore` (the relay) and `semaphore-cli` on your `PATH`. Build them with
`task build-relayproxy build-cli` (they land in `out/bin/`), or see [installation](install.md).

## 1. Write the bootstrap file

The file names one connection, `files`, of type `file`: the directory `./store`. It says that flag set files are under
`flagsets/` of that connection. The relay looks again every 2 seconds. The directory must exist.

<!-- docs-test: run -->
```shell
mkdir -p store/flagsets store/flags
cat > bootstrap.yaml <<'YAML'
version: 2
connections:
  files:
    type: file
    path: ./store
flagSets:
  sources:
    - {connection: files, prefix: flagsets/}
controlPlane:
  direct: {pollInterval: 2s}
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

## 2. Write a flag and a flag set file

A flag file holds flags. A flag set file names an API key and the flag files that key can read. The flag set below is
called `web`, from the name of its file.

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
cat > store/flagsets/web.yaml <<'YAML'
apiKeys: [8d3b5f0e-6a4f-4c8e-9c3e-2f2f5d1a7b10]
flags:
  - key: flags/checkout.yaml
YAML
```

Keep flag files out of `flagsets/`: the relay reads every YAML or JSON file under that prefix as a flag set file.

## 3. Start the relay

The relay runs in the background here, and writes its log to `relay.log`. It listens on port 1041 so that it can run next to the [S3 variant](getting-started.md). It is ready when `/readyz` answers 200.

<!-- docs-test: run -->
```shell
semaphore --config bootstrap.yaml --listen 127.0.0.1:1041 > relay.log 2>&1 &
echo $! > relay.pid
until curl -sf http://127.0.0.1:1041/readyz > /dev/null; do sleep 1; done
```

## 4. Evaluate a flag

The API key goes in the `X-API-Key` header. The call is an [OFREP](../openfeature/ofrep.md) evaluation.

<!-- docs-test: run -->
```shell
curl -s http://127.0.0.1:1041/ofrep/v1/evaluate/flags/new-checkout -X POST \
  -H 'Content-Type: application/json' -H 'X-API-Key: 8d3b5f0e-6a4f-4c8e-9c3e-2f2f5d1a7b10' \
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
    -H 'Content-Type: application/json' -H 'X-API-Key: 8d3b5f0e-6a4f-4c8e-9c3e-2f2f5d1a7b10' \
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

## 6. Add a second flag set

A new file under `flagsets/` is a new flag set with its own key. It can use the same flag file.

<!-- docs-test: run -->
```shell
cat > store/flagsets/mobile.yaml <<'YAML'
apiKeys: [mobile-key-1]
flags:
  - key: flags/checkout.yaml
YAML
for i in $(seq 30); do
  curl -s http://127.0.0.1:1041/ofrep/v1/evaluate/flags/new-checkout -X POST \
    -H 'Content-Type: application/json' -H 'X-API-Key: mobile-key-1' \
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

## 7. Remove it

Delete the file. The flag set and its key are gone at the next look: the key answers `401`.

<!-- docs-test: run -->
```shell
rm store/flagsets/mobile.yaml
for i in $(seq 30); do
  code=$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:1041/ofrep/v1/evaluate/flags/new-checkout -X POST \
    -H 'Content-Type: application/json' -H 'X-API-Key: mobile-key-1' \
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
- Prefer a reviewed, versioned release of your flags? See [two ways to run](direct-or-published.md).
