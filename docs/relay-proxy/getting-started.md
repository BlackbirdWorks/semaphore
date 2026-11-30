# Getting started

This guide runs a relay proxy on your machine, against an S3-compatible bucket, and changes flags while it runs. You
write a [bootstrap file](bootstrap-config.md) that names the bucket, put a flag and a flag set file in it, start the
relay, evaluate a flag, change the flag, add a second flag set, and remove it. Nothing restarts and nothing is
published: the relay finds the files itself.

Every command and file on this page is run by a test of the repository (`internal/docstest`), in the order shown. Run
each block in the same shell and the same directory.

You need:

- Docker, for a local S3 emulator. Without Docker, follow [getting started with a directory](getting-started-file-store.md).
- The binaries `semaphore` (the relay) and `semaphore-cli` on your `PATH`. Build them with
  `task build-relayproxy build-cli` (they land in `out/bin/`), or see [installation](install.md).

## 1. Start an S3 emulator and create a bucket

<!-- docs-test: run -->
```shell
docker run -d --rm --name semaphore-s3 -p 9100:8000 ghcr.io/blackbirdworks/gopherstack:1.10.0
until curl -sf http://127.0.0.1:9100/_gopherstack/health > /dev/null; do sleep 1; done
curl -sf -X PUT http://127.0.0.1:9100/getting-started
```

The emulator accepts any credentials. The next steps use `test` for both.

<!-- docs-test: run -->
```shell
export AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test
```

## 2. Write the bootstrap file

The file names one connection, `flags`, to the bucket, and says that flag set files are under `flagsets/` of that
connection. The relay looks again every 2 seconds. Secrets are references to environment variables, never inline values.

<!-- docs-test: run -->
```shell
cat > bootstrap.yaml <<'YAML'
version: 2
connections:
  flags:
    type: s3
    endpoint: http://127.0.0.1:9100
    region: us-east-1
    bucket: getting-started
    pathStyle: true
    credentials:
      type: static
      accessKeyId: {fromEnv: AWS_ACCESS_KEY_ID}
      secretAccessKey: {fromEnv: AWS_SECRET_ACCESS_KEY}
flagSets:
  sources:
    - {connection: flags, prefix: flagsets/}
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

## 3. Put a flag and a flag set file in the bucket

A flag file holds flags. A flag set file names an API key and the flag files that key can read. The flag set below is
called `web`, from the name of its file. `curl` puts each file in the emulator; with a real bucket use `aws s3 cp` or
your usual tool.

<!-- docs-test: run -->
```shell
cat > checkout.yaml <<'YAML'
new-checkout:
  variations:
    enabled: true
    disabled: false
  defaultRule:
    variation: enabled
YAML
cat > web.yaml <<'YAML'
apiKeys: [8d3b5f0e-6a4f-4c8e-9c3e-2f2f5d1a7b10]
flags:
  - key: flags/checkout.yaml
YAML
curl -sf -X PUT --data-binary @checkout.yaml http://127.0.0.1:9100/getting-started/flags/checkout.yaml
curl -sf -X PUT --data-binary @web.yaml http://127.0.0.1:9100/getting-started/flagsets/web.yaml
```

Keep flag files out of `flagsets/`: the relay reads every YAML or JSON file under that prefix as a flag set file.

## 4. Start the relay

The relay runs in the background here, and writes its log to `relay.log`. It is ready when `/readyz` answers 200.

<!-- docs-test: run -->
```shell
semaphore --config bootstrap.yaml --listen 127.0.0.1:1031 > relay.log 2>&1 &
echo $! > relay.pid
until curl -sf http://127.0.0.1:1031/readyz > /dev/null; do sleep 1; done
```

## 5. Evaluate a flag

The API key goes in the `X-API-Key` header. The call is an [OFREP](../openfeature/ofrep.md) evaluation.

<!-- docs-test: run -->
```shell
curl -s http://127.0.0.1:1031/ofrep/v1/evaluate/flags/new-checkout -X POST \
  -H 'Content-Type: application/json' -H 'X-API-Key: 8d3b5f0e-6a4f-4c8e-9c3e-2f2f5d1a7b10' \
  -d '{"context": {"targetingKey": "user-123"}}' | grep -o '"value":[a-z]*'
```

<!-- docs-test: output -->
```text
"value":true
```

## 6. Change the flag

Make `disabled` the default and upload the file again. The relay looks again every 2 seconds, so the change is live
within a few seconds. Nothing restarts.

<!-- docs-test: run -->
```shell
sed -i.bak 's/variation: enabled/variation: disabled/' checkout.yaml
curl -sf -X PUT --data-binary @checkout.yaml http://127.0.0.1:9100/getting-started/flags/checkout.yaml
for i in $(seq 30); do
  curl -s http://127.0.0.1:1031/ofrep/v1/evaluate/flags/new-checkout -X POST \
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

## 7. Add a second flag set

A new file under `flagsets/` is a new flag set with its own key. It can use the same flag file.

<!-- docs-test: run -->
```shell
cat > mobile.yaml <<'YAML'
apiKeys: [mobile-key-1]
flags:
  - key: flags/checkout.yaml
YAML
curl -sf -X PUT --data-binary @mobile.yaml http://127.0.0.1:9100/getting-started/flagsets/mobile.yaml
for i in $(seq 30); do
  curl -s http://127.0.0.1:1031/ofrep/v1/evaluate/flags/new-checkout -X POST \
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

## 8. Remove it

Delete the object. The flag set and its key are gone at the next look: the key answers `401`.

<!-- docs-test: run -->
```shell
curl -sf -X DELETE http://127.0.0.1:9100/getting-started/flagsets/mobile.yaml
for i in $(seq 30); do
  code=$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:1031/ofrep/v1/evaluate/flags/new-checkout -X POST \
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

## 9. Clean up

<!-- docs-test: run -->
```shell
kill "$(cat relay.pid)"
docker rm -f semaphore-s3
```

## Next steps

- Several buckets, several flag sets each, and the rules of the files: [flag sets from your buckets](flag-sources.md).
- Connect an application using a standard OpenFeature SDK with [OFREP](../openfeature/ofrep.md).
- Read the [bootstrap file reference](bootstrap-config.md) and the [schema reference](../reference/schema.md).
- Run the relay on a directory instead of S3: [getting started with a directory](getting-started-file-store.md).
- Prefer a reviewed, versioned release of your flags (publish, history, rollback)? See
  [two ways to run](direct-or-published.md).
- Migrating from the GO Feature Flag relay proxy: see [the migration note](../migration/from-go-feature-flag.md).
